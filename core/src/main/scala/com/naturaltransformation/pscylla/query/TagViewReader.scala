/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file was part of the Apache Pekko project, which was derived from Akka.
 * It has been changed for ScyllaDB by the pscylla project, which is
 * not affiliated with the Apache Software Foundation.
 */

/*
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pscylla.query

import java.lang.{Long => JLong}
import java.util.UUID

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.FutureConverters._

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, Row}

import com.naturaltransformation.pscylla._
import com.naturaltransformation.pscylla.journal.{JournalStatements, TimeBucket}
import com.naturaltransformation.pscylla.session.{Pages, ScyllaSession}

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.{ActorSystem, Scheduler}
import org.apache.pekko.event.Logging
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Source

/**
 * INTERNAL API: a row of the tag_views table.
 *
 * @param resumeFrom from where a new query can go on after this event, when that is not its offset. Events with lower
 *                   offsets are delivered after it then.
 */
private[pscylla] final case class TagViewRow(
  persistenceId: PersistenceId,
  sequenceNr: SequenceNr,
  offset: UUID,
  tagPidSequenceNr: TagPidSequenceNr,
  row: Row,
  resumeFrom: Option[UUID] = None
) {
  // don't include row
  override def toString: String =
    s"pid: $persistenceId, sequenceNr: $sequenceNr, offset: $offset, tagPidSequenceNr: $tagPidSequenceNr"
}

private[pscylla] object TagViewRow {
  def apply(row: Row): TagViewRow =
    TagViewRow(
      row.getString("persistence_id"),
      row.getLong("sequence_nr"),
      row.getUuid("timestamp"),
      row.getLong("tag_pid_sequence_nr"),
      row
    )
}

/** INTERNAL API: the position of a persistence id within a tag. */
private[pscylla] final case class TagPosition(tagPidSequenceNr: TagPidSequenceNr, offset: UUID)

/** INTERNAL API: what [[EventsByTagStage]] needs from the database. */
private[pscylla] trait TagViewReader {

  /** The first page of the events in a time bucket, with offsets between `from` and `to` (both exclusive). */
  def events(tag: Tag, bucket: TimeBucket, from: UUID, to: UUID): Future[AsyncResultSet]

  /** The page after this one. There must be one. */
  def nextPage(tag: Tag, page: AsyncResultSet): Future[AsyncResultSet]

  /** The lowest number of each persistence id, from `from` (exclusive) to `to` (inclusive). */
  def firstPositions(tag: Tag, from: UUID, to: UUID): Future[Map[PersistenceId, TagPosition]]

  /** The last position of each persistence id, with offsets from `from` (exclusive) to `to` (inclusive). */
  def lastPositions(tag: Tag, from: UUID, to: UUID): Future[Map[PersistenceId, TagPosition]]
}

/** INTERNAL API: reads the tag_views table. */
private[pscylla] final class TagViews(
  system: ActorSystem,
  session: ScyllaSession,
  statements: JournalStatements,
  settings: EventsByTagSettings,
  readProfile: String
)(implicit ec: ExecutionContext)
    extends TagViewReader {

  private val log                                 = Logging(system, classOf[TagViews])
  private implicit val scheduler: Scheduler       = system.scheduler
  private implicit val materializer: Materializer = Materializer.matFromSystem(system)

  private val selectEvents      = session.prepareOnce(statements.selectEventsByTag)
  private val selectSequenceNrs = session.prepareOnce(statements.selectTagSequenceNrs)

  /** Prepares the statements, to be ready for the first query. */
  def initialize(): Future[Any] = selectEvents.futureResult().zip(selectSequenceNrs.futureResult())

  override def events(tag: Tag, bucket: TimeBucket, from: UUID, to: UUID): Future[AsyncResultSet] =
    retry(tag, s"$bucket from offset: ${formatOffset(from)} to offset: ${formatOffset(to)}.") {
      selectEvents.futureResult().flatMap { ps =>
        session.firstPage(ps.bind(tag, bucket.key: JLong, from, to).setExecutionProfileName(readProfile))
      }
    }

  override def nextPage(tag: Tag, page: AsyncResultSet): Future[AsyncResultSet] =
    retry(tag, "Next page.")(page.fetchNextPage().asScala)

  /** Failed queries are retried, see the `retries` settings. */
  private def retry(tag: Tag, what: => String)(query: => Future[AsyncResultSet]): Future[AsyncResultSet] =
    Retries.retry(
      settings.retrySettings,
      onFailure = (attempt, reason, nextRetry) =>
        log.warning(
          s"Query of tag [$tag] failed. $what Attempt $attempt. Next retry in: ${nextRetry.toCoarsest}. Reason: $reason"
        )
    )(() => query)

  override def lastPositions(tag: Tag, from: UUID, to: UUID): Future[Map[PersistenceId, TagPosition]] =
    scan(tag, from, to, withRetries = false)((position, known) => position.tagPidSequenceNr > known.tagPidSequenceNr)

  override def firstPositions(tag: Tag, from: UUID, to: UUID): Future[Map[PersistenceId, TagPosition]] =
    scan(tag, from, to, withRetries = true)((position, known) => position.tagPidSequenceNr < known.tagPidSequenceNr)

  private def scan(tag: Tag, from: UUID, to: UUID, withRetries: Boolean)(
    isBetter: (TagPosition, TagPosition) => Boolean
  ): Future[Map[PersistenceId, TagPosition]] =
    positions(tag, from, to, withRetries).runFold(Map.empty[PersistenceId, TagPosition]) {
      case (best, (pid, position)) =>
        if (best.get(pid).forall(isBetter(position, _))) best.updated(pid, position) else best
    }

  /**
   * The positions of all events with offsets from `from` (exclusive) to `to` (inclusive).
   *
   * There is one query for each time bucket in between, so this is slow for a long period of time.
   *
   * @param withRetries whether to try again when a query fails, see the `retries` settings
   */
  def positions(
    tag: Tag,
    from: UUID,
    to: UUID,
    withRetries: Boolean = false
  ): Source[(PersistenceId, TagPosition), NotUsed] = {
    def read(page: () => Future[AsyncResultSet]): Future[AsyncResultSet] =
      if (withRetries) retry(tag, "Scan of all events.")(page()) else page()

    val lastBucket = TimeBucket(to, settings.bucketSize)
    Source
      .unfold(TimeBucket(from, settings.bucketSize)) { bucket =>
        Option.when(bucket <= lastBucket)(bucket.next() -> bucket)
      }
      .mapAsync(1) { bucket =>
        selectSequenceNrs.futureResult().map { ps =>
          ps.bind(tag, bucket.key: JLong, from, to).setExecutionProfileName(readProfile)
        }
      }
      .flatMapConcat(statement => Pages.rows(() => session.firstPage(statement), read))
      .map { row =>
        row.getString("persistence_id") -> TagPosition(row.getLong("tag_pid_sequence_nr"), row.getUuid("timestamp"))
      }
  }
}
