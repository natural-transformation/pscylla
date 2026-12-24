/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file was part of the Apache Pekko project, which was derived from Akka.
 * It has been changed for ScyllaDB by the pekko-scylladb project, which is
 * not affiliated with the Apache Software Foundation.
 */

/*
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pekko.scylladb.journal

import java.lang.{Long => JLong}
import java.time.Duration
import java.util.UUID

import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.cql.{BatchStatement, BatchType, BoundStatement, PreparedStatement, Statement}

import com.naturaltransformation.pekko.scylladb.serialization.PayloadSerialization
import com.naturaltransformation.pekko.scylladb.session.ScyllaSession
import com.naturaltransformation.pekko.scylladb.{
  EventsByTagSettings,
  FutureDone,
  PersistenceId,
  Retries,
  SequenceNr,
  Tag,
  TagPidSequenceNr
}

import org.apache.pekko.actor.{ActorSystem, Scheduler}
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.{Done, NotUsed}

/**
 * INTERNAL API: how far the events of a persistence id have been written to the tag_views table for one tag.
 *
 * @param sequenceNr sequence number of the last event with the tag
 * @param tagPidSequenceNr number of that event within the tag
 * @param written timestamp of the row in microseconds, see [[TagNumbers]]. It is 0 when there is no row.
 */
private[scylladb] final case class TagProgress(
  persistenceId: PersistenceId,
  sequenceNr: SequenceNr,
  tagPidSequenceNr: TagPidSequenceNr,
  written: Long = 0L
)

/** INTERNAL API: what the tag writers need from the database. */
private[scylladb] trait TagStorage {

  /** Writes events to the tag_views table. They must be in the same time bucket. */
  def writeEvents(tag: Tag, events: Seq[NumberedEvent]): Future[Done]

  /** Saves the progress, unless the row has a higher timestamp already. */
  def writeProgress(tag: Tag, progress: TagProgress, offset: UUID): Future[Done]

  /** Saves where to start looking for missing tag writes when the persistence id recovers. */
  def writeScanning(persistenceId: PersistenceId, sequenceNr: SequenceNr): Future[Done]
}

/** INTERNAL API: reads and writes the tables of events by tag. */
private[scylladb] final class TagTables(
  system: ActorSystem,
  session: ScyllaSession,
  statements: JournalStatements,
  settings: EventsByTagSettings,
  writeProfile: String,
  readProfile: String
)(implicit ec: ExecutionContext)
    extends TagStorage {

  private val insertTagView     = session.prepareOnce(statements.insertTagView)
  private val insertTagProgress = session.prepareOnce(statements.insertTagProgress)
  private val insertTagScanning = session.prepareOnce(statements.insertTagScanning)
  private val selectTagProgress = session.prepareOnce(statements.selectTagProgressForPersistenceId)
  private val selectTagScanning = session.prepareOnce(statements.selectTagScanningForPersistenceId)
  private val deleteTagView     = session.prepareOnce(statements.deleteTagView)

  private implicit val scheduler: Scheduler = system.scheduler

  /** Prepares the statements of the journal, to be ready for the first write and recovery. */
  def initialize(): Unit =
    List(insertTagView, insertTagProgress, insertTagScanning, selectTagProgress, selectTagScanning)
      .foreach(_.futureResult())

  override def writeEvents(tag: Tag, events: Seq[NumberedEvent]): Future[Done] =
    insertTagView.futureResult().flatMap { ps =>
      val rows = events.map(numbered => bindEvent(ps, tag, numbered.event, numbered.number))
      execute(BatchStatement.newInstance(BatchType.UNLOGGED, rows: _*))
    }

  override def writeProgress(tag: Tag, progress: TagProgress, offset: UUID): Future[Done] = {
    // The next progress is written without waiting for this one. Without a timestamp the driver would take the time when it
    // sends the write, and once more when it sends the write to a second node because the first one doesn't answer. Then
    // old progress could win, and the next recovery would use numbers again.
    def write(): Future[Done] = insertTagProgress.futureResult().flatMap { ps =>
      execute(
        ps.bind(progress.persistenceId, tag, progress.sequenceNr: JLong, progress.tagPidSequenceNr: JLong, offset)
          .setQueryTimestamp(progress.written)
      )
    }
    val written = write()
    // The next recovery finds these events again, but not when they have been deleted by then. So go on trying in the
    // background. That can't replace newer progress, because the timestamp stays the same.
    written.failed.foreach(_ => Retries.retry(settings.retrySettings, onFailure = (_, _, _) => ())(() => write()))
    written
  }

  override def writeScanning(persistenceId: PersistenceId, sequenceNr: SequenceNr): Future[Done] =
    insertTagScanning.futureResult().flatMap(ps => execute(ps.bind(persistenceId, sequenceNr: JLong)))

  /** The progress of every tag that the persistence id has used. That are not many, so it is fine to collect them. */
  def readProgress(persistenceId: PersistenceId): Future[Map[Tag, TagProgress]] =
    for {
      ps   <- selectTagProgress.futureResult()
      rows <- session.selectAll(ps.bind(persistenceId).setExecutionProfileName(readProfile))
    } yield rows.map { row =>
      row.getString("tag") -> TagProgress(
        persistenceId,
        row.getLong("sequence_nr"),
        row.getLong("tag_pid_sequence_nr"),
        row.getLong("written")
      )
    }.toMap

  def readScanning(persistenceId: PersistenceId): Future[Option[SequenceNr]] =
    for {
      ps  <- selectTagScanning.futureResult()
      row <- session.selectOne(ps.bind(persistenceId).setExecutionProfileName(readProfile))
    } yield row.map(_.getLong("sequence_nr"))

  /** All tags, with duplicates. This is not efficient, because it reads the whole tag_write_progress table. */
  def allTags(): Source[Tag, NotUsed] =
    Source
      .future(session.prepare(statements.selectAllTags))
      .flatMapConcat(ps => session.select(ps.bind().setExecutionProfileName(readProfile)))
      .map(_.getString("tag"))

  /** Deletes an event, with all numbers that it has. It has more than one when it was written again by mistake. */
  def deleteEvent(tag: Tag, offset: UUID, persistenceId: PersistenceId): Future[Done] =
    deleteTagView.futureResult().flatMap { ps =>
      execute(ps.bind(tag, TimeBucket(offset, settings.bucketSize).key: JLong, offset, persistenceId))
    }

  def deleteProgress(tag: Tag, persistenceId: PersistenceId): Future[Done] =
    for {
      ps       <- session.prepare(statements.deleteTagProgress)
      progress <- readProgress(persistenceId)
      // This must also delete progress that was written earlier, and that this node doesn't see yet.
      timestamp = progress.get(tag).fold(0L)(_.written).max(System.currentTimeMillis() * 1000)
      _        <- execute(ps.bind(persistenceId, tag).setQueryTimestamp(timestamp))
    } yield Done

  /** The next recovery of the persistence id then looks at all events to find missing tag writes. */
  def deleteScanning(persistenceId: PersistenceId): Future[Done] =
    prepareAndExecute(statements.deleteTagScanning, persistenceId)

  /** Caution: this removes all data from all tag related tables. */
  def truncateAll(): Future[Done] =
    // One after the other, because ScyllaDB does that too, and gives up when one has waited for too long. The events come
    // last. If only the rest is gone, a recovery writes them again. The other way around they would be missing.
    List(statements.truncateTagScanning, statements.truncateTagProgress, statements.truncateTagViews)
      .foldLeft(FutureDone)((previous, statement) => previous.flatMap(_ => truncate(statement)))

  // The whole cluster takes part in this, so it needs much longer than the driver waits for other statements. Let ScyllaDB
  // decide when to give up. That is after a minute by default (truncate_request_timeout_in_ms). Until then the driver must
  // not send it to another node as well, which it only does with idempotent statements.
  private def truncate(statement: String): Future[Done] =
    session
      .prepare(statement)
      .flatMap(ps => execute(ps.bind().setTimeout(Duration.ofMinutes(10)).setIdempotent(false)))

  private def bindEvent(
    ps: PreparedStatement,
    tag: Tag,
    event: Serialized,
    tagPidSequenceNr: TagPidSequenceNr
  ): BoundStatement = {
    val required = ps
      .bind()
      .setString("tag_name", tag)
      .setLong("timebucket", event.timeBucket.key)
      .setUuid("timestamp", event.timeUuid)
      .setLong("tag_pid_sequence_nr", tagPidSequenceNr)
      .setByteBuffer("event", event.event.bytes)
      .setString("event_manifest", event.eventAdapterManifest)
      .setString("persistence_id", event.persistenceId)
      .setLong("sequence_nr", event.sequenceNr)
      .setInt("ser_id", event.event.serId)
      .setString("ser_manifest", event.event.serManifest)
      .setString("writer_uuid", event.writerUuid)
    event.meta.fold(required)(PayloadSerialization.bindMetadata(required, _))
  }

  private def prepareAndExecute(statement: String, values: AnyRef*): Future[Done] =
    session.prepare(statement).flatMap(ps => execute(ps.bind(values: _*)))

  private def execute[T <: Statement[T]](statement: Statement[T]): Future[Done] =
    session.executeWrite(statement.setExecutionProfileName(writeProfile))
}
