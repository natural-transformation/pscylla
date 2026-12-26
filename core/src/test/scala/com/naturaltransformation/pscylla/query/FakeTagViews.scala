/*
 * Copyright 2026 Natural Transformation BV
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.naturaltransformation.pscylla.query

import java.util.UUID

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.jdk.FutureConverters._

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, Row}

import com.naturaltransformation.pscylla._
import com.naturaltransformation.pscylla.journal.TimeBucket
import com.naturaltransformation.pscylla.util.TimeUuids.ordering

/**
 * An event in the tag_views table.
 *
 * @param number the number within the tag (tag pid sequence nr)
 */
final case class FakeTaggedEvent(persistenceId: PersistenceId, number: TagPidSequenceNr, offset: UUID) {

  def row: Row = FakeDb.row(
    "persistence_id"      -> persistenceId,
    "tag_pid_sequence_nr" -> number,
    "timestamp"           -> offset,
    // there are other events without the tag
    "sequence_nr" -> number * 10
  )
}

/**
 * The rows of one tag in the tag_views table, in memory.
 *
 * A test can add events with any offset at any time. A real table gets events with offsets in the past when a write is
 * delayed, or when the clock of a node is behind.
 *
 * @param cut splits the rows of a query into pages. It may add empty ones.
 */
final class FakeTagViews(bucketSize: BucketSize, cut: Seq[Row] => List[Seq[Row]] = rows => List(rows))
    extends TagViewReader {
  import FakeTagViews._
  import ordering.mkOrderingOps

  // The stage and the test use different threads.
  private var stored        = Vector.empty[FakeTaggedEvent]
  private var asked         = Vector.empty[Query]
  private var scans         = Vector.empty[(UUID, UUID)]
  private var backTrackings = Vector.empty[(UUID, UUID)]
  private var actions       = Map.empty[Int, () => Unit]
  private var slowQueries   = Map.empty[Int, Promise[Unit]]
  private var failures      = Map.empty[Failing, Throwable]

  def add(events: FakeTaggedEvent*): Unit = synchronized(stored ++= events)

  /** The queries for events until now, to see where a stage has looked. */
  def queries: Vector[Query] = synchronized(asked)

  def firstPositionScans: Vector[(UUID, UUID)] = synchronized(scans)

  /** Where the stage has looked for events that it has missed (from and to). */
  def backTracks: Vector[(UUID, UUID)] = synchronized(backTrackings)

  /**
   * Does something when a query has read its rows, for example adding an event that this query doesn't see.
   *
   * @param number number of the query, starting with 1
   */
  def afterQuery(number: Int)(action: => Unit): Unit = synchronized(actions += number -> (() => action))

  /** The answer to this query only arrives when the test completes the promise. It has the rows of when it was asked. */
  def holdQuery(number: Int): Promise[Unit] = synchronized {
    val arrival = Promise[Unit]()
    slowQueries += number -> arrival
    arrival
  }

  /** Lets the next request of this kind fail. */
  def failNext(kind: Failing, reason: Throwable): Unit = synchronized(failures += kind -> reason)

  override def events(tag: Tag, bucket: TimeBucket, from: UUID, to: UUID): Future[AsyncResultSet] = synchronized {
    val rows = stored
      .filter(event => TimeBucket(event.offset, bucketSize) == bucket && event.offset > from && event.offset < to)
      .sortBy(event => (event.offset, event.persistenceId, event.number))
      .map(_.row)
    asked :+= Query(bucket, from, to)
    val arrival = slowQueries.get(asked.size).fold(Future.unit)(_.future)
    actions.get(asked.size).foreach(_())

    val answer = (failure(Failing.Events), failure(Failing.SecondPage)) match {
      case (Some(reason), _)    => Future.failed(reason)
      case (None, Some(reason)) => Future.successful(FakeDb.failingAfter(rows, reason))
      case _                    =>
        val pages = cut(rows)
        Future.successful(FakeDb.pages(pages.head, pages.tail: _*))
    }
    arrival.flatMap(_ => answer)(ExecutionContext.parasitic)
  }

  override def nextPage(tag: Tag, page: AsyncResultSet): Future[AsyncResultSet] = page.fetchNextPage().asScala

  override def firstPositions(tag: Tag, from: UUID, to: UUID): Future[Map[PersistenceId, TagPosition]] = synchronized {
    scans :+= (from -> to)
    Future.successful(
      stored
        .filter(event => event.offset > from && event.offset <= to)
        .groupMapReduce(_.persistenceId)(event => TagPosition(event.number, event.offset)) { (a, b) =>
          if (a.tagPidSequenceNr < b.tagPidSequenceNr) a else b
        }
    )
  }

  override def lastPositions(tag: Tag, from: UUID, to: UUID): Future[Map[PersistenceId, TagPosition]] = synchronized {
    backTrackings :+= (from -> to)
    failure(Failing.BackTrack).fold {
      Future.successful(
        stored
          .filter(event => event.offset > from && event.offset <= to)
          .groupMapReduce(_.persistenceId)(event => TagPosition(event.number, event.offset)) { (a, b) =>
            if (a.tagPidSequenceNr > b.tagPidSequenceNr) a else b
          }
      )
    }(Future.failed)
  }

  private def failure(kind: Failing): Option[Throwable] = {
    val reason = failures.get(kind)
    failures -= kind
    reason
  }
}

object FakeTagViews {

  /** @param from exclusive, like `to` */
  final case class Query(bucket: TimeBucket, from: UUID, to: UUID)

  enum Failing {
    case Events, SecondPage, BackTrack
  }
}
