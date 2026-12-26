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

import java.nio.ByteBuffer
import java.util.UUID

import scala.concurrent.Future
import scala.concurrent.duration._
import scala.jdk.FutureConverters._
import scala.util.Random
import scala.util.control.NoStackTrace

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, Row}

import com.naturaltransformation.pscylla._
import com.naturaltransformation.pscylla.journal.{FakeTagStorage, JournalStatements, Serialized, TimeBucket}
import com.naturaltransformation.pscylla.session.{FakeCqlSession, FakeRequest, FakeStatement}
import com.naturaltransformation.pscylla.util.TimeUuids
import com.naturaltransformation.pscylla.util.TimeUuids.ordering.mkOrderingOps

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.pattern.after

/** A row of the tag_views table. */
final case class StoredTag(persistenceId: PersistenceId, number: TagPidSequenceNr, sequenceNr: SequenceNr, offset: UUID)

/**
 * All tables that events by tag need, in memory, for several nodes of an application. Requests take a random time. Some of
 * them fail, and a write that has failed may have been stored or not. That is how a real database behaves.
 *
 * It is also what a query reads. There is only one tag.
 */
final class UnreliableTables(statements: JournalStatements, bucketSize: BucketSize, tag: Tag)(implicit
  system: ActorSystem
) extends TagViewReader {
  import system.dispatcher

  private case object DatabaseFailure extends RuntimeException("write timeout") with NoStackTrace

  // ScyllaDB keeps the value with the highest timestamp. So these remember when they were written.
  private var progress = Map.empty[PersistenceId, (Long, SequenceNr, TagPidSequenceNr)]

  // When the progress was deleted. ScyllaDB hides everything with an earlier timestamp.
  private var progressDeleted = Map.empty[PersistenceId, Long].withDefaultValue(0L)

  // All timestamps that were used for each progress
  private var progressTimes = Map.empty[(PersistenceId, TagPidSequenceNr), Set[Long]].withDefaultValue(Set.empty)
  private var scanning      = Map.empty[PersistenceId, (Long, SequenceNr)]
  private var messages      = Map.empty[PersistenceId, Vector[Row]].withDefaultValue(Vector.empty)
  private var tagViews      = Set.empty[StoredTag]

  /** From now on all requests are fast, and succeed. */
  @volatile var reliable = false

  // ---- requests of the nodes ----

  /** @param clockAhead how much the clock of the node is ahead, in milliseconds */
  def connect(clockAhead: Long): FakeCqlSession = new FakeCqlSession(answer(clockAhead))

  private def answer(clockAhead: Long)(request: FakeRequest): Future[AsyncResultSet] = {
    // The driver takes the time from the clock of the node, when the plugin doesn't decide about it.
    val time = request.timestamp.getOrElse((System.currentTimeMillis() + clockAhead) * 1000)
    // There is trouble during a fifth of the time.
    val failed = !reliable && System.nanoTime() / 100.millis.toNanos % 5 == 0 && Random.nextInt(4) == 0
    def run()  =
      if (failed && Random.nextBoolean()) Nil
      else synchronized(request.statements.flatMap(execute(_, time)))
    // Either the request takes long, or its answer.
    val early = Option.when(Random.nextBoolean())(run())
    after(latency, system.scheduler) {
      val rows = early.getOrElse(run())
      if (failed) Future.failed(DatabaseFailure) else Future.successful(FakeDb.pages(rows))
    }
  }

  private def latency: FiniteDuration =
    Random.nextInt(if (!reliable && Random.nextInt(25) == 0) 200 else 3).millis

  private def execute(s: FakeStatement, time: Long): Seq[Row] = (s.cql, s.values) match {
    case (cql, List(pid: PersistenceId, partition: Long, from: Long, to: Long)) if cql == statements.selectMessages =>
      if (partition > 0) Nil else messages(pid).slice(from.toInt - 1, math.min(to, Int.MaxValue - 1L).toInt)

    case (cql, _) if cql == statements.selectDeletedTo => Nil

    case (cql, List(pid: PersistenceId)) if cql == statements.selectTagProgressForPersistenceId =>
      progress.get(pid).toList.map { case (written, sequenceNr, number) =>
        FakeDb.row(
          "tag"                 -> tag,
          "sequence_nr"         -> sequenceNr,
          "tag_pid_sequence_nr" -> number,
          "written"             -> written
        )
      }

    case (cql, List(pid: PersistenceId, _, sequenceNr: Long, number: Long, _)) if cql == statements.insertTagProgress =>
      if (time > progressDeleted(pid) && progress.get(pid).forall(_._1 < time))
        progress = progress.updated(pid, (time, sequenceNr, number))
      progressTimes = progressTimes.updated((pid, number), progressTimes((pid, number)) + time)
      Nil

    case (cql, List(pid: PersistenceId)) if cql == statements.selectTagScanningForPersistenceId =>
      scanning.get(pid).map(position => FakeDb.row("sequence_nr" -> position._2)).toList

    case (cql, List(pid: PersistenceId, sequenceNr: Long)) if cql == statements.insertTagScanning =>
      if (scanning.get(pid).forall(_._1 < time)) scanning = scanning.updated(pid, (time, sequenceNr))
      Nil

    case (cql, _) if cql == statements.insertTagView =>
      tagViews += StoredTag(
        s.columns("persistence_id").toString,
        s.columns("tag_pid_sequence_nr").asInstanceOf[Long],
        s.columns("sequence_nr").asInstanceOf[Long],
        s.columns("timestamp").asInstanceOf[UUID]
      )
      Nil

    case other => throw new UnsupportedOperationException(other.toString)
  }

  // ---- requests of a query ----

  private def later[T](value: => T): Future[T] = after(latency, system.scheduler)(Future(value))

  override def events(tag: Tag, bucket: TimeBucket, from: UUID, to: UUID): Future[AsyncResultSet] = later {
    val rows = synchronized(tagViews).toSeq
      .filter(row => TimeBucket(row.offset, bucketSize) == bucket && row.offset > from && row.offset < to)
      .sortBy(_.offset)(TimeUuids.ordering)
      .map { row =>
        FakeDb.row(
          "persistence_id"      -> row.persistenceId,
          "sequence_nr"         -> row.sequenceNr,
          "timestamp"           -> row.offset,
          "tag_pid_sequence_nr" -> row.number
        )
      }
    val (first, second) = rows.splitAt(Random.nextInt(rows.size + 1))
    FakeDb.pages(first, second)
  }

  override def nextPage(tag: Tag, page: AsyncResultSet): Future[AsyncResultSet] =
    later(()).flatMap(_ => page.fetchNextPage().asScala)

  override def firstPositions(tag: Tag, from: UUID, to: UUID): Future[Map[PersistenceId, TagPosition]] = later {
    synchronized(tagViews).toSeq
      .filter(row => row.offset > from && row.offset <= to)
      .groupMapReduce(_.persistenceId)(row => TagPosition(row.number, row.offset)) { (one, other) =>
        if (one.tagPidSequenceNr < other.tagPidSequenceNr) one else other
      }
  }

  override def lastPositions(tag: Tag, from: UUID, to: UUID): Future[Map[PersistenceId, TagPosition]] = later {
    synchronized(tagViews).toSeq
      .filter(row => row.offset > from && row.offset <= to)
      .groupMapReduce(_.persistenceId)(row => TagPosition(row.number, row.offset)) { (one, other) =>
        if (one.tagPidSequenceNr > other.tagPidSequenceNr) one else other
      }
  }

  // ---- what a test needs ----

  /** Deletes the progress, to have all events written again. No other write may be on its way. */
  def deleteProgress(pid: PersistenceId): Unit = synchronized {
    progressDeleted = progressDeleted.updated(pid, System.currentTimeMillis() * 1000)
    progress -= pid
    scanning -= pid
  }

  /** Stores new events in the messages table. Not all of them have the tag. */
  def persist(pid: PersistenceId, count: Int, newOffset: () => UUID): Seq[Serialized] = synchronized {
    val first  = highestSequenceNr(pid) + 1
    val events = (first until first + count).map { sequenceNr =>
      val offset = newOffset()
      val tags   = if (Random.nextInt(4) > 0) Set(tag) else Set.empty[Tag]
      FakeTagStorage.event(pid, sequenceNr, TimeBucket(offset, bucketSize), tags, offset)
    }
    messages = messages.updated(pid, messages(pid) ++ events.map(rowOf))
    events
  }

  private def rowOf(event: Serialized): Row =
    FakeDb.row(
      "persistence_id" -> event.persistenceId,
      "partition_nr"   -> 0L,
      "sequence_nr"    -> event.sequenceNr,
      "timestamp"      -> event.timeUuid,
      "event"          -> ByteBuffer.wrap(Array[Byte](1)),
      "ser_id"         -> 1,
      "ser_manifest"   -> "",
      "event_manifest" -> "",
      "writer_uuid"    -> "",
      "tags"           -> event.tags
    )

  def highestSequenceNr(pid: PersistenceId): SequenceNr = synchronized(messages(pid).size.toLong)

  /** The sequence numbers of all events with the tag, in order. */
  def tagged(pid: PersistenceId): Seq[SequenceNr] =
    synchronized(messages(pid)).filter(!_.getSet("tags", classOf[String]).isEmpty).map(_.getLong("sequence_nr"))

  /** Number within the tag, and sequence number, of the last event that the next recovery knows. */
  def lastProgress(pid: PersistenceId): Option[(TagPidSequenceNr, SequenceNr)] =
    synchronized(progress.get(pid)).map { case (_, sequenceNr, number) => number -> sequenceNr }

  /** Whether all nodes have used the same timestamp for the same progress, and a higher one for later progress. */
  def progressIsOrdered(pid: PersistenceId): Boolean = {
    val times =
      synchronized(progressTimes).toSeq.collect { case ((`pid`, number), used) => number -> used }.sortBy(_._1)
    times.forall(_._2.size == 1) && times.zip(times.drop(1)).forall { case ((_, one), (_, next)) => one.max < next.min }
  }

  /** Number within the tag, and sequence number, of all rows in the tag_views table. */
  def stored(pid: PersistenceId): Seq[(TagPidSequenceNr, SequenceNr)] =
    synchronized(tagViews).toSeq.filter(_.persistenceId == pid).map(row => row.number -> row.sequenceNr).sorted
}
