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

package com.naturaltransformation.pekko.scylladb.journal

import java.nio.ByteBuffer
import java.util.UUID

import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, Row}
import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb._
import com.naturaltransformation.pekko.scylladb.session.{FakeCqlSession, FakeRequest, FakeStatement}

/**
 * All tables that a repair of tag writes needs, in memory. There is only the persistence id "p".
 *
 * @param tags the tags of the stored events. The first one has sequence number 1.
 * @param offsets the offset of the event with this sequence number
 */
class FakeTagTables(statements: JournalStatements, tags: Seq[Set[Tag]], offsets: Int => UUID = _ => Uuids.timeBased()) {

  private val messages: Vector[Row] = tags.toVector.zipWithIndex.map { case (tagsOfEvent, i) =>
    FakeDb.row(
      "persistence_id" -> "p",
      "partition_nr"   -> 0L,
      "sequence_nr"    -> (i + 1L),
      "timestamp"      -> offsets(i + 1),
      "event"          -> ByteBuffer.wrap(Array[Byte](1)),
      "ser_id"         -> 1,
      "ser_manifest"   -> "",
      "event_manifest" -> "",
      "writer_uuid"    -> "",
      "tags"           -> tagsOfEvent
    )
  }

  /** Fails the statements for which it is defined. */
  @volatile var failing: PartialFunction[FakeStatement, Throwable] = PartialFunction.empty

  /** The rows of tag_write_progress: sequence number and number within the tag. */
  @volatile var progress: Map[Tag, (Long, Long)] = Map.empty

  // When the rows were written or deleted, in microseconds. ScyllaDB ignores everything with an earlier timestamp.
  private var progressTimes: Map[Tag, Long] = Map.empty.withDefaultValue(0L)

  /** The row of tag_scanning, if there is one. */
  @volatile var scannedTo: Option[Long] = None

  /** The rows of tag_views: the sequence numbers of all events that have been written with a number within a tag. */
  @volatile var tagViews: Map[(Tag, Long), Set[Long]] = Map.empty

  val driver = new FakeCqlSession(answer)

  /**
   * A connection that is slower than `driver`.
   *
   * @param arrives when a statement arrives at the server
   * @param answered when its answer arrives at the node
   */
  def slowDriver(
    arrives: FakeStatement => Future[Any] = _ => Future.unit,
    answered: FakeStatement => Future[Any] = _ => Future.unit
  )(implicit ec: ExecutionContext): FakeCqlSession =
    new FakeCqlSession({ request =>
      for {
        _      <- Future.traverse(request.statements)(arrives)
        result <- answer(request)
        _      <- Future.traverse(request.statements)(answered)
      } yield result
    })

  private def answer(request: FakeRequest): Future[AsyncResultSet] = synchronized {
    request.statements.collectFirst(failing) match {
      case Some(failure) => Future.failed(failure)
      case None          =>
        val time = request.timestamp.getOrElse(System.currentTimeMillis() * 1000)
        Future.successful(FakeDb.pages(request.statements.flatMap(execute(_, time))))
    }
  }

  /** Deletes the progress of a tag, like an administrator with cqlsh. */
  def deleteProgress(tag: Tag, time: Long = System.currentTimeMillis() * 1000): Unit = synchronized {
    if (time >= progressTimes(tag)) {
      progress -= tag
      progressTimes = progressTimes.updated(tag, time)
    }
  }

  private def execute(statement: FakeStatement, time: Long): Seq[Row] = (statement.cql, statement.values) match {
    case (cql, List("p", partition: Long, from: Long, to: Long)) if cql == statements.selectMessages =>
      if (partition > 0) Nil
      else messages.filter(row => row.getLong("sequence_nr") >= from).takeWhile(_.getLong("sequence_nr") <= to)

    case (cql, _) if cql == statements.selectDeletedTo => Nil

    case (cql, _) if cql == statements.selectTagProgressForPersistenceId =>
      progress.toList.map { case (tag, (sequenceNr, number)) =>
        FakeDb.row(
          "tag"                 -> tag,
          "sequence_nr"         -> sequenceNr,
          "tag_pid_sequence_nr" -> number,
          "written"             -> progressTimes(tag)
        )
      }

    case (cql, List("p", tag: Tag, sequenceNr: Long, number: Long, _)) if cql == statements.insertTagProgress =>
      if (time > progressTimes(tag)) {
        progress = progress.updated(tag, sequenceNr -> number)
        progressTimes = progressTimes.updated(tag, time)
      }
      Nil

    case (cql, List("p", tag: Tag)) if cql == statements.deleteTagProgress =>
      deleteProgress(tag, time)
      Nil

    case (cql, _) if cql == statements.selectTagScanningForPersistenceId =>
      scannedTo.map(nr => FakeDb.row("sequence_nr" -> nr)).toList

    case (cql, List("p", sequenceNr: Long)) if cql == statements.insertTagScanning =>
      scannedTo = Some(sequenceNr)
      Nil

    case (cql, _) if cql == statements.insertTagView =>
      val key = (statement.columns("tag_name").toString, statement.columns("tag_pid_sequence_nr").asInstanceOf[Long])
      tagViews =
        tagViews.updated(key, tagViews.getOrElse(key, Set.empty) + statement.columns("sequence_nr").asInstanceOf[Long])
      Nil

    case other => throw new UnsupportedOperationException(other.toString)
  }
}
