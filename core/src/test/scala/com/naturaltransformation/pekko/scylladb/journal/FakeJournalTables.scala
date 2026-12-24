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

import scala.concurrent.Future

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, Row}

import com.naturaltransformation.pekko.scylladb.FakeDb
import com.naturaltransformation.pekko.scylladb.session.{FakeCqlSession, FakeRequest, FakeStatement}

/**
 * The messages and metadata tables of the persistence id "p", in memory. They only understand the statements that find
 * sequence numbers and delete events.
 *
 * @param initial the partitions of the events. The first one has sequence number 1.
 */
class FakeJournalTables(statements: JournalStatements, initial: Seq[Long]) {

  /** The rows of the messages table: sequence numbers with their partition. */
  @volatile var messages: Map[Long, Long] = initial.zipWithIndex.map { case (partition, i) =>
    (i + 1L) -> partition
  }.toMap

  /** The row of the metadata table, if there is one. */
  @volatile var deletedTo: Option[Long] = None

  /** Fails the requests for which it is defined. */
  @volatile var failing: PartialFunction[FakeStatement, Throwable] = PartialFunction.empty

  val driver = new FakeCqlSession(answer)

  /** How often a statement has been executed. */
  def count(cql: String): Int = driver.statements.count(_.cql == cql)

  private def answer(request: FakeRequest): Future[AsyncResultSet] = {
    val statement = request.statements.head
    failing.lift(statement).fold(Future.successful(FakeDb.pages(execute(statement))))(Future.failed(_))
  }

  private def execute(statement: FakeStatement): List[Row] = (statement.cql, statement.values) match {
    case (cql, List("p")) if cql == statements.selectDeletedTo =>
      deletedTo.map(nr => FakeDb.row("deleted_to" -> nr)).toList

    case (cql, List("p", nr: Long)) if cql == statements.insertDeletedTo =>
      deletedTo = Some(nr)
      Nil

    case (cql, List("p", partition, floor: Long)) if cql == statements.selectHighestSequenceNrGreaterThan =>
      val found = messages.collect { case (nr, `partition`) if nr > floor => nr }
      found.maxOption.map(nr => FakeDb.row("sequence_nr" -> nr)).toList

    case (cql, List("p", partition, to: Long)) if cql == statements.deleteMessages =>
      messages = messages.filterNot { case (nr, inPartition) => inPartition == partition && nr <= to }
      Nil

    case other => throw new UnsupportedOperationException(other.toString)
  }
}

object FakeJournalTables {

  /**
   * The partitions of the events of some writes. As in the journal, all events of a write go to the partition of the last
   * one.
   *
   * @param sizes sizes of the writes. A write that would need three partitions is made smaller, because the journal
   *              refuses those.
   */
  def partitionsOf(sizes: Seq[Int], partitionSize: Long): Vector[Long] =
    sizes.foldLeft(Vector.empty[Long]) { (stored, size) =>
      val first              = stored.size + 1L
      val endOfNextPartition = (Partitions.partitionNr(first, partitionSize) + 2) * partitionSize
      val last               = math.min(first + size - 1, endOfNextPartition)
      stored ++ Vector.fill((last - first + 1).toInt)(Partitions.partitionNr(last, partitionSize))
    }
}
