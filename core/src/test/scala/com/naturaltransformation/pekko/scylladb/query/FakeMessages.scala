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

package com.naturaltransformation.pekko.scylladb.query

import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.Future

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, Row}

import com.naturaltransformation.pekko.scylladb.FakeDb
import com.naturaltransformation.pekko.scylladb.journal.Partitions.partitionNr

/** An event in the messages table. */
final case class FakeEvent(sequenceNr: Long, partition: Long) {
  def row: Row = FakeDb.row("sequence_nr" -> sequenceNr, "partition_nr" -> partition)
}

/**
 * The messages table of one persistence id, in memory.
 *
 * @param cut splits the rows of a query into pages. It may add empty ones.
 */
class FakeMessages(events: Seq[FakeEvent], deleted: Long = 0, cut: Seq[Row] => List[Seq[Row]] = rows => List(rows))
    extends EventsReader {

  @volatile private var stored: Seq[FakeEvent] = events
  private val queryCount                       = new AtomicInteger

  def add(event: FakeEvent): Unit = synchronized { stored = stored :+ event }

  /** How many queries there have been, to notice a stage that asks the same again and again. */
  def queries: Int = queryCount.get

  override def deletedTo(persistenceId: String): Future[Long] = Future.successful(deleted)

  override def events(persistenceId: String, partition: Long, from: Long, to: Long): Future[AsyncResultSet] = {
    queryCount.incrementAndGet()
    val rows = stored
      .filter(e => e.partition == partition && e.sequenceNr >= from && e.sequenceNr <= to)
      .sortBy(_.sequenceNr)
      .map(_.row)
    val pages = cut(rows)
    Future.successful(FakeDb.pages(pages.head, pages.tail: _*))
  }

  override def hasEvents(persistenceId: String, partition: Long): Future[Boolean] = {
    queryCount.incrementAndGet()
    Future.successful(stored.exists(_.partition == partition))
  }
}

object FakeMessages {

  /** Stores writes of the given sizes in the same way as the journal: all events go to the partition of the last one. */
  def written(writeSizes: Seq[Int], partitionSize: Long): Seq[FakeEvent] =
    writeSizes
      .foldLeft((Vector.empty[FakeEvent], 1L)) { case ((events, first), size) =>
        val last      = first + size - 1
        val partition = partitionNr(last, partitionSize)
        (events ++ (first to last).map(FakeEvent(_, partition)), last + 1)
      }
      ._1
}
