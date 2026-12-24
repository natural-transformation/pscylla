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

import java.nio.charset.StandardCharsets.UTF_8

import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.cql.Row
import com.datastax.oss.driver.api.core.uuid.Uuids
import com.datastax.oss.protocol.internal.util.Bytes

import com.naturaltransformation.pekko.scylladb.journal.SpecialEvents.Versioned
import com.naturaltransformation.pekko.scylladb.util.TimeUuids

import org.apache.pekko.persistence.journal.Tagged

/** What the journal stores. Other versions of this library have to read it, and maybe also other tools. */
class StoredEventsSpec extends JournalSuite(SpecialEvents.config) {

  private def textOf(row: Row): String = new String(Bytes.getArray(row.getByteBuffer("event")), UTF_8)

  /** What ScyllaDB has really written for each row, including tombstones. A normal query can't show them. */
  private def writtenCells(pid: String): List[String] =
    cql(s"SELECT * FROM MUTATION_FRAGMENTS($keyspace.messages) WHERE persistence_id = ? AND partition_nr = 0", pid)
      .filter(_.getString("mutation_fragment_kind") == "clustering row")
      .map(_.getString("metadata"))

  "The messages table" must {

    "contain an event, and how to deserialize it" in {
      val pid    = newPid()
      val before = System.currentTimeMillis()
      val entity = start(pid)
      persist(entity, "text", Versioned("versioned"))
      stop(entity)
      val after = System.currentTimeMillis()

      val rows = rowsOf(pid)
      rows.map(textOf) shouldBe List("text", "versioned")
      rows.map(_.getInt("ser_id")) shouldBe List(CassandraPlugin.StringSerializerId, VersionedSerializer.Id)
      rows.map(_.getString("ser_manifest")) shouldBe List("", "v2")
      rows.map(_.getString("event_manifest")) shouldBe List("", "")
      rows.map(_.getLong("sequence_nr")) shouldBe List(1, 2)
      rows.map(_.getLong("partition_nr")) shouldBe List(0, 0)
      rows.foreach { row =>
        val time = Uuids.unixTimestamp(row.getUuid("timestamp"))
        time should (be >= before and be <= after)
        // The start of the hour in milliseconds, as text.
        row.getString("timebucket") shouldBe (time / 3600000 * 3600000).toString
      }
    }

    "have nothing in the columns for tags and metadata when an event has none" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, event(1), Tagged(event(2), Set("blue")), Tagged(event(3), Set.empty[String]))
      stop(entity)

      val optional = List("tags", "meta", "meta_ser_id", "meta_ser_manifest")
      rowsOf(pid).map(row => optional.filterNot(row.isNull)) shouldBe List(Nil, List("tags"), Nil)

      // Writing null would look the same in a query. But it leaves a tombstone for every column of every event.
      val written = writtenCells(pid)
      written should have size 3
      all(written) should include("\"event\"")
      written.map(cells => optional.filter(name => cells.contains(s"\"$name\""))) shouldBe List(Nil, List("tags"), Nil)
    }

    "contain the tags of an event, and the event without them" in {
      val pid    = newPid()
      val entity = start(pid)
      persistAll(entity, List(Tagged("one", Set("blue")), Tagged("two", Set("blue", "green")), "three"))
      stop(entity)
      rowsOf(pid).map(row => textOf(row) -> row.getSet("tags", classOf[String]).asScala) shouldBe
        List("one" -> Set("blue"), "two" -> Set("blue", "green"), "three" -> Set.empty)
    }

    "tell the incarnations of a persistent actor apart" in {
      val pid = newPid()
      (1 to 3).foreach { incarnation =>
        val entity = start(pid)
        persist(entity, event(2L * incarnation - 1), event(2L * incarnation))
        stop(entity)
      }
      // The replay filter needs this to find events of actors that ran at the same time.
      val writers = rowsOf(pid).map(_.getString("writer_uuid"))
      writers.distinct should have size 3
      writers shouldBe writers.distinct.flatMap(writer => List(writer, writer))
    }

    "have times in the order of the events, also when they are written together" in {
      val pid    = newPid()
      val entity = start(pid)
      persistAsync(entity, events(1 to 300))
      persistAll(entity, events(301 to 400))
      stop(entity)
      // Queries by tag depend on this order.
      val times = rowsOf(pid).map(_.getUuid("timestamp"))
      times should have size 400
      times.distinct should have size 400
      times shouldBe times.sorted(TimeUuids.ordering)
    }
  }

  "The all_persistence_ids table" must {

    "contain every persistence id that has events" in {
      def isKnown(pid: String): Boolean =
        cql(s"SELECT persistence_id FROM $keyspace.all_persistence_ids WHERE persistence_id = ?", pid).nonEmpty

      val (one, all, async, none) = (newPid(), newPid(), newPid(), newPid())
      val entities                = List(one, all, async, none).map(start(_))
      persist(entities(0), event(1))
      persistAll(entities(1), events(1 to 3))
      persistAsync(entities(2), events(1 to 3))
      entities.foreach(stop)
      List(one, all, async).filterNot(isKnown) shouldBe empty
      isKnown(none) shouldBe false
    }
  }
}
