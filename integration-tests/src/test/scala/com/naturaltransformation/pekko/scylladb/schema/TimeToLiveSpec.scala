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

package com.naturaltransformation.pekko.scylladb.schema

import scala.jdk.CollectionConverters._

import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, StoredRows}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.persistence.query.PersistenceQuery
import org.apache.pekko.testkit.EventFilter

/** Events that are kept in the tag_views table only for some time. The journal keeps them forever. */
class TimeToLiveSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb.events-by-tag {
        compaction-strategy {
          class = "TimeWindowCompactionStrategy"
          compaction_window_unit = "HOURS"
          compaction_window_size = 1
        }
        time-to-live = 2d
      }
    """)
    with StoredRows {

  private val twoDays = 172800

  /** An actor system with a keyspace of its own, because the time to live is a property of the table. */
  private def withTimeToLive(settings: String)(test: (ActorSystem, String) => Unit): Unit = {
    val name  = s"${keyspace}_2"
    val other = newSystem(s"""
      pekko.persistence.scylladb {
        journal.keyspace = $name
        snapshot.keyspace = $name
        events-by-tag { $settings }
      }
    """)
    try test(other, name)
    finally {
      shutdown(other)
      cql(s"DROP KEYSPACE IF EXISTS $name")
    }
  }

  "The table tag_views" must {

    "have the configured options" in {
      val options = cql(
        "SELECT default_time_to_live, compaction FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?",
        keyspace,
        "tag_views"
      ).head
      options.getInt("default_time_to_live") shouldBe twoDays
      options.getMap("compaction", classOf[String], classOf[String]).asScala should contain allOf (
        "class"                  -> "TimeWindowCompactionStrategy",
        "compaction_window_unit" -> "HOURS",
        "compaction_window_size" -> "1"
      )
    }

    "be the only one whose rows expire" in {
      val (pid, tag) = (newPid(), newTag())
      withEntity(pid)(persist(_, tagged(1, 3, tag): _*))
      currentEventsOfTag(tag) shouldBe List("e-1", "e-2", "e-3")

      def timesToLive(table: String): Set[Int] =
        cql(s"SELECT TTL(event) AS seconds FROM $keyspace.$table").map(_.getInt("seconds")).toSet
      all(timesToLive("tag_views")) should (be > 0 and be <= twoDays)
      timesToLive("messages") shouldBe Set(0) // which means that there is none
    }

    "not get the events back that have expired" in {
      withTimeToLive("time-to-live = 5s") { (other, otherKeyspace) =>
        val (pid, tag) = (newPid(), newTag())

        def numbersWithinTag: List[Long] =
          cql(s"SELECT tag_pid_sequence_nr FROM $otherKeyspace.tag_views").map(_.getLong("tag_pid_sequence_nr"))
        def savedProgress: List[Long] =
          cql(s"SELECT tag_pid_sequence_nr FROM $otherKeyspace.tag_write_progress").map(
            _.getLong("tag_pid_sequence_nr")
          )

        initialize(other, ScyllaReadJournal.Identifier)
        val entity = start(pid, in = other)
        persist(entity, tagged(1, 3, tag): _*)
        stop(entity)
        eventually(savedProgress shouldBe List(3))
        eventually(numbersWithinTag shouldBe Nil)

        // A recovery looks for events that are missing in the table. These ones are not missing.
        val restarted = start(pid, in = other)
        numbersWithinTag shouldBe Nil
        persist(restarted, tagged(4, 4, tag): _*)
        eventually(savedProgress shouldBe List(4))
        stop(restarted)
      }
    }
  }

  "A combination that ScyllaDB refuses" must {

    "be logged with the reason" in {
      // At most 50 windows are allowed.
      withTimeToLive("time-to-live = 3d") { (other, otherKeyspace) =>
        val reason = "Failed to create journal keyspace and tables: .*default_time_to_live=259200.*72 windows"
        EventFilter
          .warning(pattern = reason, occurrences = 1)
          .intercept {
            val queries = PersistenceQuery(other).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)
            queries.initialize().failed.futureValue
          }(other)
        cql("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?", otherKeyspace)
          .map(_.getString("table_name")) should (contain("messages") and not contain "tag_views")
      }
    }
  }
}
