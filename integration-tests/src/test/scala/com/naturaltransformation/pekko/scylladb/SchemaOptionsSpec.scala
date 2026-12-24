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

package com.naturaltransformation.pekko.scylladb

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import com.naturaltransformation.pekko.scylladb.journal.ObservedEntity
import com.naturaltransformation.pekko.scylladb.journal.ObservedEntity.RecoveryFailed

import org.apache.pekko.testkit.{EventFilter, TestProbe}

/** The options in the configuration reach the server. The tests ask ScyllaDB what it has created. */
class SchemaOptionsSpec extends SchemaSuite {

  private def keyspaceStatement(name: String): String =
    cql(s"DESCRIBE KEYSPACE $name").filter(_.getString("type") == "keyspace").map(_.getString("create_statement")).head

  private def tableStatement(name: String): String =
    cql(s"DESCRIBE TABLE $name").map(_.getString("create_statement")).head

  /** Compaction, gc_grace_seconds and default_time_to_live of a table. */
  private def optionsOf(inKeyspace: String, table: String): (Map[String, String], Int, Int) = {
    val row = cql(
      """SELECT compaction, gc_grace_seconds, default_time_to_live FROM system_schema.tables
        |WHERE keyspace_name = ? AND table_name = ?""".stripMargin,
      inKeyspace,
      table
    ).head
    (
      row.getMap("compaction", classOf[String], classOf[String]).asScala.toMap,
      row.getInt("gc_grace_seconds"),
      row.getInt("default_time_to_live")
    )
  }

  "New keyspaces and tables" must {

    "have default options that work with tablets" in {
      List(keyspace -> "messages", keyspace -> "tag_views", s"${keyspace}_s" -> "snapshots").foreach {
        case (inKeyspace, table) =>
          val (compaction, gcGraceSeconds, timeToLive) = optionsOf(inKeyspace, table)
          compaction("class") shouldBe "IncrementalCompactionStrategy"
          gcGraceSeconds shouldBe 864000
          timeToLive shouldBe 0
      }
      List(keyspace, s"${keyspace}_s").foreach(keyspaceStatement(_) should include("NetworkTopologyStrategy"))
    }

    "have the options that are configured" in {
      // The number of replicas is written once as a list, and once as in -Dpekko.persistence...factors.0=datacenter1:1
      val overrides = """
        pekko.persistence.scylladb {
          journal {
            tablets = on
            data-center-replication-factors = ["datacenter1:1"]
            table-compaction-strategy {
              class = IncrementalCompactionStrategy
              sstable_size_in_mb = 500
              space_amplification_goal = 1.5
            }
            tombstone-gc-mode = timeout
            gc-grace-seconds = 3600
          }
          events-by-tag {
            compaction-strategy {
              class = TimeWindowCompactionStrategy
              compaction_window_unit = HOURS
              compaction_window_size = 2
            }
            time-to-live = 2d
            tombstone-gc-mode = immediate
            gc-grace-seconds = 7200
          }
          snapshot {
            tablets = off
            data-center-replication-factors.0 = "datacenter1:1"
            table-compaction-strategy {
              class = LeveledCompactionStrategy
              sstable_size_in_mb = 200
            }
            tombstone-gc-mode = disabled
            gc-grace-seconds = 1800
          }
        }
      """
      withNodes(1, overrides) { (name, nodes) =>
        eventuallyUse(nodes.head)

        List(name -> true, s"${name}_s" -> false).foreach { case (created, tablets) =>
          keyspaceStatement(created) should include("NetworkTopologyStrategy")
          keyspaceStatement(created) should include("'datacenter1': '1'")
          keyspaceStatement(created) should include(s"tablets = {'enabled': $tablets}")
        }

        val (messages, messagesGrace, messagesTtl) = optionsOf(name, "messages")
        messages should contain allOf (
          "class"                    -> "IncrementalCompactionStrategy",
          "sstable_size_in_mb"       -> "500",
          "space_amplification_goal" -> "1.5"
        )
        (messagesGrace, messagesTtl) shouldBe (3600, 0)
        tableStatement(s"$name.messages") should include("'mode': 'timeout'")

        val (tagViews, tagViewsGrace, tagViewsTtl) = optionsOf(name, "tag_views")
        tagViews should contain allOf (
          "class"                  -> "TimeWindowCompactionStrategy",
          "compaction_window_unit" -> "HOURS",
          "compaction_window_size" -> "2"
        )
        (tagViewsGrace, tagViewsTtl) shouldBe (7200, 2 * 24 * 3600)
        tableStatement(s"$name.tag_views") should include("'mode': 'immediate'")

        val (snapshots, snapshotsGrace, snapshotsTtl) = optionsOf(s"${name}_s", "snapshots")
        snapshots should contain allOf ("class" -> "LeveledCompactionStrategy", "sstable_size_in_mb" -> "200")
        (snapshotsGrace, snapshotsTtl) shouldBe (1800, 0)
        tableStatement(s"${name}_s.snapshots") should include("'mode': 'disabled'")
      }
    }

    // README recommends this for tables that exist already.
    "accept another way to collect tombstones later" in {
      List(s"$keyspace.messages", s"$keyspace.tag_views", s"${keyspace}_s.snapshots").foreach { table =>
        cql(s"ALTER TABLE $table WITH tombstone_gc = {'mode': 'timeout'}")
        tableStatement(table) should include("'mode': 'timeout'")
      }
    }

    "work with SimpleStrategy, which doesn't support tablets" in {
      val overrides = """
        pekko.persistence.scylladb.journal.replication-strategy = SimpleStrategy
        pekko.persistence.scylladb.snapshot.replication-strategy = SimpleStrategy
      """
      withNodes(1, fewTables + overrides) { (name, nodes) =>
        eventuallyUse(nodes.head)
        List(name, s"${name}_s").foreach { created =>
          keyspaceStatement(created) should include("SimpleStrategy")
          keyspaceStatement(created) should not include "'enabled': true"
        }
      }
    }

    "not be created with an option that ScyllaDB doesn't know, and the log must say so" in {
      val overrides = """
        pekko.persistence.scylladb.journal.table-compaction-strategy.no_such_option = 1
        pekko.test.filter-leeway = 120s
      """
      withNodes(1, fewTables + overrides) { (_, nodes) =>
        val node     = nodes.head
        val observer = TestProbe()(node)
        EventFilter
          .warning(pattern = "Failed to create journal keyspace and tables: .*no_such_option", occurrences = 1)
          .intercept(node.actorOf(ObservedEntity.props(newPid(), observer.ref)))(node)
        observer.expectMsgType[RecoveryFailed](60.seconds)
      }
    }
  }
}
