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

import com.typesafe.config.{ConfigException, ConfigFactory}

import com.naturaltransformation.pekko.scylladb.cleanup.CleanupSettings
import com.naturaltransformation.pekko.scylladb.reconciler.ReconciliationSettings
import com.naturaltransformation.pekko.scylladb.schema.{KeyspaceSettings, Replication, TableOptions}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.TestKit

import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks._
import org.scalatest.wordspec.AnyWordSpecLike

/** Settings of the journal, the snapshot store and the queries. For the others see [[EventsByTagSettingsSpec]]. */
class PluginSettingsSpec
    extends TestKit(ActorSystem("PluginSettingsSpec"))
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {

  override protected def afterAll(): Unit = shutdown(system)

  private def failure(overrides: String): String =
    (the[IllegalArgumentException] thrownBy TestSettings(overrides)).getMessage

  private val defaultReplication  = Replication.EveryDataCenter(1)
  private val defaultTableOptions =
    TableOptions(
      Map("class" -> "IncrementalCompactionStrategy"),
      864000,
      tombstoneGcMode = None,
      timeToLiveSeconds = None
    )

  "The default settings" must {

    val settings = TestSettings()

    "be those of the documentation for the journal" in {
      import settings.journalSettings._
      keyspace shouldBe KeyspaceSettings("pekko", autoCreate = false, defaultReplication, tablets = None)
      tablesAutoCreate shouldBe false
      List(table, metadataTable, allPersistenceIdsTable) shouldBe List("messages", "metadata", "all_persistence_ids")
      tableOptions shouldBe defaultTableOptions
      // Existing tables of Pekko Persistence Cassandra have this partition size.
      targetPartitionSize shouldBe 500000
      maxMessageBatchSize shouldBe 100
      supportDeletes shouldBe true
      supportAllPersistenceIds shouldBe true
      coordinatedShutdownOnError shouldBe false
      List(readProfile, writeProfile).distinct shouldBe List("pekko-persistence-scylladb-profile")
    }

    // Otherwise the circuit breaker opens because of recoveries that repair many tag writes.
    "let the circuit breaker of the journal wait longer than a recovery" in {
      val config  = ConfigFactory.load().getConfig("pekko.persistence")
      val journal =
        config.getConfig("scylladb.journal").withFallback(config.getConfig("journal-plugin-fallback"))
      journal.getDuration("circuit-breaker.call-timeout") should be > journal.getDuration("recovery-event-timeout")
    }

    "be those of the documentation for the snapshot store" in {
      import settings.snapshotSettings._
      keyspace shouldBe KeyspaceSettings("pekko_snapshot", autoCreate = false, defaultReplication, tablets = None)
      tablesAutoCreate shouldBe false
      table shouldBe "snapshots"
      tableOptions shouldBe defaultTableOptions
      maxLoadAttempts shouldBe 3
      List(readProfile, writeProfile).distinct shouldBe List("pekko-persistence-scylladb-snapshot-profile")
    }

    "be those of the documentation for the queries and the health check" in {
      settings.querySettings.readProfile shouldBe "pekko-persistence-scylladb-profile"
      settings.querySettings.refreshInterval shouldBe 3.seconds
      settings.querySettings.gapFreeSequenceNumbers shouldBe true
      settings.querySettings.eventsByPersistenceIdEventTimeout shouldBe 10.seconds
      settings.querySettings.deserializationParallelism shouldBe 1
      settings.healthCheckSettings.pluginLocation shouldBe PluginSettings.DefaultConfigPath
      settings.healthCheckSettings.timeout shouldBe 500.millis
      settings.healthCheckSettings.healthCheckCql shouldBe "SELECT now() FROM system.local"
    }

    "not delete anything with the cleanup tool" in {
      val cleanup = new CleanupSettings(TestSettings.config().getConfig("cleanup"))
      cleanup.dryRun shouldBe true
      cleanup.pluginLocation shouldBe PluginSettings.DefaultConfigPath
      cleanup.operationTimeout shouldBe 10.seconds
      cleanup.getOperationTimeout shouldBe java.time.Duration.ofSeconds(10)
      cleanup.logProgressEvery shouldBe 100
      val reconciliation = new ReconciliationSettings(TestSettings.config().getConfig("reconciler"))
      reconciliation.pluginLocation shouldBe PluginSettings.DefaultConfigPath
      List(reconciliation.readProfile, reconciliation.writeProfile).distinct shouldBe
        List("pekko-persistence-scylladb-profile")
    }
  }

  "Every setting" must {

    "be read from its own path" in {
      val settings = TestSettings("""
        read-profile = r1, write-profile = w1, coordinated-shutdown-on-error = on
        journal {
          keyspace-autocreate = on, tables-autocreate = on
          table = t1, metadata-table = t2, all-persistence-ids-table = t3
          target-partition-size = 1, max-message-batch-size = 2
          support-deletes = off, support-all-persistence-ids = off
        }
        query {
          read-profile = r2, refresh-interval = 1500ms, gap-free-sequence-numbers = off
          events-by-persistence-id-gap-timeout = 1m, deserialization-parallelism = 4, plugin-dispatcher = d
        }
        snapshot { read-profile = r3, write-profile = w3, table = t4, tables-autocreate = on, max-load-attempts = 5 }
      """)

      val journal = settings.journalSettings
      List(journal.readProfile, journal.writeProfile) shouldBe List("r1", "w1")
      List(journal.table, journal.metadataTable, journal.allPersistenceIdsTable) shouldBe List("t1", "t2", "t3")
      List(journal.targetPartitionSize, journal.maxMessageBatchSize) shouldBe List(1, 2)
      List(journal.supportDeletes, journal.supportAllPersistenceIds) shouldBe List(false, false)
      List(journal.keyspace.autoCreate, journal.tablesAutoCreate, journal.coordinatedShutdownOnError) shouldBe
        List(true, true, true)

      val query = settings.querySettings
      List(query.readProfile, query.pluginDispatcher) shouldBe List("r2", "d")
      List(query.refreshInterval, query.eventsByPersistenceIdEventTimeout) shouldBe List(1500.millis, 1.minute)
      query.gapFreeSequenceNumbers shouldBe false
      query.deserializationParallelism shouldBe 4

      val snapshot = settings.snapshotSettings
      List(snapshot.readProfile, snapshot.writeProfile, snapshot.table) shouldBe List("r3", "w3", "t4")
      snapshot.tablesAutoCreate shouldBe true
      snapshot.maxLoadAttempts shouldBe 5
    }
  }

  "Invalid settings" must {

    "be rejected, and the message must tell which one it is" in {
      forAll(
        Table(
          "setting"                                         -> "message",
          "journal.target-partition-size = 0"               -> "target-partition-size must be greater than 0, but was 0",
          "journal.target-partition-size = -5"              -> "target-partition-size must be greater than 0, but was -5",
          "journal.max-message-batch-size = 0"              -> "max-message-batch-size must be greater than 0, but was 0",
          "snapshot.max-load-attempts = 0"                  -> "max-load-attempts must be greater than 0, but was 0",
          """journal.keyspace = "a b""""                    -> "Invalid keyspace name [a b]",
          """snapshot.keyspace = "a b""""                   -> "Invalid keyspace name [a b]",
          """journal.table = "a b""""                       -> "Invalid table name [a b]",
          """journal.metadata-table = "a b""""              -> "Invalid table name [a b]",
          """journal.all-persistence-ids-table = "a b""""   -> "Invalid table name [a b]",
          """events-by-tag.table = "a b""""                 -> "Invalid table name [a b]",
          """snapshot.table = "a b""""                      -> "Invalid table name [a b]",
          "journal.tablets = 8"                             -> "tablets must be default, on or off",
          "snapshot.tablets = 8"                            -> "tablets must be default, on or off",
          "journal.table-compaction-strategy.class = null"  -> "table-compaction-strategy must have a class",
          "snapshot.table-compaction-strategy.class = null" -> "table-compaction-strategy must have a class",
          "events-by-tag.compaction-strategy.class = null"  -> "compaction-strategy must have a class"
        )
      )((setting, message) => failure(setting) should include(message))
    }

    "be rejected when they have the wrong type" in {
      a[ConfigException.WrongType] should be thrownBy TestSettings("journal.support-deletes = 7 days")
      a[ConfigException.BadValue] should be thrownBy TestSettings("query.refresh-interval = often")
    }
  }

  "A list in the configuration" must {

    def list(setting: String): List[String] = getListFromConfig(TestSettings.config(setting), "a")

    "be a list, a string with commas, or numbered paths" in {
      list("a = [x, y]") shouldBe List("x", "y")
      list("""a = "x, y ,,z"""") shouldBe List("x", "y", "z")
      list("a.1 = y, a.0 = x, a.10 = z") shouldBe List("x", "y", "z")
    }

    "be empty when there is nothing in it" in {
      list("a = []") shouldBe Nil
      list("""a = """"") shouldBe Nil
      list("""a = " , """") shouldBe Nil
    }

    "be rejected when it is something else" in {
      (the[IllegalArgumentException] thrownBy list("a = 5")).getMessage should include("a should be a List")
      a[ConfigException.Missing] should be thrownBy list("b = 5")
    }
  }
}
