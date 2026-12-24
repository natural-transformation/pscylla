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

import com.typesafe.config.{Config, ConfigFactory}

import com.naturaltransformation.pekko.scylladb.reconciler.{Reconciliation, ReconciliationSettings}

import org.apache.pekko.actor.{ActorSystem, Props}
import org.apache.pekko.persistence.Recovery
import org.apache.pekko.stream.scaladsl.Sink

object ToolsOfSecondPluginSpec {

  /** Uses the second plugin. */
  class SecondEntity(pid: String) extends TestEntity(pid, Recovery()) {
    override def journalPluginId: String  = "second-plugin.journal"
    override def snapshotPluginId: String = "second-plugin.snapshot"
  }
}

/**
 * The tools in an application that has two plugins, each with its own keyspace. The second one is configured as
 * reference.conf recommends it.
 */
class ToolsOfSecondPluginSpec extends ScyllaSpec with StoredRows {
  import ToolsOfSecondPluginSpec._

  private lazy val second = s"${keyspace}_second"

  override def newSystem(moreOverrides: String = ""): ActorSystem = {
    val config = ConfigFactory.parseString(s"""
      pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 1h
      second-plugin = $${pekko.persistence.scylladb}
      second-plugin {
        journal.keyspace = $second
        snapshot.keyspace = $second
      }
    """)
    ActorSystem(
      getClass.getSimpleName,
      config.withFallback(TestConfig.forKeyspace(keyspace)).withFallback(ConfigFactory.load()).resolve()
    )
  }

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    initialize(system, "second-plugin.query")
  }

  override protected def afterAll(): Unit = {
    super.afterAll()
    cql(s"DROP KEYSPACE IF EXISTS $second")
  }

  /** The settings of a tool, for the second plugin. */
  private def settings(tool: String): Config =
    ConfigFactory
      .parseString("plugin-location = second-plugin")
      .withFallback(system.settings.config.getConfig(s"pekko.persistence.scylladb.$tool"))

  /** The tables in which the second plugin has rows of the persistence id. */
  private def storedInSecond(pid: String): Set[String] =
    Set("messages", "metadata", "all_persistence_ids", "tag_views", "tag_write_progress", "snapshots").filter { table =>
      cql(s"SELECT persistence_id FROM $second.$table").exists(_.getString("persistence_id") == pid)
    }

  /** The same persistence id in both plugins, with the same tag. */
  private def newEntities(tag: String): String = {
    val pid = newPid()
    List(TestEntity.props(pid), Props(new SecondEntity(pid))).foreach { props =>
      val entity = system.actorOf(props)
      persist(entity, tagged(1, 3, tag): _*)
      takeSnapshot(entity)
      stop(entity)
    }
    awaitTagProgress(pid, tag, 3)
    eventually(storedInSecond(pid) should contain("tag_write_progress"))
    pid
  }

  "The cleanup tool" must {
    "delete everything of the plugin that it is configured for, and nothing else" in {
      val pid    = newEntities(newTag())
      val before = stored(pid)
      newCleanup("plugin-location = second-plugin").deleteAll(pid, neverUsePersistenceIdAgain = true).futureValue

      storedInSecond(pid) shouldBe empty
      stored(pid) shouldBe before
    }
  }

  "The reconciliation tool" must {
    "only change the tags of the plugin that it is configured for" in {
      val tag            = newTag()
      val pid            = newEntities(tag)
      val before         = stored(pid)
      val reconciliation = new Reconciliation(system, new ReconciliationSettings(settings("reconciler")))

      reconciliation.deleteTagViewForPersistenceIds(Set(pid), tag).futureValue
      storedInSecond(pid) should contain noneOf ("tag_views", "tag_write_progress")
      reconciliation.rebuildTagViewForPersistenceIds(pid).futureValue
      storedInSecond(pid) should contain("tag_views")
      eventually(reconciliation.allTags().runWith(Sink.seq).futureValue should contain(tag))
      stored(pid) shouldBe before
    }
  }

  "The schema" must {
    "be that of the given plugin" in {
      new ScyllaSchema(system, "second-plugin").createJournalKeyspaceStatement should include(second)
      new ScyllaSchema(system).createJournalKeyspaceStatement should not include second
    }
  }
}
