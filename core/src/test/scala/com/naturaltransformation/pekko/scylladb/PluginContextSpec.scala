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

import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.session.FakeConnections

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.TestKit

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike

object PluginContextSpec {

  private val config = ConfigFactory.load(
    ConfigFactory
      .parseString("""
    with-schema = ${pekko.persistence.scylladb}
    with-schema.journal { keyspace = my_journal, keyspace-autocreate = on, tables-autocreate = on }
    without-schema = ${pekko.persistence.scylladb}
  """).withFallback(FakeConnections.config)
  )
}

class PluginContextSpec
    extends TestKit(ActorSystem("PluginContextSpec", PluginContextSpec.config))
    with AnyWordSpecLike
    with Matchers
    with ScalaFutures
    with BeforeAndAfterAll {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(20, Millis))

  override protected def afterAll(): Unit = shutdown(system)

  /** The connection that was opened last. */
  private def lastStatements: List[String] = FakeConnections(system).all.last.statements.map(_.cql)

  "The parts of a plugin" must {

    "share a session, which creates the schema before its first use" in {
      val journal = new PluginContext(system, "with-schema")
      val queries = new PluginContext(system, "with-schema")
      journal.session should be theSameInstanceAs queries.session

      queries.session.selectOne("SELECT a").futureValue
      journal.session.selectOne("SELECT b").futureValue
      lastStatements.head should startWith("CREATE KEYSPACE IF NOT EXISTS my_journal")
      lastStatements.tail.init.init.foreach(_ should startWith("CREATE TABLE IF NOT EXISTS my_journal."))
      lastStatements.takeRight(2) shouldBe List("SELECT a", "SELECT b")
    }

    "use the settings of their own configuration" in {
      val plugin = new PluginContext(system, "without-schema")
      plugin.settings.journalSettings.keyspace.name shouldBe "pekko"
      plugin.statements.selectDeletedTo shouldBe "SELECT deleted_to FROM pekko.metadata WHERE persistence_id = ?"
      plugin.session.selectOne("SELECT a").futureValue
      lastStatements shouldBe List("SELECT a")
    }
  }
}
