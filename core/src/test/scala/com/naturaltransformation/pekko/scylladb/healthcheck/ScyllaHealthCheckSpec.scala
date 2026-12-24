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

package com.naturaltransformation.pekko.scylladb.healthcheck

import scala.concurrent.{Future, Promise}

import com.datastax.oss.driver.api.core.cql.AsyncResultSet
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.FakeDb
import com.naturaltransformation.pekko.scylladb.journal.JournalStatus
import com.naturaltransformation.pekko.scylladb.session.FakeConnections

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.TestKit

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

object ScyllaHealthCheckSpec {

  private val config = ConfigFactory.load(
    ConfigFactory
      .parseString("""
    pekko.persistence.scylladb.healthcheck {
      plugin-location = my-plugin
      health-check-cql = "SELECT my_check"
      timeout = 20s
    }
    my-plugin = ${pekko.persistence.scylladb}
  """).withFallback(FakeConnections.config)
  )
}

/** What the health check says when the database is not fine. A real one is hard to break in these ways. */
class ScyllaHealthCheckSpec extends AnyWordSpec with Matchers with ScalaFutures with BeforeAndAfterAll {
  import ScyllaHealthCheckSpec._

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(20, Millis))

  // Every test has its own actor system, because a session and the state of the journal belong to one.
  private var systems = List.empty[ActorSystem]

  private def newSystem(overrides: String = ""): ActorSystem = {
    val system = ActorSystem("ScyllaHealthCheckSpec", ConfigFactory.parseString(overrides).withFallback(config))
    systems ::= system
    system
  }

  override protected def afterAll(): Unit = systems.foreach(TestKit.shutdownActorSystem(_))

  private val failure = new RuntimeException("not enough replicas")

  "The health check" must {

    "succeed when the query gets an answer, also when that has no rows" in {
      val system = newSystem()
      val check  = new ScyllaHealthCheck(system)
      check().futureValue shouldBe true
      FakeConnections(system).answer = _ => Future.successful(FakeDb.pages(List(FakeDb.row("a" -> 1))))
      check().futureValue shouldBe true
      FakeConnections(system).all.flatMap(_.statements).map(_.cql) shouldBe List.fill(2)("SELECT my_check")
    }

    "fail while the query fails" in {
      val system = newSystem()
      val check  = new ScyllaHealthCheck(system)
      FakeConnections(system).answer = _ => Future.failed(failure)
      check().futureValue shouldBe false
      FakeConnections(system).answer = _ => Future.successful(FakeDb.pages(Nil))
      check().futureValue shouldBe true
    }

    "fail while there is no connection" in {
      val system = newSystem()
      val check  = new ScyllaHealthCheck(system)
      FakeConnections(system).ready = Future.failed(failure)
      check().futureValue shouldBe false
      FakeConnections(system).ready = Future.unit
      check().futureValue shouldBe true
    }

    "fail when it takes too long" in {
      val system = newSystem("pekko.persistence.scylladb.healthcheck.timeout = 50ms")
      FakeConnections(system).answer = _ => Promise[AsyncResultSet]().future
      new ScyllaHealthCheck(system)().futureValue shouldBe false
    }

    "fail when the journal has stopped, because it doesn't start again" in {
      val system = newSystem()
      val check  = new ScyllaHealthCheck(system)
      JournalStatus(system).markStopped("another-plugin")
      check().futureValue shouldBe true
      JournalStatus(system).markStopped("my-plugin")
      check().futureValue shouldBe false
    }
  }
}
