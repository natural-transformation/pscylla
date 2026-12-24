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

package com.naturaltransformation.pekko.scylladb.session

import scala.concurrent.duration._
import scala.concurrent.{Await, Future, Promise}
import scala.jdk.FutureConverters._

import com.datastax.oss.driver.api.core.CqlSession
import com.typesafe.config.ConfigFactory

import org.apache.pekko.Done
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.{EventFilter, TestKit}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.{Eventually, ScalaFutures}
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike

object ScyllaSessionRegistrySpec {

  private val config = ConfigFactory.load(
    ConfigFactory
      .parseString("""
    pekko.loggers = ["org.apache.pekko.testkit.TestEventListener"]
    first  = ${pekko.persistence.scylladb}
    second = ${pekko.persistence.scylladb}
    third  = ${pekko.persistence.scylladb}
  """).withFallback(FakeConnections.config)
  )
}

class ScyllaSessionRegistrySpec
    extends AnyWordSpecLike
    with Matchers
    with ScalaFutures
    with Eventually
    with BeforeAndAfterAll {
  import ScyllaSessionRegistrySpec._

  // The registry closes sessions at the end of an actor system. So every test has its own one.
  private var systems = List.empty[ActorSystem]

  private def newSystem(): ActorSystem = {
    val system = ActorSystem("ScyllaSessionRegistrySpec", config)
    systems ::= system
    system
  }

  override protected def afterAll(): Unit = systems.foreach(TestKit.shutdownActorSystem(_))

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(20, Millis))

  private val failure = new RuntimeException("keyspace can't be created")

  "The registry" must {

    "have one session for each plugin configuration" in {
      val system   = newSystem()
      val registry = ScyllaSessionRegistry(system)
      val first    = registry.sessionFor("first")
      registry.sessionFor("first") should be theSameInstanceAs first
      registry.sessionFor("second") should not be theSameInstanceAs(first)
      // They connect when they are needed.
      FakeConnections(system).all shouldBe Nil

      first.underlying().futureValue
      registry.sessionFor("second").underlying().futureValue
      FakeConnections(system).all should have size 2
    }

    "initialize a session once, before anything else uses it" in {
      val system = newSystem()
      import system.dispatcher
      val initialized = Promise[Done]()

      def init(driver: CqlSession): Future[Done] =
        driver.executeAsync("CREATE KEYSPACE").asScala.flatMap(_ => initialized.future)

      val session = ScyllaSessionRegistry(system).sessionFor("first", init)
      val users   = Future.traverse((1 to 20).toList)(nr => session.executeDDL(s"statement $nr"))
      eventually(FakeConnections(system).all.flatMap(_.statements) should have size 1)
      initialized.success(Done)
      users.futureValue

      FakeConnections(system).all should have size 1
      val statements = FakeConnections(system).all.head.statements.map(_.cql)
      statements.head shouldBe "CREATE KEYSPACE"
      statements.tail.toSet shouldBe (1 to 20).map(nr => s"statement $nr").toSet
      statements should have size 21
    }

    "only use the initialization of the first caller" in {
      val system   = newSystem()
      val registry = ScyllaSessionRegistry(system)
      registry.sessionFor("first", _ => Future.successful(Done))
      registry.sessionFor("first", _ => Future.failed(failure)).underlying().futureValue
    }

    List[(String, CqlSession => Future[Done])](
      "fails"  -> (_ => Future.failed(failure)),
      "throws" -> (_ => throw failure)
    ).foreach { case (what, failingInit) =>
      s"close the connection when the initialization $what, and open a new one next time" in {
        implicit val system: ActorSystem = newSystem()
        @volatile var works              = false
        val session                      = ScyllaSessionRegistry(system)
          .sessionFor("first", driver => if (works) Future.successful(Done) else failingInit(driver))

        // The log is the only place where an application sees why nothing works.
        EventFilter[RuntimeException](start = "Failed to open ScyllaDB session [first]", occurrences = 1).intercept {
          session.underlying().failed.futureValue shouldBe failure
        }
        eventually(FakeConnections(system).all.map(_.timesClosed) shouldBe List(1))

        works = true
        val driver = session.underlying().futureValue
        FakeConnections(system).all.map(_.timesClosed) shouldBe List(1, 0)
        driver should be theSameInstanceAs FakeConnections(system).all.last.session
      }
    }
  }

  "A connection that can't be opened" must {

    "be logged, and be tried again" in {
      implicit val system: ActorSystem = newSystem()
      val connections                  = FakeConnections(system)
      val session                      = ScyllaSessionRegistry(system).sessionFor("first")
      val unreachable                  = new RuntimeException("no host is available")

      def expectFailure(): Unit =
        EventFilter[RuntimeException](start = "Failed to open ScyllaDB session [first]", occurrences = 1).intercept {
          session.underlying().failed.futureValue shouldBe unreachable
        }

      connections.ready = Future.failed(unreachable)
      expectFailure()
      connections.broken = Some(unreachable)
      expectFailure()

      connections.ready = Future.unit
      connections.broken = None
      session.underlying().futureValue should be theSameInstanceAs connections.all.last.session
    }
  }

  "The end of an actor system" must {

    "close all sessions that are open, and not open others" in {
      val system      = newSystem()
      val connections = FakeConnections(system)
      val registry    = ScyllaSessionRegistry(system)
      registry.sessionFor("first").underlying().futureValue
      registry.sessionFor("second").underlying().futureValue
      registry.sessionFor("third")
      connections.all.map(_.timesClosed) shouldBe List(0, 0)

      Await.result(system.terminate(), 30.seconds)
      eventually(connections.all.map(_.timesClosed) shouldBe List(1, 1))
    }

    "close a session that is still being opened" in {
      // This happens when an application gives up because the database is not there yet.
      val system      = newSystem()
      val connections = FakeConnections(system)
      val ready       = Promise[Done]()
      connections.ready = ready.future
      ScyllaSessionRegistry(system).sessionFor("first").underlying()
      eventually(connections.all.map(_.timesClosed) shouldBe List(0))

      Await.result(system.terminate(), 30.seconds)
      ready.success(Done)
      eventually(connections.all.map(_.timesClosed) shouldBe List(1))
    }
  }
}
