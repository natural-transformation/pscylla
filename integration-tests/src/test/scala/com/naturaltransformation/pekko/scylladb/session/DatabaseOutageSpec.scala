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

import scala.concurrent.Future
import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.healthcheck.ScyllaHealthCheck
import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, StoredRows, TestEntity}

import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.event.Logging
import org.apache.pekko.persistence.query.{EventEnvelope, NoOffset, PersistenceQuery}
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.stream.testkit.scaladsl.TestSink
import org.apache.pekko.testkit.TestProbe

import org.scalatest.time.{Millis, Seconds, Span}

/** The database is not there, or it goes away. The plugin must go on by itself when it is back. */
class DatabaseOutageSpec extends ScyllaSpec("pekko.persistence.scylladb.healthcheck.timeout = 10s") with StoredRows {
  import DatabaseProxy.supervised

  // Everything that has failed is tried again, so this can take a while on a busy machine.
  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(120, Seconds), interval = Span(100, Millis))

  /** An actor system that only knows the proxy, which is closed at first. */
  private def withProxy(overrides: String = "")(test: (DatabaseProxy, ActorSystem) => Unit): Unit = {
    val database    = new DatabaseProxy
    val application = newSystem(s"$overrides\n${database.config}")
    try test(database, application)
    finally {
      shutdown(application, duration = 30.seconds)
      database.close()
    }
  }

  private def queriesOf(application: ActorSystem): ScyllaReadJournal =
    PersistenceQuery(application).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)

  private def eventsOf(query: Source[EventEnvelope, ?]): Future[Seq[Any]] = query.map(_.event).runWith(Sink.seq)

  /** Asks until there is an answer. There is none while the actor is stopped. */
  private def eventuallyStateOf(entity: ActorRef): TestEntity.State =
    eventually {
      val probe = TestProbe()
      entity.tell(TestEntity.GetState, probe.ref)
      probe.expectMsgType[TestEntity.State](1.second)
    }

  /** Waits for a warning. It can come several times, so EventFilter doesn't help. */
  private def expectWarning(application: ActorSystem, start: String)(cause: => Unit): Unit = {
    val probe = TestProbe()
    application.eventStream.subscribe(probe.ref, classOf[Logging.Warning])
    cause
    probe.fishForMessage(30.seconds) { case Logging.Warning(_, _, message) => message.toString.startsWith(start) }
    application.eventStream.unsubscribe(probe.ref)
  }

  "An application that starts before the database" must {

    "work as soon as the database is there" in {
      withProxy() { (database, application) =>
        val (pid, tag)  = (newPid(), newTag())
        val healthCheck = new ScyllaHealthCheck(application)
        val queries     = queriesOf(application)
        val entity      = supervised(pid, in = application)
        healthCheck().futureValue shouldBe false
        queries.currentPersistenceIds().runWith(Sink.seq).failed.futureValue
        eventsOf(queries.currentEventsByPersistenceId(pid, 0, 10)).failed.futureValue

        database.open()
        eventually(healthCheck().futureValue shouldBe true)
        eventuallyStateOf(entity) shouldBe TestEntity.State(Nil, replayed = 0, lastSequenceNr = 0)
        persist(entity, tagged(1, 2, tag): _*)
        takeSnapshot(entity)

        eventsOf(queries.currentEventsByPersistenceId(pid, 0, 10)).futureValue shouldBe List("e-1", "e-2")
        eventsOf(queries.currentEventsByTag(tag, NoOffset)).futureValue shouldBe List("e-1", "e-2")
        queries.currentPersistenceIds().runWith(Sink.seq).futureValue should contain(pid)
      }
    }

    "not even fail if the driver may wait for the database" in {
      withProxy("""
        datastax-java-driver.advanced.reconnect-on-init = true
        pekko.persistence.scylladb {
          journal {
            circuit-breaker.call-timeout = 120s
            recovery-event-timeout = 120s
          }
          snapshot.circuit-breaker.call-timeout = 120s
        }
      """) { (database, application) =>
        // Nobody starts this one again if it fails.
        val entity = application.actorOf(TestEntity.props(newPid()))
        entity ! TestEntity.GetState
        expectNoMessage(300.millis)

        database.open()
        expectMsg(120.seconds, TestEntity.State(Nil, replayed = 0, lastSequenceNr = 0))
      }
    }
  }

  "An application that loses the database" must {

    "go on when it is back, and have all events" in {
      withProxy() { (database, application) =>
        database.open()
        val pid         = newPid()
        val healthCheck = new ScyllaHealthCheck(application)
        val entity      = supervised(pid, in = application)
        eventuallyStateOf(entity)
        persist(entity, "a", "b")
        healthCheck().futureValue shouldBe true

        database.close()
        entity ! TestEntity.Persist(List("lost"))
        expectNoMessage(300.millis)
        healthCheck().futureValue shouldBe false

        database.open()
        eventuallyStateOf(entity) shouldBe TestEntity.State(List("a", "b"), replayed = 2, lastSequenceNr = 2)
        persist(entity, "c")
        storedSequenceNrs(pid) shouldBe List(1, 2, 3)
        eventually(healthCheck().futureValue shouldBe true)
      }
    }

    "go on with live queries by tag, without losing or repeating an event" in {
      withProxy() { (database, application) =>
        database.open()
        val (pid, tag) = (newPid(), newTag())
        // This entity doesn't use the proxy.
        val entity = start(pid)
        persist(entity, tagged(1, 2, tag): _*)

        val probe = queriesOf(application).eventsByTag(tag, NoOffset).map(_.event).runWith(TestSink[Any]())
        probe.request(100)
        probe.expectNext("e-1", "e-2")

        expectWarning(application, s"Query of tag [$tag] failed")(database.close())
        persist(entity, tagged(3, 4, tag): _*)
        database.open()

        probe.expectNext("e-3", "e-4")
        persist(entity, tagged(5, 5, tag): _*)
        probe.expectNext("e-5")
        probe.expectNoMessage(300.millis)
        probe.cancel()
        stop(entity)
      }
    }
  }
}
