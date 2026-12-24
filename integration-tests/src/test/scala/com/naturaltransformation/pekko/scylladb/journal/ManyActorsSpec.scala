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

import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.TestEntity

import org.apache.pekko.actor.ActorRef
import org.apache.pekko.persistence.SaveSnapshotSuccess
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.NoOffset
import org.apache.pekko.stream.scaladsl.Sink

/** Many persistent actors that do the same at the same time. This is not a benchmark. All results must be right. */
class ManyActorsSpec extends JournalSuite("""
      pekko.loglevel = INFO
      pekko.persistence.scylladb.journal {
        target-partition-size = 4
        # The first recoveries wait until the tables are there. A busy server can need long for that.
        circuit-breaker.call-timeout = 120s
        recovery-event-timeout = 120s
      }
      pekko.persistence.scylladb.snapshot.circuit-breaker.call-timeout = 120s
    """) {

  private val count = 400
  private val pids  = Vector.fill(count)(newPid())
  private val tag   = newTag()

  // The first persistent actors have to create the tables. So don't do that before the tests, as other suites do.
  override protected def beforeAll(): Unit = ()

  private def startAll(): Vector[ActorRef] = pids.map(pid => system.actorOf(TestEntity.props(pid)))

  /** Waits for an answer of every actor to every message. */
  private def answers(messagesPerActor: Int): Seq[AnyRef] = receiveN(messagesPerActor * count, 180.seconds)

  "Some hundred persistent actors" must {

    "start and persist events at the same time, although the tables don't exist yet" in {
      val entities = startAll()
      entities.foreach { entity =>
        entity ! TestEntity.PersistAll(events(1 to 3))
        entity ! TestEntity.Persist(List(Tagged(event(4), Set(tag))))
        entity ! TestEntity.PersistAsync(events(5 to 9))
      }
      answers(messagesPerActor = 3).distinct shouldBe List(TestEntity.Persisted)
      entities.foreach(stop)
    }

    "recover at the same time, and go on" in {
      val entities = startAll()
      entities.foreach(_ ! TestEntity.GetState)
      answers(messagesPerActor = 1).distinct shouldBe List(allReplayed(9))
      entities.foreach(_ ! TestEntity.PersistAll(List(event(10))))
      answers(messagesPerActor = 1).distinct shouldBe List(TestEntity.Persisted)
      entities.foreach(_ ! TestEntity.TakeSnapshot)
      all(answers(messagesPerActor = 1)) shouldBe a[SaveSnapshotSuccess]
      entities.foreach(stop)
    }

    "recover at the same time from snapshots" in {
      val entities = startAll()
      entities.foreach(_ ! TestEntity.GetState)
      answers(messagesPerActor = 1).distinct shouldBe
        List(TestEntity.State(events(1 to 10), replayed = 0, lastSequenceNr = 10))
      entities.foreach(stop)
    }

    "all be found by queries, each of them once" in {
      queries.currentPersistenceIds().runWith(Sink.seq).futureValue should contain theSameElementsAs pids
      eventually {
        val tagged = queries.currentEventsByTag(tag, NoOffset).runWith(Sink.seq).futureValue
        tagged.map(_.persistenceId) should contain theSameElementsAs pids
        tagged.map(_.event).distinct shouldBe List(event(4))
      }
    }
  }
}
