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
import com.naturaltransformation.pekko.scylladb.TestEntity.State

import org.apache.pekko.actor.{ActorRef, PoisonPill}
import org.apache.pekko.persistence.DeleteMessagesSuccess
import org.apache.pekko.persistence.journal.Tagged

/**
 * A persistent actor can start again while the journal still writes the events of its previous incarnation. Then it
 * has to see all of them. Otherwise it uses their sequence numbers again.
 */
class RestartSpec
    extends JournalSuite("""
      # Every event is a write of its own, and they are written one after the other. So this takes some time.
      pekko.persistence.scylladb.journal.max-message-batch-size = 1
      pekko.persistence.scylladb.journal.target-partition-size = 50
    """) {

  // Enough to be sure that the new incarnation starts before the last one has been written.
  private val many = 300

  private def startObserved(pid: String): ActorRef = {
    val entity = system.actorOf(ObservedEntity.props(pid, testActor))
    stateOf(entity)
    entity
  }

  /** Sends events to the journal, and stops without waiting for the answer. */
  private def persistAndStop(entity: ActorRef, newEvents: Seq[Any]): Unit = {
    watch(entity)
    entity ! TestEntity.PersistAsync(newEvents)
    entity ! PoisonPill
    expectTerminated(entity, 30.seconds)
  }

  private def goesOn(entity: ActorRef, pid: String, after: Int): Unit = {
    persist(entity, event(after + 1L))
    stop(entity)
    recover(pid).events shouldBe events(1 to after + 1)
    currentEvents(pid) shouldBe events(1 to after + 1)
  }

  "A persistent actor that starts while events of its previous incarnation are written" must {

    "see all of them after it was stopped" in {
      val pid = newPid()
      persistAndStop(start(pid), events(1 to many))

      val next = start(pid)
      stateOf(next) shouldBe allReplayed(many)
      goesOn(next, pid, after = many)
    }

    "see all of them after it has crashed" in {
      val pid    = newPid()
      val entity = startObserved(pid)
      entity ! TestEntity.PersistAsync(events(1 to many))
      entity ! ObservedEntity.Crash

      stateOf(entity) shouldBe allReplayed(many)
      goesOn(entity, pid, after = many)
    }

    "see all of them when it starts from a snapshot" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, events(1 to 10): _*)
      takeSnapshot(entity)
      persistAndStop(entity, events(11 to many))

      val next = start(pid)
      stateOf(next) shouldBe State(events(1 to many), replayed = many - 10, lastSequenceNr = many.toLong)
      goesOn(next, pid, after = many)
    }

    "go on without a gap when events were lost, because the journal had not got them yet" in {
      val pid    = newPid()
      val entity = startObserved(pid)
      entity ! TestEntity.PersistAsync(events(1 to many))
      // The first ones are still being written. So the actor keeps these, and loses them when it crashes.
      entity ! TestEntity.PersistAsync(events(many + 1 to many + 5))
      entity ! ObservedEntity.Crash

      stateOf(entity) shouldBe allReplayed(many)
      goesOn(entity, pid, after = many)
    }

    "write the tags that the previous incarnation did not write" in {
      val pid = newPid()
      val tag = newTag()
      persistAndStop(start(pid), events(1 to many).map(Tagged(_, Set(tag))))

      val next = start(pid)
      persist(next, Tagged(event(many + 1L), Set(tag)))
      stop(next)
      // Every event once, and in order.
      eventually(currentEventsOfTag(tag) shouldBe events(1 to many + 1))
    }
  }

  "A persistent actor that starts while events of its previous incarnation are deleted" must {

    "start from its snapshot" in {
      val pid    = newPid()
      val entity = start(pid)
      persistAsync(entity, events(1 to 200))
      takeSnapshot(entity)
      persist(entity, event(201))
      watch(entity)
      entity ! TestEntity.DeleteTo(200)
      entity ! PoisonPill
      expectTerminated(entity, 30.seconds)

      recover(pid) shouldBe State(events(1 to 201), replayed = 1, lastSequenceNr = 201)
      eventually(rowsOf(pid).map(_.getLong("sequence_nr")) shouldBe List(201L))
    }
  }

  "A persistent actor that writes and deletes at the same time" must {

    "keep the events that it has not deleted" in {
      val pid    = newPid()
      val entity = start(pid)
      persistAsync(entity, events(1 to 100))
      entity ! TestEntity.PersistAsync(events(101 to 200))
      entity ! TestEntity.DeleteTo(75)
      expectMsgAllOf(30.seconds, TestEntity.Persisted, DeleteMessagesSuccess(75))
      stop(entity)

      recover(pid) shouldBe State(events(76 to 200), replayed = 125, lastSequenceNr = 200)
    }
  }
}
