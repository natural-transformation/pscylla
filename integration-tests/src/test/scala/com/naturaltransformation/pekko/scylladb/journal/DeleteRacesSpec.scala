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

import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.duration._

import com.datastax.oss.driver.api.core.cql.BoundStatement

import com.naturaltransformation.pekko.scylladb.ControlledRequests._
import com.naturaltransformation.pekko.scylladb.TestEntity.State
import com.naturaltransformation.pekko.scylladb.{ControlledRequests, TestEntity}

import org.apache.pekko.actor.{ActorRef, ActorSystem, PoisonPill}
import org.apache.pekko.persistence.DeleteMessagesSuccess

/** Events that are deleted while others are written or recovered. The tests decide about the order of the requests. */
abstract class DeleteRaces(overrides: String)
    extends Deletion(JournalSuite.withoutTags + ControlledRequests.config + s"""
      pekko.persistence.scylladb.query.events-by-persistence-id-gap-timeout = 1s
      $overrides
    """)
    with ControlledRequests {

  /** Another node of the application. The tables are there already. */
  lazy val otherNode: ActorSystem = newSystem("""
      pekko.persistence.scylladb.journal { keyspace-autocreate = off, tables-autocreate = off }
      pekko.persistence.scylladb.snapshot { keyspace-autocreate = off, tables-autocreate = off }
    """)

  override protected def afterAll(): Unit = {
    shutdown(otherNode, 30.seconds)
    super.afterAll()
  }

  /** The mark in the metadata table says up to where events are deleted. It is written before they are deleted. */
  def isMark(cql: String): Boolean            = cql.startsWith("INSERT INTO") && cql.contains("deleted_to")
  def isDeletedToSelect(cql: String): Boolean = cql.startsWith("SELECT deleted_to")
  def isRowDelete(cql: String): Boolean       = cql.startsWith("DELETE FROM") && cql.contains(".messages")
  def isReplay(cql: String): Boolean          = cql.startsWith("SELECT") && cql.contains("event_manifest")
  def isWrite(cql: String): Boolean           = cql.startsWith("INSERT INTO") && cql.contains(".messages")

  def deleteAndStop(entity: ActorRef, toSequenceNr: Long): Unit = {
    watch(entity)
    entity ! TestEntity.DeleteTo(toSequenceNr)
    entity ! PoisonPill
    expectTerminated(entity, 30.seconds)
  }
}

class DeleteRacesSpec extends DeleteRaces("pekko.persistence.scylladb.journal.replay-batch-size = 5") {

  "A persistent actor that starts on another node while its events are deleted" must {
    "not use sequence numbers again" in {
      val pid   = newPid()
      val first = start(pid, in = otherNode)
      persist(first, events(1 to 3): _*)
      val (marking, looked, deleted) = (signal(), signal(), signal())
      val once                       = new AtomicBoolean
      withRule {
        // The delete is about to write its mark. Then the next incarnation looks for it. It gets the answer late, and in
        // the meantime the delete goes on.
        case (cql, _) if isMark(cql) =>
          marking.complete(())
          sendAfter(looked)
        case (cql, _) if isDeletedToSelect(cql) && marking.isDone && once.compareAndSet(false, true) =>
          tell(looked).andThen(answerAfter(deleted))
        case (cql, statement: BoundStatement) if isRowDelete(cql) && statement.getLong(1) == 0 => tell(deleted)
      } {
        deleteAndStop(first, 3)
        awaitCond(marking.isDone, 30.seconds)
        val next = start(pid)
        stateOf(next).lastSequenceNr shouldBe 3
        persist(next, event(4))
        stop(next)
      }
      recover(pid) shouldBe State(List(event(4)), replayed = 1, lastSequenceNr = 4)
    }
  }

  "The mark of deleted events" must {
    // When a node of ScyllaDB doesn't answer, the driver sends the request to a second one after 500 ms. By then the
    // persistent actor may have moved to another node of the application, and may have deleted more events.
    "not go back when it is sent a second time" in {
      val pid   = newPid()
      val first = start(pid, in = otherNode)
      persist(first, events(1 to 3): _*)
      val (marking, goOn, marked) = (signal(), signal(), signal())
      val once                    = new AtomicBoolean
      withRule {
        case (cql, _) if isMark(cql) && once.compareAndSet(false, true) =>
          marking.complete(())
          sendAfter(goOn).andThen(tell(marked))
      } {
        deleteAndStop(first, 3)
        awaitCond(marking.isDone, 30.seconds)
        val second = start(pid)
        persist(second, events(4 to 6): _*)
        deleteTo(second, 6)
        persist(second, event(7))
        stop(second)
        goOn.complete(())
        awaitCond(marked.isDone, 30.seconds)
      }
      deletedTo(pid) shouldBe Some(6)
      nextIncarnation(pid) shouldBe State(List(event(7)), replayed = 1, lastSequenceNr = 7)
    }
  }

  "A recovery in several batches" must {
    "not have a part of the events that the previous incarnation deletes" in {
      val pid     = newPid()
      val first   = withEvents(pid, 15)
      val deleted = signal()
      val once    = new AtomicBoolean
      val state   = withRule {
        // The delete is slow. If the recovery doesn't wait for it, it gets the first events of before the delete.
        case (cql, _) if isMark(cql)                                      => sendLater(500.millis)
        case (cql, _) if isRowDelete(cql)                                 => tell(deleted)
        case (cql, _) if isReplay(cql) && once.compareAndSet(false, true) => answerAfter(deleted)
      } {
        deleteAndStop(first, 12)
        recover(pid)
      }
      List(events(1 to 15), events(13 to 15)) should contain(state.events)
    }
  }

  "Deleting all events" must {

    "not include events that are persisted after the request" in {
      val pid     = newPid()
      val entity  = withEvents(pid, 3)
      val written = signal()
      withRule {
        // The delete gets its first answer after the new event has been written.
        case (cql, _) if isDeletedToSelect(cql) => answerAfter(written)
        case (cql, _) if isWrite(cql)           => tell(written)
      } {
        entity ! TestEntity.DeleteTo(Long.MaxValue)
        entity ! TestEntity.Persist(List("after"))
        receiveN(2, 30.seconds) should contain theSameElementsAs
          List(TestEntity.Persisted, DeleteMessagesSuccess(Long.MaxValue))
      }
      stop(entity)
      recover(pid) shouldBe State(List("after"), replayed = 1, lastSequenceNr = 4)
    }

    // This one waits for the running delete, and is merged with the last one.
    "not include events that are persisted after the request, but those of a later delete" in {
      val pid     = newPid()
      val entity  = withEvents(pid, 3)
      val written = signal()
      withRule { case (cql, _) if isMark(cql) => sendAfter(written) } {
        entity ! TestEntity.DeleteTo(1)
        entity ! TestEntity.DeleteTo(Long.MaxValue)
        entity ! TestEntity.Persist(events(4 to 6))
        expectMsg(30.seconds, TestEntity.Persisted)
        entity ! TestEntity.DeleteTo(4)
        stateOf(entity) // the actor has sent it
        written.complete(())
        receiveN(3, 30.seconds) should contain theSameElementsAs
          List(DeleteMessagesSuccess(1), DeleteMessagesSuccess(Long.MaxValue), DeleteMessagesSuccess(4))
      }
      stop(entity)
      recover(pid) shouldBe State(events(5 to 6), replayed = 2, lastSequenceNr = 6)
    }

    "include events that are still being written" in {
      val pid             = newPid()
      val entity          = start(pid)
      val (writing, goOn) = (signal(), signal())
      withRule {
        case (cql, _) if isWrite(cql) =>
          writing.complete(())
          sendAfter(goOn)
      } {
        entity ! TestEntity.PersistAsync(events(1 to 3))
        awaitCond(writing.isDone, 30.seconds)
        entity ! TestEntity.DeleteTo(Long.MaxValue)
        // A delete that doesn't wait for the write is done by now.
        val early = receiveWhile(max = 500.millis) { case done: DeleteMessagesSuccess => done }
        goOn.complete(())
        receiveN(2 - early.size, 30.seconds)
      }
      stop(entity)
      recover(pid) shouldBe State(Nil, replayed = 0, lastSequenceNr = 3)
    }
  }
}

class DeleteDuringRecoverySpec extends DeleteRaces("pekko.persistence.scylladb.journal.target-partition-size = 3") {

  "A recovery" must {
    // The state would never have existed. A query can skip deleted events, but a recovery can't.
    "not skip events that are deleted after it has read the ones before them" in {
      val pid   = newPid()
      val first = start(pid, in = otherNode)
      persist(first, events(1 to 10): _*)
      val (read, deleted) = (signal(), signal())
      val once            = new AtomicBoolean
      withRule {
        // The recovery reads the events 1 to 3 in the first partition. It gets them when 1 to 4 have been deleted.
        case (cql, _) if isReplay(cql) && once.compareAndSet(false, true)                      => tell(read).andThen(answerAfter(deleted))
        case (cql, _) if isMark(cql)                                                           => sendAfter(read)
        case (cql, statement: BoundStatement) if isRowDelete(cql) && statement.getLong(1) == 1 => tell(deleted)
      } {
        deleteAndStop(first, 4)
        nextIncarnation(pid) match {
          case _: ObservedEntity.RecoveryFailed => // It can start again.
          case State(found, _, _)               => List(events(1 to 10), events(5 to 10)) should contain(found)
          case other                            => fail(s"unexpected $other")
        }
      }
      nextIncarnation(pid) shouldBe State(events(5 to 10), replayed = 6, lastSequenceNr = 10)
    }
  }
}
