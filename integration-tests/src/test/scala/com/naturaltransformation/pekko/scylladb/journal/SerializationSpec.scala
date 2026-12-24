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

import java.io.NotSerializableException
import java.nio.charset.StandardCharsets.UTF_8

import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.TestEntity
import com.naturaltransformation.pekko.scylladb.TestEntity.State
import com.naturaltransformation.pekko.scylladb.journal.ObservedEntity._
import com.naturaltransformation.pekko.scylladb.journal.SpecialEvents._

import org.apache.pekko.actor.ActorRef
import org.apache.pekko.persistence.SerializedEvent
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.testkit.TestProbe

class SerializationSpec extends JournalSuite(s"""
      ${SpecialEvents.config}
      pekko.persistence.scylladb.query.deserialization-parallelism = 4
    """) {

  private def startObserved(pid: String, observer: TestProbe): ActorRef =
    system.actorOf(ObservedEntity.props(pid, observer.ref))

  "An event that is already serialized" must {

    "be stored as it is, and be deserialized when it is read" in {
      val pid    = newPid()
      val tag    = newTag()
      val old    = new SerializedEvent("a".getBytes(UTF_8), VersionedSerializer.Id, VersionedSerializer.OldManifest)
      val text   = new SerializedEvent("b".getBytes(UTF_8), CassandraPlugin.StringSerializerId, "")
      val entity = start(pid)
      persist(entity, old, Tagged(text, Set(tag)), Versioned("c"))
      stop(entity)

      rowsOf(pid).map(row => (row.getInt("ser_id"), row.getString("ser_manifest"))) shouldBe List(
        (VersionedSerializer.Id, "v1"),
        (CassandraPlugin.StringSerializerId, ""),
        (VersionedSerializer.Id, "v2")
      )
      val expected = List(Versioned("old a"), "b", Versioned("c"))
      recover(pid).events shouldBe expected
      currentEvents(pid) shouldBe expected
      eventually(currentEventsOfTag(tag) shouldBe List("b"))
    }
  }

  "Events with an asynchronous serializer" must {

    "be stored in the right order, in whatever order they are serialized" in {
      val pid    = newPid()
      val count  = 40
      val async  = (1 to count).map(Async(_))
      val entity = start(pid)
      entity ! TestEntity.PersistAsync(async)
      // The serializer gets all of them, although it has not finished a single one. So no thread waits for it.
      val waiting = Vector.fill(count)(ManualSerializer.waiting.poll(30, SECONDS))
      all(waiting) should not be null
      waiting.reverse.foreach(_.success(()))
      expectMsg(TestEntity.Persisted)
      stop(entity)

      rowsOf(pid).map(_.getString("ser_manifest")).distinct shouldBe List("async")
      recover(pid) shouldBe State(async.toList, replayed = count, lastSequenceNr = count.toLong)
      currentEvents(pid) shouldBe async
    }
  }

  "An event that can't be serialized" must {

    "fail the write, and not leave a gap in the sequence numbers" in {
      val unwritable =
        List(new WithoutSerializer, Unwritable(asynchronously = false), Unwritable(asynchronously = true))
      val commands = List(TestEntity.PersistAsync(_), TestEntity.PersistAll(_))
      for { bad <- unwritable; command <- commands } withClue(s"$bad: ") {
        val pid      = newPid()
        val observer = TestProbe()
        val entity   = startObserved(pid, observer)
        persist(entity, event(1), event(2))
        watch(entity)
        entity ! command(List(event(3), bad, event(5)))
        // It is not rejected. Then the actor would go on, and the sequence numbers of this write would be missing.
        observer.expectMsgType[PersistFailed](30.seconds).sequenceNr shouldBe 3
        expectTerminated(entity, 30.seconds)

        rowsOf(pid).map(_.getLong("sequence_nr")) shouldBe List(1, 2)
        val next = start(pid)
        persist(next, event(3))
        stop(next)
        recover(pid) shouldBe allReplayed(3)
      }
    }
  }

  "An event that can't be deserialized" must {

    "fail the recovery, but not that of others" in {
      val unknown    = new SerializedEvent("a".getBytes(UTF_8), 987654, "")
      val unreadable = List(
        unknown    -> classOf[NotSerializableException],
        Unreadable -> classOf[IllegalStateException]
      )
      val other = start(newPid())
      unreadable.foreach { case (bad, expected) =>
        val pid    = newPid()
        val entity = start(pid)
        persist(entity, event(1), bad, event(3))
        stop(entity)

        val observer = TestProbe()
        val next     = watch(startObserved(pid, observer))
        observer.expectMsgType[RecoveryFailed](30.seconds).cause.getClass shouldBe expected
        expectTerminated(next, 30.seconds)
        persist(other, event(1))
      }
      stateOf(other).lastSequenceNr shouldBe 2
    }
  }
}
