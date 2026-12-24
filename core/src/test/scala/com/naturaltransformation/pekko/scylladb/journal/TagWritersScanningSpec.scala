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

import com.naturaltransformation.pekko.scylladb.PersistenceId
import com.naturaltransformation.pekko.scylladb.journal.FakeTagStorage._
import com.naturaltransformation.pekko.scylladb.journal.TagWriters._

import org.apache.pekko.Done
import org.apache.pekko.actor.ActorRef
import org.apache.pekko.testkit.{TestActors, TestProbe}

/**
 * The tag_scanning table says from where a recovery has to look for events that are missing in tag_views. So a number
 * must not be saved before it is certain that all events up to there have been written.
 */
class TagWritersScanningSpec extends TagWriterFixture {

  // Events are written right away. The timers only run when a test lets time pass.
  private val settings = defaultSettings.copy(flushInterval = Duration.Zero)
  private val tick     = settings.scanningFlushInterval

  private class ScanningSetup(pids: PersistenceId*) {
    val sender: TestProbe            = TestProbe()
    implicit val senderRef: ActorRef = sender.ref
    val tables: TestProbe            = TestProbe()
    val storage                      = new FakeTagStorage(tables.ref)
    val tagWriters: ActorRef         = system.actorOf(TagWriters.props(settings, storage))

    pids.foreach { pid =>
      tagWriters ! PersistentActorStarting(pid, system.actorOf(TestActors.blackholeProps))
      sender.expectMsg(PersistentActorStartingAck)
    }

    /** Writes events without tags. They count too, because the recovery doesn't have to look at them again. */
    def write(pid: PersistenceId, sequenceNrs: Long*): Unit = {
      tagWriters ! WriteEvents(sequenceNrs.map(event(pid, _)))
      sender.expectMsg(Done)
    }

    /** The first write of an event with a tag fails, and the second one succeeds. */
    def writeWithFailure(pid: PersistenceId, sequenceNr: Long): Unit = {
      storage.eventWrites.fail(DatabaseFailure)
      tagWriters ! WriteEvents(List(event(pid, sequenceNr, tags = Set("red"))))
      expectLog("Writing tags has failed")
      tables.expectMsgType[EventsWrite]
      tables.expectMsgType[EventsWrite]
      tables.expectMsgType[ProgressWrite]
      sender.expectMsg(Done)
    }

    def nextTick(): Unit = timePasses(tick, tagWriters)

    def expectScanning(numbers: (PersistenceId, Long)*): Unit =
      tables.receiveN(numbers.size) should contain theSameElementsAs numbers.map(ScanningWrite(_, _))

    def expectNoScanning(): Unit = tables.expectNoMessage(100.millis)
  }

  "The scanning position" must {

    "be the highest sequence number of each persistence id, and be saved one tick later" in
      new ScanningSetup("p1", "p2") {
        write("p1", 1, 2, 3)
        write("p2", 7)
        write("p1", 4)
        nextTick()
        expectNoScanning()
        nextTick()
        expectScanning("p1" -> 4, "p2" -> 7)

        // It is not saved again when there are no new events.
        nextTick()
        nextTick()
        expectNoScanning()
      }

    "move on with the events of each tick" in new ScanningSetup("p1") {
      write("p1", 1)
      nextTick()
      write("p1", 2)
      nextTick()
      expectScanning("p1" -> 1)
      nextTick()
      expectScanning("p1" -> 2)
    }

    "not be saved when a tag write has failed before the next tick" in new ScanningSetup("p1", "p2") {
      write("p2", 1)
      writeWithFailure("p1", 1)
      nextTick()
      nextTick()
      expectNoScanning()

      // later events are fine
      write("p1", 2)
      nextTick()
      nextTick()
      expectScanning("p1" -> 2)
    }

    "not be saved when a tag write has failed after the next tick" in new ScanningSetup("p1", "p2") {
      write("p2", 1)
      nextTick()
      writeWithFailure("p1", 1)
      nextTick()
      nextTick()
      expectNoScanning()
    }

    "not be saved when the progress could not be saved" in new ScanningSetup("p1") {
      storage.progressWrites.fail(DatabaseFailure)
      tagWriters ! WriteEvents(List(event("p1", 1, tags = Set("red"))))
      tables.expectMsgType[EventsWrite]
      tables.expectMsgType[ProgressWrite]
      expectLog("Tag progress write has failed")
      sender.expectMsg(Done)
      nextTick()
      nextTick()
      expectNoScanning()
    }

    "be forgotten when it can't be saved" in new ScanningSetup("p1", "p2") {
      storage.scanningWrites.fail(DatabaseFailure)
      write("p1", 1)
      nextTick()
      write("p2", 1)
      nextTick()
      expectScanning("p1" -> 1)
      expectLog("Writing tag scanning failed")
      // p2 was waiting for this tick, and is forgotten too
      nextTick()
      expectNoScanning()

      write("p1", 2)
      nextTick()
      nextTick()
      expectScanning("p1" -> 2)
    }

    "not include events that are dropped because the persistent actor doesn't run" in new ScanningSetup("p1") {
      tagWriters ! WriteEvents(List(event("p2", 1)))
      sender.expectMsg(ActorNotRunning)
      expectLog("actor not active")
      write("p1", 1)
      nextTick()
      nextTick()
      expectScanning("p1" -> 1)
      expectNoScanning()
    }

    // The recovery decides again which events are missing.
    "not include earlier events when the persistence id recovers" in new ScanningSetup("p1", "p2") {
      write("p1", 5)
      write("p2", 5)
      tagWriters ! SetTagProgress("p1", Map.empty)
      sender.expectMsg(TagProcessAck)
      nextTick()
      nextTick()
      expectScanning("p2" -> 5)
      expectNoScanning()
    }

    "be saved for ten persistence ids at a time" in new ScanningSetup((1 to 25).map(n => s"p$n"): _*) {
      private val pids   = (1 to 25).map(n => s"p$n")
      private val writes = pids.map(_ => storage.scanningWrites.hold())
      pids.foreach(write(_, 1))
      nextTick()
      nextTick()
      private val first = tables.receiveN(10)
      expectNoScanning()
      writes.take(10).foreach(_.success(Done))
      private val second = tables.receiveN(10)
      expectNoScanning()

      // The next tick waits until all have been saved.
      write("p1", 2)
      nextTick()
      nextTick()
      expectNoScanning()

      writes.drop(10).foreach(_.success(Done))
      (first ++ second ++ tables.receiveN(5)) should contain theSameElementsAs pids.map(ScanningWrite(_, 1))
      expectNoScanning()
      nextTick()
      nextTick()
      expectScanning("p1" -> 2)
    }
  }
}
