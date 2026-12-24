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
import org.apache.pekko.actor.{ActorIdentity, ActorRef, Identify}
import org.apache.pekko.testkit.{TestActors, TestProbe}

/**
 * The tag_scanning table says from where a recovery has to look for events that are missing in tag_views. So a number
 * must not be saved before it is certain that all events up to there have been written.
 */
class TagWritersScanningSpec extends TagWriterFixture {

  // Events are written right away. The timers only run when a test lets time pass.
  private val tick     = 2.seconds
  private val settings = defaultSettings.copy(flushInterval = Duration.Zero, scanningFlushInterval = tick)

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

    /** Writes an event with a tag. That takes longer, and can fail. */
    def writeTagged(pid: PersistenceId, sequenceNr: Long): Unit =
      tagWriters ! WriteEvents(List(event(pid, sequenceNr, tags = Set("red"))))

    /** Waits until the event and its progress have been written. */
    def expectWritten(): Unit = {
      tables.expectMsgType[EventsWrite]
      tables.expectMsgType[ProgressWrite]
      sender.expectMsg(Done)
    }

    /** Waits until the only tag writer has handled all messages. */
    def awaitWriter(): Unit = {
      system.actorSelection(tagWriters.path / "*").tell(Identify("writer"), sender.ref)
      sender.expectMsgType[ActorIdentity].correlationId shouldBe "writer"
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

    "not be saved before the events have been written" in new ScanningSetup("p1") {
      private val slowWrite = storage.eventWrites.hold()
      writeTagged("p1", 1)
      tables.expectMsgType[EventsWrite]
      (1 to 3).foreach(_ => nextTick())
      expectNoScanning()

      slowWrite.success(Done)
      tables.expectMsgType[ProgressWrite]
      sender.expectMsg(Done)
      nextTick()
      nextTick()
      expectScanning("p1" -> 1)
    }

    // The persistent actor didn't get to know that its events are in the table. The next recovery has to look there.
    "not be saved for events that are dropped because their persistent actor stops" in new ScanningSetup("p1") {
      private val slowWrite       = storage.eventWrites.hold()
      private val persistentActor = system.actorOf(TestActors.blackholeProps)
      tagWriters ! PersistentActorStarting("p2", persistentActor)
      sender.expectMsg(PersistentActorStartingAck)
      writeTagged("p1", 1)
      tables.expectMsgType[EventsWrite]
      writeTagged("p2", 1)
      awaitHandled(tagWriters)
      system.stop(persistentActor)
      sender.expectMsg(ActorNotRunning)

      slowWrite.success(Done)
      tables.expectMsgType[ProgressWrite]
      sender.expectMsg(Done)
      nextTick()
      nextTick()
      expectScanning("p1" -> 1)
      expectNoScanning()
    }

    "not be saved for events before a failed tag write" in new ScanningSetup("p1", "p2", "p3") {
      write("p2", 1)
      nextTick()
      write("p3", 1)
      storage.eventWrites.fail(DatabaseFailure)
      writeTagged("p1", 1)
      expectLog("Writing tags has failed")
      tables.expectMsgType[EventsWrite]
      awaitWriter()
      timePasses(1.second, tagWriters)
      expectWritten() // the second attempt
      nextTick()
      nextTick()
      expectScanning("p1" -> 1)
      expectNoScanning()
    }

    // The next recovery would continue with a number that has been used already.
    "not move on after a failure to save the progress, until the next recovery" in new ScanningSetup("p1", "p2") {
      storage.progressWrites.fail(DatabaseFailure)
      writeTagged("p1", 1)
      expectWritten()
      expectLog("Tag progress write has failed")
      // this also gives the message about the failure time to arrive
      nextTick()

      write("p1", 2)
      write("p2", 1)
      nextTick()
      nextTick()
      expectScanning("p2" -> 1)
      expectNoScanning()

      tagWriters ! SetTagProgress("p1", Map.empty)
      sender.expectMsg(TagProcessAck)
      write("p1", 3)
      nextTick()
      nextTick()
      expectScanning("p1" -> 3)
    }

    "not include events that were written at the time of that failure" in new ScanningSetup("p1", "p2") {
      write("p1", 1)
      write("p2", 1)
      nextTick()
      write("p1", 2)
      // The progress of an earlier event could not be saved, but that takes longer than writing these events.
      tagWriters ! ProgressNotSaved("p1")
      nextTick()
      nextTick()
      expectScanning("p2" -> 1)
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
