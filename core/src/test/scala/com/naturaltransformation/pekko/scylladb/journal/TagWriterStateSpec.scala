/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file was part of the Apache Pekko project, which was derived from Akka.
 * It has been changed for ScyllaDB by the pekko-scylladb project, which is
 * not affiliated with the Apache Software Foundation.
 */

/*
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pekko.scylladb.journal

import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.journal.FakeTagStorage._
import com.naturaltransformation.pekko.scylladb.journal.TagWriter._
import com.naturaltransformation.pekko.scylladb.journal.TagWriters.ActorNotRunning

import org.apache.pekko.Done
import org.apache.pekko.testkit.TestProbe

/** What a tag writer remembers about persistence ids, and when it stops. */
class TagWriterStateSpec extends TagWriterFixture {

  "Tag pid sequence numbers" must {

    "resume from existing sequence nr" in new Setup(defaultSettings.copy(maxBatchSize = 1)) {
      writer ! ResetPersistenceId(tag, TagProgress("p1", 100, 10))
      sender.expectMsg(ResetPersistenceIdComplete)

      val e1 = event("p1", 101)
      writer ! TagWrite(Vector(e1))
      expectWrite(e1 -> 11)
      expectProgress(e1, 11)

      val e2 = event("p1", 102)
      writer ! TagWrite(Vector(e2))
      expectWrite(e2 -> 12)
      expectProgress(e2, 12)
    }

    "start again from the progress of a reset" in new Setup(defaultSettings.copy(maxBatchSize = 1)) {
      writer ! ResetPersistenceId(tag, TagProgress("p1", 10, 10))
      sender.expectMsg(ResetPersistenceIdComplete)

      val e11 = event("p1", 11)
      writer ! TagWrite(Vector(e11))
      expectWrite(e11 -> 11)
      expectProgress(e11, 11)
      sender.expectMsg(Done)

      writer ! ResetPersistenceId(tag, TagProgress("p1", 5, 5))
      sender.expectMsg(ResetPersistenceIdComplete)

      // simulating a restart and recovery starting earlier
      val e6 = event("p1", 6)
      writer ! TagWrite(Vector(e6))
      expectWrite(e6 -> 6)
      expectProgress(e6, 6)
    }

    "start again from the progress of a reset during a write" in new Setup(defaultSettings.copy(maxBatchSize = 1)) {
      val firstWrite = storage.eventWrites.hold()
      writer ! ResetPersistenceId(tag, TagProgress("p1", 10, 10))
      sender.expectMsg(ResetPersistenceIdComplete)
      val e11 = event("p1", 11)
      writer ! TagWrite(Vector(e11))
      expectWrite(e11 -> 11)

      writer ! ResetPersistenceId(tag, TagProgress("p1", 5, 5))
      sender.receiveN(2) shouldBe List(ActorNotRunning, ResetPersistenceIdComplete)
      firstWrite.success(Done)

      val e6 = event("p1", 6)
      writer ! TagWrite(Vector(e6))
      expectWrite(e6 -> 6)
      expectProgress(e6, 6)
    }

    "be independent for each persistence id" in new Setup(defaultSettings.copy(maxBatchSize = 4)) {
      writer ! ResetPersistenceId(tag, TagProgress("p1", 100, 10))
      sender.expectMsg(ResetPersistenceIdComplete)
      val p1e1 = event("p1", 101)
      val p1e2 = event("p1", 105) // events without the tag are not here, so there can be gaps
      val p2e1 = event("p2", 7)
      val p2e2 = event("p2", 8)
      writer ! TagWrite(Vector(p1e1))
      writer ! TagWrite(Vector(p2e1, p2e2))
      writer ! TagWrite(Vector(p1e2))
      expectWrite(p1e1 -> 11, p2e1 -> 1, p2e2 -> 2, p1e2 -> 12)
    }
  }

  "Outstanding events" must {

    "be dropped when their persistence id is reset" in new Setup(defaultSettings.copy(maxBatchSize = 100)) {
      val events = (1L to 3L).map(event("p1", _))
      val other  = event("p2", 1)
      writer ! TagWrite(events)
      writer ! TagWrite(Vector(other))
      writer ! ResetPersistenceId(tag, TagProgress("p1", 1, 1))
      sender.receiveN(2) shouldBe List(ActorNotRunning, ResetPersistenceIdComplete)

      // can send 2 and 3 again due to the reset
      writer ! TagWrite(events.drop(1))
      writer ! Flush
      expectWrite(events(1) -> 2, events(2) -> 3, other -> 1)
      sender.receiveN(3) shouldBe List(Done, Done, FlushComplete)
    }

    "be dropped when their persistence id is reset during a write" in new Setup(
      defaultSettings.copy(maxBatchSize = 1)
    ) {
      val firstWrite = storage.eventWrites.hold()
      val other      = event("p2", 1)
      writer ! TagWrite(Vector(other))
      expectWrite(other -> 1)

      val events = (1L to 3L).map(event("p1", _))
      writer ! TagWrite(events)
      writer ! ResetPersistenceId(tag, TagProgress("p1", 2, 2))
      sender.receiveN(2) shouldBe List(ActorNotRunning, ResetPersistenceIdComplete)
      writer ! TagWrite(events.drop(2))

      firstWrite.success(Done)
      expectProgress(other, 1)
      expectWrite(events(2) -> 3)
      expectProgress(events(2), 3)
      expectNoWrite()
    }
  }

  // The journal waits for an answer, and the next recovery of the persistence id waits for the journal.
  "The writes of a persistent actor that stops" must {

    "be answered when idle" in new Setup {
      writer ! TagWrite(Vector(event("p1", 1)))
      writer ! TagWrite(Vector(event("p1", 2)))
      writer ! DropState("p1")
      sender.receiveN(2) shouldBe List(ActorNotRunning, ActorNotRunning)
      writer ! Flush
      sender.expectMsg(FlushComplete)
      expectNoWrite()
    }

    "be answered once during a write" in new Setup(defaultSettings.copy(maxBatchSize = 1)) {
      val firstWrite = storage.eventWrites.hold()
      val e1         = event("p1", 1)
      writer ! TagWrite(Vector(e1))
      expectWrite(e1 -> 1)
      writer ! TagWrite(Vector(event("p1", 2)))
      writer ! DropState("p1")
      sender.receiveN(2) shouldBe List(ActorNotRunning, ActorNotRunning)
      firstWrite.success(Done)
      expectNoWrite()
      sender.expectNoMessage(50.millis)
    }
  }

  // The persistent actor may already run on another node. The writer of that node has newer progress.
  "The progress of a persistence id" must {

    "not be saved when it was dropped during the write" in new Setup(defaultSettings.copy(maxBatchSize = 2)) {
      val firstWrite = storage.eventWrites.hold()
      val dropped    = event("p1", 1)
      val other      = event("p2", 1)
      writer ! TagWrite(Vector(dropped))
      writer ! TagWrite(Vector(other))
      expectWrite(dropped -> 1, other -> 1)
      writer ! DropState("p1")
      awaitHandled(writer)
      firstWrite.success(Done)
      expectProgress(other, 1)
      expectNoWrite()
    }
  }

  "Forget about a persistence id" must {

    "work when idle" in new Setup(defaultSettings.copy(maxBatchSize = 1)) {
      val e1 = event("p1", 1)
      writer ! TagWrite(Vector(e1))
      expectWrite(e1 -> 1)
      expectProgress(e1, 1)

      writer ! DropState("p1")

      val e2 = event("p1", 2)
      writer ! TagWrite(Vector(e2))
      // tag pid sequence nr 1 again as previous was forgotten.
      // this isn't a real scenario tag pid sequence numbers are never re-used however
      // allows testing that the drop state actually did something
      expectWrite(e2 -> 1)
      expectProgress(e2, 1)
    }

    "work when write in progress" in new Setup(defaultSettings.copy(maxBatchSize = 1)) {
      val firstWrite = storage.eventWrites.hold()
      val e1         = event("p1", 1)
      writer ! TagWrite(Vector(e1))
      expectWrite(e1 -> 1)
      writer ! DropState("p1")
      awaitHandled(writer)
      firstWrite.success(Done)

      val e2 = event("p1", 2)
      writer ! TagWrite(Vector(e2))
      // tag pid sequence nr 1 rather than 2
      expectWrite(e2 -> 1)
      expectProgress(e2, 1)
    }
  }

  "Passivation" must {
    val idleTimeout = defaultSettings.stopTagWriterWhenIdle

    "stop the writer when idle" in new Setup {
      timePasses(idleTimeout)
      parent.expectMsg(PassivateTagWriter(tag))
      parent.watch(writer)
      writer.tell(StopTagWriter, parent.ref)
      parent.expectTerminated(writer)
    }

    "not happen if write in progress" in new Setup(defaultSettings.copy(maxBatchSize = 1)) {
      val firstWrite = storage.eventWrites.hold()
      val e1         = event("p1", 1)
      writer ! TagWrite(Vector(e1))
      expectWrite(e1 -> 1)
      timePasses(idleTimeout * 2)
      parent.expectNoMessage(100.millis)

      firstWrite.success(Done)
      expectProgress(e1, 1)
    }

    // The next events of a running persistent actor would be numbered from 1 again if its writer had stopped.
    "wait until all persistent actors have stopped" in new Setup(defaultSettings.copy(maxBatchSize = 1)) {
      val e1 = event("p1", 1)
      writer ! TagWrite(Vector(e1))
      expectWrite(e1 -> 1)
      expectProgress(e1, 1)
      writer ! ResetPersistenceId(tag, TagProgress("p2", 2, 2))
      timePasses(idleTimeout * 2)
      writer ! DropState("p1")
      timePasses(idleTimeout * 2)
      parent.expectNoMessage(100.millis)

      writer ! DropState("p2")
      timePasses(idleTimeout)
      parent.expectMsg(PassivateTagWriter(tag))
    }

    "be cancelled when an event arrives before the writer is told to stop" in
      new Setup(defaultSettings.copy(maxBatchSize = 100)) {
        timePasses(idleTimeout)
        parent.expectMsg(PassivateTagWriter(tag))
        val e1 = event("p1", 1)
        writer ! TagWrite(Vector(e1))
        writer.tell(StopTagWriter, parent.ref)
        parent.expectMsg(CancelPassivateTagWriter(tag))
        writer ! Flush
        expectWrite(e1 -> 1)
        expectProgress(e1, 1)
      }

    "be cancelled when a write is in progress when the writer is told to stop" in
      new Setup(defaultSettings.copy(maxBatchSize = 1)) {
        val firstWrite = storage.eventWrites.hold()
        timePasses(idleTimeout)
        parent.expectMsg(PassivateTagWriter(tag))
        val e1 = event("p1", 1)
        writer ! TagWrite(Vector(e1))
        writer.tell(StopTagWriter, parent.ref)
        parent.expectMsg(CancelPassivateTagWriter(tag))
        expectWrite(e1 -> 1)
        firstWrite.success(Done)
        expectProgress(e1, 1)
        sender.expectMsg(Done)
      }

    "not happen when it is switched off" in new Setup(defaultSettings.copy(stopTagWriterWhenIdle = Duration.Zero)) {
      timePasses(1.day)
      parent.expectNoMessage(100.millis)
    }
  }
}
