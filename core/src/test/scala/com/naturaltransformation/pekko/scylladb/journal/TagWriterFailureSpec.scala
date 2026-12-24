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
import org.apache.pekko.actor.Status
import org.apache.pekko.testkit.TestProbe

/** What a tag writer does when the database doesn't keep up, or when writes fail. */
class TagWriterFailureSpec extends TagWriterFixture {

  "Tag writer buffer limit" must {

    val settings = defaultSettings.copy(maxBatchSize = 100, maxBufferSize = 1, flushInterval = 1.hour)

    "reject a write and fail the sender when the buffer is full" in new Setup(settings) {
      // fills the buffer, nothing is written yet as the batch is not full
      writer ! TagWrite(Vector(event("p1", 1)))
      expectNoWrite()

      writer ! TagWrite(Vector(event("p2", 1)))
      expectRejected()
      expectNoWrite()
    }

    "reject a write and fail the sender when the buffer is full during a write" in
      new Setup(settings.copy(maxBatchSize = 1, maxBufferSize = 2)) {
        val firstWrite = storage.eventWrites.hold()
        val e1         = event("p1", 1)
        val e2         = event("p2", 1)

        // maxBatchSize is 1 so this write starts immediately and stays in the buffer while in flight
        writer ! TagWrite(Vector(e1))
        expectWrite(e1 -> 1)
        // buffer holds the in flight batch, one more still fits
        writer ! TagWrite(Vector(e2))
        expectNoWrite()

        writer ! TagWrite(Vector(event("p3", 1)))
        expectRejected()

        // the accepted write is unaffected by the rejection
        firstWrite.success(Done)
        sender.expectMsg(Done)
        expectProgress(e1, 1)
        expectWrite(e2 -> 1)
        expectProgress(e2, 1)
        sender.expectMsg(Done)
      }

    "not consume a tag pid sequence nr for a rejected write" in new Setup(settings) {
      val e1 = event("p1", 1)
      val e2 = event("p1", 2)
      writer ! TagWrite(Vector(e1))

      // rejected, so it must not take tag pid sequence nr 2
      writer ! TagWrite(Vector(e2))
      expectRejected()

      writer ! Flush
      expectWrite(e1 -> 1)
      expectProgress(e1, 1)
      sender.receiveN(2) shouldBe List(Done, FlushComplete)

      // buffer has drained, the retry gets the sequence nr the rejected write did not take.
      // a gap here would stall eventsByTag until tag_views was repaired
      writer ! TagWrite(Vector(e2))
      writer ! Flush
      expectWrite(e2 -> 2)
      expectProgress(e2, 2)
      sender.receiveN(2) shouldBe List(Done, FlushComplete)
    }

    "not reject anything when max-buffer-size is 0" in new Setup(settings.copy(maxBufferSize = 0)) {
      val events = (1L to 50L).map(event("p1", _))
      events.foreach(e => writer ! TagWrite(Vector(e)))
      writer ! Flush
      expectWrite(events.map(e => e -> e.sequenceNr): _*)
      sender.receiveN(51) shouldBe List.fill(50)(Done) :+ FlushComplete
    }
  }

  "Tag writer error scenarios" must {

    "write the same batch again after the flush interval" in new Setup(defaultSettings.copy(maxBatchSize = 2)) {
      storage.eventWrites.fail(DatabaseFailure)
      storage.eventWrites.fail(DatabaseFailure)
      val e1 = event("p1", 1)
      val e2 = event("p1", 2)
      writer ! TagWrite(Vector(e1, e2))
      (1 to 2).foreach { _ =>
        expectWrite(e1 -> 1, e2 -> 2)
        expectWriteFailure()
        expectNoWrite()
        timePasses(10.seconds)
      }
      // The third attempt succeeds. Nobody has been told anything before that.
      expectWrite(e1 -> 1, e2 -> 2)
      expectProgress(e2, 2)
      sender.expectMsg(Done)
    }

    // Without a pause this would be a busy loop that logs a warning each time, as long as the database is not available.
    "wait a moment before it writes again when the flush interval is 0" in
      new Setup(defaultSettings.copy(flushInterval = Duration.Zero)) {
        storage.eventWrites.fail(DatabaseFailure)
        storage.eventWrites.fail(DatabaseFailure)
        val e1 = event("p1", 1)
        writer ! TagWrite(Vector(e1))
        (1 to 2).foreach { _ =>
          expectWrite(e1 -> 1)
          expectWriteFailure()
          expectNoWrite()
          timePasses(1.second)
        }
        expectWrite(e1 -> 1)
        expectProgress(e1, 1)
        sender.expectMsg(Done)
      }

    "try again right away when new events arrive after a failure" in new Setup(defaultSettings.copy(maxBatchSize = 2)) {
      storage.eventWrites.fail(DatabaseFailure)
      val events = (1L to 4L).map(event("p1", _))
      writer ! TagWrite(events.take(2))
      expectWrite(events(0) -> 1, events(1) -> 2)
      expectWriteFailure()

      writer ! TagWrite(events.drop(2))
      expectWrite(events(0) -> 1, events(1) -> 2)
      expectProgress(events(1), 2)
      expectWrite(events(2) -> 3, events(3) -> 4)
      expectProgress(events(3), 4)
    }

    "handle tag progress write failing" in new Setup(defaultSettings.copy(maxBatchSize = 2)) {
      storage.progressWrites.fail(DatabaseFailure)
      val events = (1L to 4L).map(event("p1", _))
      writer ! TagWrite(events.take(2))
      expectWrite(events(0) -> 1, events(1) -> 2)
      expectProgress(events(1), 2)
      // the events have been written, so that is not a problem for the persistent actor
      sender.expectMsg(Done)
      expectLog("Tag progress write has failed")
      parent.expectMsg(TagWriters.TagWriteFailed(DatabaseFailure))

      writer ! TagWrite(events.drop(2))
      expectWrite(events(2) -> 3, events(3) -> 4)
      expectProgress(events(3), 4)
    }
  }

  // The recovery wants this before it saves its position. The next one must know the progress up to there.
  "A write that waits for the progress" must {

    "be answered when the progress has been saved, but others right after the write" in
      new Setup(defaultSettings.copy(maxBatchSize = 2)) {
        val slowProgress = List.fill(2)(storage.progressWrites.hold())
        val e1           = event("p1", 1)
        val e2           = event("p2", 1)
        val other        = TestProbe()
        writer ! TagWrite(Vector(e1), awaitProgress = true)
        writer.tell(TagWrite(Vector(e2)), other.ref)
        expectWrite(e1 -> 1, e2 -> 1)
        tables.receiveN(2).toSet shouldBe
          Set(e1, e2).map(e => ProgressWrite(tag, TagProgress(e.persistenceId, 1, 1), e.timeUuid))
        other.expectMsg(Done)
        sender.expectNoMessage(100.millis)
        slowProgress.foreach(_.success(Done))
        sender.expectMsg(Done)
      }

    "fail when the progress can't be saved" in new Setup(defaultSettings.copy(maxBatchSize = 1)) {
      storage.progressWrites.fail(DatabaseFailure)
      val e1 = event("p1", 1)
      writer ! TagWrite(Vector(e1), awaitProgress = true)
      expectWrite(e1 -> 1)
      expectProgress(e1, 1)
      sender.expectMsg(Status.Failure(DatabaseFailure))
      expectLog("Tag progress write has failed")
      parent.expectMsg(TagWriters.TagWriteFailed(DatabaseFailure))
      parent.expectMsg(TagWriters.ProgressNotSaved("p1"))
    }

    "be answered after the last batch when it is split" in new Setup(defaultSettings.copy(maxBatchSize = 2)) {
      val events   = (1L to 3L).map(event("p1", _)) :+ event("p1", 4, Today.previous(1))
      val progress = List.fill(3)(storage.progressWrites.hold())
      writer ! TagWrite(events, awaitProgress = true)
      expectWrite(events(0) -> 1, events(1) -> 2)
      expectProgress(events(1), 2)
      expectWrite(events(2) -> 3)
      expectProgress(events(2), 3)
      writer ! Flush
      expectWrite(events(3) -> 4)
      expectProgress(events(3), 4)
      sender.expectMsg(FlushComplete)

      progress.take(2).foreach(_.success(Done))
      sender.expectNoMessage(100.millis)
      progress.last.success(Done)
      sender.expectMsg(Done)
    }
  }

  // The writer of Pekko Persistence Cassandra never writes anything again in these cases, because it has only pending
  // events then, and doesn't look at those.
  "A failed write of a persistent actor that stops" must {

    "not block the events of others when the actor stops after the failure" in
      new Setup(defaultSettings.copy(maxBatchSize = 2)) {
        val firstWrite = storage.eventWrites.hold()
        val failed     = (1L to 2L).map(event("p1", _))
        val other      = event("p2", 1)
        writer ! TagWrite(failed)
        expectWrite(failed(0) -> 1, failed(1) -> 2)
        writer ! TagWrite(Vector(other))

        firstWrite.failure(DatabaseFailure)
        expectWriteFailure()
        writer ! DropState("p1")

        timePasses(10.seconds)
        expectWrite(other -> 1)
        expectProgress(other, 1)
        sender.receiveN(2) shouldBe List(ActorNotRunning, Done)
      }

    "not block the events of others when the actor stops before the failure" in
      new Setup(defaultSettings.copy(maxBatchSize = 2)) {
        val firstWrite = storage.eventWrites.hold()
        val failed     = (1L to 2L).map(event("p1", _))
        val others     = (1L to 3L).map(event("p2", _))
        writer ! TagWrite(failed)
        expectWrite(failed(0) -> 1, failed(1) -> 2)
        writer ! TagWrite(others)
        writer ! DropState("p1")
        awaitHandled(writer)

        firstWrite.failure(DatabaseFailure)
        expectWriteFailure()
        timePasses(10.seconds)
        expectWrite(others(0) -> 1, others(1) -> 2)
        expectProgress(others(1), 2)
        writer ! Flush
        expectWrite(others(2) -> 3)
        expectProgress(others(2), 3)
        sender.receiveN(3) shouldBe List(ActorNotRunning, Done, FlushComplete)
      }

    "not block the events of others when the actor starts again" in new Setup(defaultSettings.copy(maxBatchSize = 2)) {
      val firstWrite = storage.eventWrites.hold()
      val failed     = (1L to 2L).map(event("p1", _))
      val other      = event("p2", 1)
      writer ! TagWrite(failed)
      expectWrite(failed(0) -> 1, failed(1) -> 2)
      writer ! TagWrite(Vector(other))
      firstWrite.failure(DatabaseFailure)
      expectWriteFailure()

      writer ! ResetPersistenceId(tag, TagProgress("p1", 0, 0))
      sender.receiveN(2) shouldBe List(ActorNotRunning, ResetPersistenceIdComplete)
      // The recovery finds the events that are missing. They are older, so they go first.
      writer ! TagWrite(failed)
      expectWrite(failed(0) -> 1, failed(1) -> 2)
      expectProgress(failed(1), 2)
      writer ! Flush
      expectWrite(other -> 1)
      expectProgress(other, 1)
      sender.receiveN(3) shouldBe List(Done, Done, FlushComplete)
    }
  }
}
