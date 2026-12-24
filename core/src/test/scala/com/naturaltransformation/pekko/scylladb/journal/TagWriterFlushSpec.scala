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

import org.apache.pekko.Done
import org.apache.pekko.actor.Status
import org.apache.pekko.testkit.TestProbe

/** Flush requests, which are answered when everything that is buffered has been written. */
class TagWriterFlushSpec extends TagWriterFixture {

  // Only a flush request or a full batch can start a write.
  private def setupWithBatchSize(size: Int) = defaultSettings.copy(maxBatchSize = size, flushInterval = 1.hour)

  "Tag writer flush" must {

    "write what is buffered when idle" in new Setup(setupWithBatchSize(100)) {
      val e1 = event("p1", 1)
      writer ! TagWrite(Vector(e1))
      expectNoWrite()
      writer ! Flush
      expectWrite(e1 -> 1)
      expectProgress(e1, 1)
      sender.expectMsg(Done)
      sender.expectMsg(FlushComplete)
    }

    "complete right away when nothing is buffered" in new Setup {
      writer ! Flush
      sender.expectMsg(FlushComplete)
      expectNoWrite()
    }

    "also write what is buffered while a write is in progress" in new Setup(setupWithBatchSize(2)) {
      val firstWrite  = storage.eventWrites.hold()
      val sender1     = TestProbe()
      val sender2     = TestProbe()
      val sender3     = TestProbe()
      val flushSender = TestProbe()
      val events      = (1L to 4L).map(event("p1", _))

      writer.tell(TagWrite(events.take(2)), sender1.ref)
      expectWrite(events(0) -> 1, events(1) -> 2)

      writer.tell(TagWrite(Vector(events(2))), sender2.ref)
      writer.tell(Flush, flushSender.ref)
      // check adding to the buffer while in progress doesn't lose the flush
      writer.tell(TagWrite(Vector(events(3))), sender3.ref)
      expectNoWrite()
      sender2.expectNoMessage(50.millis)
      flushSender.expectNoMessage(50.millis)

      firstWrite.success(Done)
      expectProgress(events(1), 2)
      sender1.expectMsg(Done)
      // only happened due to the flush
      expectWrite(events(2) -> 3, events(3) -> 4)
      expectProgress(events(3), 4)
      flushSender.expectMsg(FlushComplete)
      sender2.expectMsg(Done)
      sender3.expectMsg(Done)
    }

    "write a batch that is not full, after the write that is in progress" in new Setup(setupWithBatchSize(2)) {
      val firstWrite = storage.eventWrites.hold()
      val events     = (1L to 3L).map(event("p1", _))
      writer ! TagWrite(events.take(2))
      expectWrite(events(0) -> 1, events(1) -> 2)
      writer ! TagWrite(events.drop(2))
      writer ! Flush

      firstWrite.success(Done)
      expectProgress(events(1), 2)
      expectWrite(events(2) -> 3)
      expectProgress(events(2), 3)
      sender.receiveN(3) shouldBe List(Done, Done, FlushComplete)
    }

    "not be forgotten when a persistence id is reset during the write" in new Setup(setupWithBatchSize(1)) {
      val firstWrite  = storage.eventWrites.hold()
      val flushSender = TestProbe()
      val e1          = event("p1", 1)
      val e2          = event("p1", 2)

      writer ! TagWrite(Vector(e1))
      expectWrite(e1 -> 1)
      writer ! TagWrite(Vector(e2))
      writer.tell(Flush, flushSender.ref)
      writer ! ResetPersistenceId(tag, TagProgress("some-other-pid", 2, 4))
      sender.expectMsg(ResetPersistenceIdComplete)

      firstWrite.success(Done)
      expectProgress(e1, 1)
      expectWrite(e2 -> 2)
      expectProgress(e2, 2)
      flushSender.expectMsg(FlushComplete)
    }

    "complete after the write in progress when nothing else is buffered" in new Setup(setupWithBatchSize(2)) {
      val firstWrite  = storage.eventWrites.hold()
      val flushSender = TestProbe()
      val e1          = event("p1", 1)
      val e2          = event("p1", 2)

      writer ! TagWrite(Vector(e1, e2))
      expectWrite(e1 -> 1, e2 -> 2)
      writer.tell(Flush, flushSender.ref)
      expectNoWrite()
      flushSender.expectNoMessage(50.millis)
      firstWrite.success(Done)
      expectProgress(e2, 2)
      flushSender.expectMsg(FlushComplete)
    }

    // Pekko Persistence Cassandra answers after the second batch.
    "not complete before all batches have been written" in new Setup(setupWithBatchSize(2)) {
      val writes      = List.fill(3)(storage.eventWrites.hold())
      val flushSender = TestProbe()
      val events      = (1L to 5L).map(event("p1", _))

      writer ! TagWrite(events.take(2))
      expectWrite(events(0) -> 1, events(1) -> 2)
      events.drop(2).foreach(e => writer ! TagWrite(Vector(e)))
      writer.tell(Flush, flushSender.ref)

      writes(0).success(Done)
      expectProgress(events(1), 2)
      expectWrite(events(2) -> 3, events(3) -> 4)
      flushSender.expectNoMessage(50.millis)

      writes(1).success(Done)
      expectProgress(events(3), 4)
      expectWrite(events(4) -> 5)
      flushSender.expectNoMessage(50.millis)

      writes(2).success(Done)
      expectProgress(events(4), 5)
      flushSender.expectMsg(FlushComplete)
    }

    // The last sender was the only one that got an answer from Pekko Persistence Cassandra.
    "be answered to everybody who asks during a write" in new Setup(setupWithBatchSize(1)) {
      val firstWrite   = storage.eventWrites.hold()
      val flushSenders = List.fill(3)(TestProbe())
      val e1           = event("p1", 1)
      val e2           = event("p1", 2)

      writer ! TagWrite(Vector(e1))
      expectWrite(e1 -> 1)
      writer.tell(Flush, flushSenders(0).ref)
      writer ! TagWrite(Vector(e2))
      flushSenders.tail.foreach(sender => writer.tell(Flush, sender.ref))

      firstWrite.success(Done)
      expectProgress(e1, 1)
      expectWrite(e2 -> 2)
      expectProgress(e2, 2)
      flushSenders.foreach(_.expectMsg(FlushComplete))
      flushSenders.foreach(_.expectNoMessage(50.millis))
    }

    "fail when the write fails" in new Setup(setupWithBatchSize(100)) {
      storage.eventWrites.fail(DatabaseFailure)
      val e1 = event("p1", 1)
      writer ! TagWrite(Vector(e1))
      writer ! Flush
      expectWrite(e1 -> 1)
      sender.expectMsg(Status.Failure(DatabaseFailure))
      expectWriteFailure()

      // the events are still there, so the next flush can succeed
      writer ! Flush
      expectWrite(e1 -> 1)
      expectProgress(e1, 1)
      sender.expectMsg(Done)
      sender.expectMsg(FlushComplete)
    }

    "fail for everybody when a write fails that was in progress before" in new Setup(setupWithBatchSize(1)) {
      val firstWrite   = storage.eventWrites.hold()
      val flushSenders = List.fill(2)(TestProbe())
      val e1           = event("p1", 1)
      writer ! TagWrite(Vector(e1))
      expectWrite(e1 -> 1)
      flushSenders.foreach(sender => writer.tell(Flush, sender.ref))

      firstWrite.failure(DatabaseFailure)
      flushSenders.foreach(_.expectMsg(Status.Failure(DatabaseFailure)))
      expectWriteFailure()
    }
  }
}
