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

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.journal.FakeTagStorage._
import com.naturaltransformation.pekko.scylladb.journal.TagWriter._

import org.apache.pekko.Done
import org.apache.pekko.testkit.TestProbe

/** How a tag writer groups events into batches. */
class TagWriterSpec extends TagWriterFixture {

  private val tomorrow         = Today.next()
  private val dayAfterTomorrow = tomorrow.next()

  "Tag writer batching" must {

    "not write until batch has reached capacity" in new Setup(defaultSettings.copy(maxBatchSize = 2)) {
      val e1 = event("p1", 1)
      writer ! TagWrite(Vector(e1))
      expectNoWrite()

      val e2 = event("p1", 2)
      writer ! TagWrite(Vector(e2))
      expectWrite(e1 -> 1, e2 -> 2)
      expectProgress(e2, 2)
      sender.expectMsg(Done)
      sender.expectMsg(Done)

      writer ! TagWrite(Vector(event("p1", 3)))
      expectNoWrite()
    }

    "write multiple persistenceIds in the same batch" in new Setup(defaultSettings.copy(maxBatchSize = 3)) {
      val p1e1 = event("p1", 1)
      val p1e2 = event("p1", 2)
      val p2e1 = event("p2", 1)
      writer ! TagWrite(Vector(p1e1, p1e2))
      writer ! TagWrite(Vector(p2e1))
      // for tag_views table they are the same partition
      expectWrite(p1e1 -> 1, p1e2 -> 2, p2e1 -> 1)
      // for the progress table they are in different partitions so separate writes
      tables.expectMsgAllOf(
        ProgressWrite(tag, TagProgress("p1", 2, 2), p1e2.timeUuid),
        ProgressWrite(tag, TagProgress("p2", 1, 1), p2e1.timeUuid)
      )
    }

    "flush after interval" in new Setup(defaultSettings.copy(maxBatchSize = 2)) {
      val e1 = event("p1", 1)
      writer ! TagWrite(Vector(e1))
      timePasses(9.seconds)
      expectNoWrite()
      timePasses(1.second)
      expectWrite(e1 -> 1)
      expectProgress(e1, 1)

      val e2 = event("p1", 2)
      writer ! TagWrite(Vector(e2))
      timePasses(9.seconds)
      expectNoWrite()
      timePasses(1.second)
      expectWrite(e2 -> 2)
      expectProgress(e2, 2)
    }

    "flush after interval when new events are written" in new Setup {
      // the interval starts with the first event, so new events don't delay the older ones any longer
      val events = (1L to 5L).map(event("p1", _))
      events.take(3).foreach { e =>
        writer ! TagWrite(Vector(e))
        timePasses(4.seconds)
      }
      expectWrite(events(0) -> 1, events(1) -> 2, events(2) -> 3)
      expectProgress(events(2), 3)

      events.drop(3).foreach { e =>
        writer ! TagWrite(Vector(e))
        timePasses(5.seconds)
      }
      expectWrite(events(3) -> 4, events(4) -> 5)
      expectProgress(events(4), 5)
    }

    "flush when time bucket changes" in new Setup(defaultSettings.copy(maxBatchSize = 3)) {
      val e1 = event("p1", 1)
      writer ! TagWrite(Vector(e1))
      expectNoWrite()

      val e2 = event("p1", 2, tomorrow)
      writer ! TagWrite(Vector(e2))
      // Buckets are separate partitions, so only send the first
      expectWrite(e1 -> 1)
      expectProgress(e1, 1)

      val e3 = event("p1", 3, tomorrow)
      val e4 = event("p1", 4, tomorrow)
      writer ! TagWrite(Vector(e3, e4))
      // batch size has been hit now
      expectWrite(e2 -> 2, e3 -> 3, e4 -> 4)
      expectProgress(e4, 4)
    }

    "flush if time bucket changes within a single msg" in new Setup(defaultSettings.copy(maxBatchSize = 3)) {
      val sender1 = TestProbe()
      val sender2 = TestProbe()

      val e1 = event("p1", 1)
      val e2 = event("p1", 2, tomorrow)
      writer.tell(TagWrite(Vector(e1, e2)), sender1.ref)
      expectWrite(e1 -> 1)
      expectProgress(e1, 1)
      // e2 hasn't been written
      expectNoWrite()
      sender1.expectNoMessage(50.millis)

      val e3 = event("p1", 3, tomorrow)
      val e4 = event("p1", 4, tomorrow)
      writer.tell(TagWrite(Vector(e3, e4)), sender2.ref)
      // batch size has now been hit
      expectWrite(e2 -> 2, e3 -> 3, e4 -> 4)
      expectProgress(e4, 4)
      // sender1 should only respond now as e2 wasn't written until now
      sender1.expectMsg(Done)
      sender2.expectMsg(Done)
    }

    "not execute query N+1 while query N is outstanding" in new Setup(defaultSettings.copy(maxBatchSize = 2)) {
      val firstWrite = storage.eventWrites.hold()
      val events     = (1L to 4L).map(event("p1", _))

      writer ! TagWrite(events)
      expectWrite(events(0) -> 1, events(1) -> 2)
      expectNoWrite()
      firstWrite.success(Done)
      expectProgress(events(1), 2)
      expectWrite(events(2) -> 3, events(3) -> 4)
      expectProgress(events(3), 4)
      sender.expectMsg(Done)
    }

    "internal flush time buckets one by one if arrive in same msg" in
      new Setup(defaultSettings.copy(maxBatchSize = 2)) {
        val firstWrite = storage.eventWrites.hold()
        val e1         = event("p1", 1)
        val e2         = event("p1", 2, tomorrow)
        val e3         = event("p1", 3, dayAfterTomorrow)
        val e4         = event("p1", 4, dayAfterTomorrow)

        writer ! TagWrite(Vector(e1, e2, e3))
        expectWrite(e1 -> 1)
        expectNoWrite()
        firstWrite.success(Done)
        expectProgress(e1, 1)

        expectWrite(e2 -> 2)
        expectProgress(e2, 2)
        expectNoWrite()
        // fill up batch to flush out the last one
        writer ! TagWrite(Vector(e4))
        expectWrite(e3 -> 3, e4 -> 4)
        expectProgress(e4, 4)
      }

    "write immediately if interval set to 0" in new Setup(defaultSettings.copy(flushInterval = Duration.Zero)) {
      (1L to 2L).foreach { n =>
        val e = event("p1", n)
        writer ! TagWrite(Vector(e))
        expectWrite(e -> n)
        expectProgress(e, n)
        sender.expectMsg(Done)
      }
    }

    "do not internal flush if write in progress" in new Setup(defaultSettings.copy(maxBatchSize = 2)) {
      val firstWrite = storage.eventWrites.hold()
      val events     = (1L to 4L).map(event("p1", _))

      writer ! TagWrite(events.take(2))
      expectWrite(events(0) -> 1, events(1) -> 2)
      writer ! TagWrite(events.drop(2))
      expectNoWrite()
      firstWrite.success(Done)
      expectProgress(events(1), 2)
      expectWrite(events(2) -> 3, events(3) -> 4)
      expectProgress(events(3), 4)
    }

    "do not internal flush if write in progress with no interval" in
      new Setup(defaultSettings.copy(maxBatchSize = 10, flushInterval = Duration.Zero)) {
        val firstWrite = storage.eventWrites.hold()
        val events     = (1L to 4L).map(event("p1", _))

        writer ! TagWrite(events.take(1))
        expectWrite(events(0) -> 1)
        events.drop(1).foreach(e => writer ! TagWrite(Vector(e)))
        expectNoWrite()
        firstWrite.success(Done)
        expectProgress(events(0), 1)
        // the events that have arrived in the meantime are in one batch
        expectWrite(events(1) -> 2, events(2) -> 3, events(3) -> 4)
        expectProgress(events(3), 4)
      }

    "not flush if internal flush is in progress" in new Setup(defaultSettings.copy(maxBatchSize = 2)) {
      val firstWrite = storage.eventWrites.hold()

      val e1 = event("p1", 1)
      writer ! TagWrite(Vector(e1))
      timePasses(10.seconds)
      expectWrite(e1 -> 1)

      val e2 = event("p1", 2)
      val e3 = event("p1", 3)
      writer ! TagWrite(Vector(e2, e3))
      // should not be written right away and there should not be another flush
      timePasses(11.seconds)
      expectNoWrite()

      firstWrite.success(Done)
      expectProgress(e1, 1) // from previous write now we've completed the promise
      expectWrite(e2 -> 2, e3 -> 3)
      expectProgress(e3, 3)
    }

    // Q. when would this ever happen? Time uuids are always increasing
    // A. the send to the tag writer is in a future call back so writes
    // from different persistence ids can over take each other
    "handle timeuuids coming out of order" in new Setup(defaultSettings.copy(maxBatchSize = 4)) {
      val p1e1 = event("p1", 1)
      val p1e2 = event("p1", 2)
      val p2e1 = event("p2", 1, tomorrow, offset = Uuids.startOf(tomorrow.key))

      writer ! TagWrite(Vector(p2e1))
      expectNoWrite()
      writer ! TagWrite(Vector(p1e1, p1e2))
      expectWrite(p1e1 -> 1, p1e2 -> 2)
      expectProgress(p1e2, 2)
      // it is not forgotten, but it has to wait until the batch is full or the interval is over
      timePasses(10.seconds)
      expectWrite(p2e1 -> 1)
      expectProgress(p2e1, 1)
    }

    "keep the order of events from nodes with different clocks" in new Setup(defaultSettings.copy(maxBatchSize = 10)) {
      val midnight = tomorrow.key
      // The persistent actor has moved to a node with a clock that is behind, after its second event.
      val events = List(-1000, 100, -500, 300).zip(1L to 4L).map { case (ms, n) => eventAt(midnight + ms, "p1", n) }

      // This is what a recovery does when all of them are missing in tag_views.
      writer ! TagWrite(events)
      // Progress is saved after each batch. So a later event must not be written before an earlier one.
      events.take(3).foreach { e =>
        expectWrite(e -> e.sequenceNr)
        expectProgress(e, e.sequenceNr)
      }
      writer ! Flush
      expectWrite(events.last -> 4)
      expectProgress(events.last, 4)
      sender.expectMsg(Done)
      sender.expectMsg(FlushComplete)
    }
  }
}
