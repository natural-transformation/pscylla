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

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.journal.FakeTagStorage.{event, Today}
import com.naturaltransformation.pekko.scylladb.TagPidSequenceNr

import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.testkit.{TestKit, TestProbe}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class BufferSpec extends AnyWordSpec with Matchers with BeforeAndAfterAll {
  implicit val system: ActorSystem = ActorSystem("BufferSpec")

  override protected def afterAll(): Unit = TestKit.shutdownActorSystem(system)

  private val tomorrow = Today.next()

  private def awNoSender(events: (Serialized, TagPidSequenceNr)*): AwaitingWrite =
    AwaitingWrite(events.toList.map { case (event, number) => NumberedEvent(event, number) }, None)

  private def aw(sender: ActorRef, events: (Serialized, TagPidSequenceNr)*): AwaitingWrite =
    awNoSender(events: _*).copy(ack = Some(sender))

  private def heldEvents(buffer: Buffer): Int = (buffer.nextBatch ++ buffer.pending).map(_.events.size).sum

  "Buffer" must {

    "not write when empty" in {
      Buffer.empty(2).shouldWrite() shouldBe false
    }

    "write when batch size met (single AwaitingWrite)" in {
      val buffer = Buffer.empty(2).add(awNoSender((event("p1", 1), 1), (event("p1", 2), 2)))
      buffer.shouldWrite() shouldBe true
    }

    "write when batch size met (multiple AwaitingWrites)" in {
      val e1 = awNoSender((event("p1", 1), 1))
      val e2 = awNoSender((event("p1", 2), 2))

      val buffer = Buffer.empty(2).add(e1).add(e2)
      buffer.shouldWrite() shouldBe true
      buffer.nextBatch shouldBe Vector(e1, e2)
    }

    "write when time bucket changes" in {
      val e1 = awNoSender((event("p1", 1), 1))
      val e2 = awNoSender((event("p1", 2, tomorrow), 2))

      val buffer = Buffer.empty(10).add(e1).add(e2)
      buffer.shouldWrite() shouldBe true
      buffer.nextBatch shouldBe Vector(e1)
      buffer.pending shouldBe Vector(e2)
    }

    "write when time bucket changes in the same add" in {
      val e1     = event("p1", 1)
      val e2     = event("p1", 2, tomorrow)
      val sender = TestProbe().ref

      val buffer = Buffer.empty(3).add(aw(sender, (e1, 1), (e2, 2))) // same aw, spanning time buckets
      buffer.writeRequired shouldBe true
      buffer.nextBatch shouldBe Vector(awNoSender((e1, 1)))

      val nextBuffer = buffer.writeComplete()
      nextBuffer.writeRequired shouldBe false
      nextBuffer.nextBatch shouldBe Vector(aw(sender, (e2, 2)))
    }

    "write when multiple time buckets" in {
      val e1     = event("p1", 1)
      val e2     = event("p1", 2, tomorrow)
      val e3     = event("p1", 3, tomorrow.next())
      val sender = TestProbe().ref

      val buffer = Buffer.empty(3).add(aw(sender, (e1, 1), (e2, 2), (e3, 3))) // same aw, spanning time buckets
      buffer.writeRequired shouldBe true
      buffer.nextBatch shouldBe Vector(awNoSender((e1, 1)))
      buffer.pending shouldBe Vector(awNoSender((e2, 2)), aw(sender, (e3, 3)))

      val nextBuffer = buffer.writeComplete()
      nextBuffer.writeRequired shouldBe true
      nextBuffer.nextBatch shouldBe Vector(awNoSender((e2, 2)))
      nextBuffer.pending shouldBe Vector(aw(sender, (e3, 3)))

      val nextNextBuffer = nextBuffer.writeComplete()
      nextNextBuffer.writeRequired shouldBe false
      nextNextBuffer.nextBatch shouldBe Vector(aw(sender, (e3, 3)))
      nextNextBuffer.pending shouldBe empty
    }

    "break up writes based on batch" in {
      val events = (1L to 4L).map(n => (event("p1", n), n))
      val sender = TestProbe().ref

      val buffer = Buffer.empty(2).add(aw(sender, events: _*)) // same aw, greater than batch size
      buffer.writeRequired shouldBe true
      buffer.nextBatch shouldBe Vector(awNoSender(events.take(2): _*))

      val nextBuffer = buffer.writeComplete()
      nextBuffer.nextBatch shouldBe Vector(aw(sender, events.drop(2): _*))
      nextBuffer.writeRequired shouldBe true

      nextBuffer.writeComplete().writeRequired shouldBe false
    }

    // there will never be events in the same add that are out of order as they are from the same pid
    // but there can be from different adds
    "handle out of order writes" in {
      val sender1 = TestProbe().ref
      val sender2 = TestProbe().ref
      val sender3 = TestProbe().ref
      val p1e1    = event("p1", 1)
      val p2e1    = event("p2", 1, tomorrow, offset = Uuids.startOf(tomorrow.key))
      val p1e2    = event("p1", 2)

      val buffer = Buffer.empty(2).add(aw(sender1, (p1e1, 1))).add(aw(sender2, (p2e1, 1)))
      buffer.shouldWrite() shouldBe true
      buffer.nextBatch shouldBe Vector(aw(sender1, (p1e1, 1)))

      val nextBuffer = buffer.writeComplete()
      nextBuffer.shouldWrite() shouldBe false
      nextBuffer.nextBatch shouldBe Vector(aw(sender2, (p2e1, 1)))

      // this is from before what is currently in nextWrite, they should be switched around
      val nextNextBuffer = nextBuffer.add(aw(sender3, (p1e2, 2)))
      nextNextBuffer.shouldWrite() shouldBe true
      nextNextBuffer.nextBatch shouldBe Vector(aw(sender3, (p1e2, 2)))

      val finalBuffer = nextNextBuffer.writeComplete()
      finalBuffer.shouldWrite() shouldBe false
      finalBuffer.nextBatch shouldBe Vector(aw(sender2, (p2e1, 1)))
    }

    "handle being overloaded" in {
      val totalWrites = 1000000
      // the same event each time, because creating a million takes long and is not what this test is about
      val one    = event("p1", 1)
      var buffer = (1 to totalWrites).foldLeft(Buffer.empty(2))((buffer, n) => buffer.add(awNoSender((one, n))))
      var writes = 0
      while (buffer.shouldWrite()) {
        writes += 1
        buffer = buffer.writeComplete()
      }
      writes shouldBe totalWrites / 2
    }

    // size is what the tag writer reports and limits on, so it has to stay equal to the number of
    // events actually held in nextBatch plus pending
    "keep size accurate when a write completes with events still pending" in {
      val buffer = (1L to 5L).foldLeft(Buffer.empty(2))((buffer, n) => buffer.add(awNoSender((event("p1", n), n))))
      buffer.size shouldBe 5

      // two events are written, leaving three, of which one does not fit in the rebuilt batch
      val afterWrite = buffer.writeComplete()
      afterWrite.size shouldBe 3
      heldEvents(afterWrite) shouldBe 3
    }

    "keep size accurate when a persistence id with pending events is removed" in {
      val buffer = Buffer
        .empty(2)
        .add(awNoSender((event("p1", 1), 1)))
        .add(awNoSender((event("p1", 2), 2)))
        .add(awNoSender((event("p2", 1), 1)))
        .add(awNoSender((event("p1", 3), 3)))
      buffer.size shouldBe 4

      // removes two from nextBatch and one from pending, leaving only p2
      val afterRemove = buffer.remove("p1")
      afterRemove.size shouldBe 1
      heldEvents(afterRemove) shouldBe 1
    }

    // a buffer is only allowed to hold pending writes when a write is required, otherwise a later add
    // that fills the batch fails its "pending should be empty" check and crashes the tag writer
    "require a write after adding pending" in {
      val e1 = awNoSender((event("p1", 1), 1))
      val e2 = awNoSender((event("p1", 2), 2))

      val buffer = Buffer.empty(2).addPending(e1)
      buffer.shouldWrite() shouldBe true

      val nextBuffer = buffer.add(e2)
      nextBuffer.size shouldBe 2
      nextBuffer.pending shouldBe Vector(e1, e2)

      val afterWrite = nextBuffer.writeComplete()
      afterWrite.shouldWrite() shouldBe true
      afterWrite.nextBatch shouldBe Vector(e1, e2)
    }
  }
}
