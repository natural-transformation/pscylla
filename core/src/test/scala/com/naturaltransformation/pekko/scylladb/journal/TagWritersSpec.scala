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

import com.naturaltransformation.pekko.scylladb.journal.FakeTagStorage.event
import com.naturaltransformation.pekko.scylladb.journal.TagWriter._
import com.naturaltransformation.pekko.scylladb.journal.TagWriters._
import com.naturaltransformation.pekko.scylladb.{PersistenceId, Tag}

import org.apache.pekko.Done
import org.apache.pekko.actor.{ActorRef, Props, Status}
import org.apache.pekko.testkit.{TestActors, TestProbe}
import org.apache.pekko.util.Timeout

/** What the parent of the tag writers tells them. */
class TagWritersSpec extends TagWriterFixture {

  /** The writer of every tag is a probe. */
  private class Tags(tags: Tag*) {
    val sender: TestProbe                    = TestProbe()
    implicit val senderRef: ActorRef         = sender.ref
    private val writers: Map[Tag, TestProbe] = tags.map(_ -> TestProbe()).toMap

    val tagWriters: ActorRef = system.actorOf(Props(new TagWriters(defaultSettings, storage = null) {
      override def createTagWriter(tag: Tag): ActorRef = writers(tag).ref
    }))

    def writer(tag: Tag): TestProbe = writers(tag)

    def startActor(pid: PersistenceId): ActorRef = {
      val persistentActor = system.actorOf(TestActors.blackholeProps)
      tagWriters ! PersistentActorStarting(pid, persistentActor)
      sender.expectMsg(PersistentActorStartingAck)
      persistentActor
    }

    /** Writes an event for every tag. That starts the writers. */
    def startWriters(pid: PersistenceId): Unit = {
      tagWriters ! WriteEvents(List(event(pid, 1, tags = tags.toSet)))
      writers.values.foreach { writer =>
        writer.expectMsgType[TagWrite]
        writer.reply(Done)
      }
      sender.expectMsg(Done)
    }
  }

  "Tag writers" must {

    "reply when all tag writes are complete" in new Tags("red", "blue") {
      startActor("p1")
      val e1 = event("p1", 1, tags = Set("red", "blue"))
      tagWriters ! WriteEvents(List(e1))
      writer("red").expectMsg(TagWrite(List(e1)))
      writer("blue").expectMsg(TagWrite(List(e1)))

      writer("red").reply(Done)
      sender.expectNoMessage(100.millis)
      writer("blue").reply(Done)
      sender.expectMsg(Done)
    }

    "send the events of a tag to its writer in one message, in order" in new Tags("red", "blue") {
      startActor("p1")
      val e1 = event("p1", 1, tags = Set("red"))
      val e2 = event("p1", 2, tags = Set("blue"))
      val e3 = event("p1", 3)
      val e4 = event("p1", 4, tags = Set("red", "blue"))
      val e5 = event("p1", 5, tags = Set("red"))
      tagWriters ! WriteEvents(List(e1, e2, e3, e4, e5))
      writer("red").expectMsg(TagWrite(List(e1, e4, e5)))
      writer("blue").expectMsg(TagWrite(List(e2, e4)))
    }

    "reply right away when there are no tags" in new Tags() {
      startActor("p1")
      tagWriters ! WriteEvents(List(event("p1", 1)))
      sender.expectMsg(Done)
    }

    // The persistent actor must stop then. Its recovery writes the events again.
    "fail when one of the tag writes fails" in new Tags("red", "blue") {
      startActor("p1")
      tagWriters ! WriteEvents(List(event("p1", 1, tags = Set("red", "blue"))))
      writer("red").expectMsgType[TagWrite]
      writer("red").reply(Done)
      writer("blue").expectMsgType[TagWrite]
      writer("blue").reply(Status.Failure(DatabaseFailure))
      sender.expectMsg(Status.Failure(DatabaseFailure))
    }

    "tell when one of the tag writers has dropped the events" in new Tags("red", "blue") {
      startActor("p1")
      tagWriters ! WriteEvents(List(event("p1", 1, tags = Set("red", "blue"))))
      writer("red").expectMsgType[TagWrite]
      writer("red").reply(ActorNotRunning)
      writer("blue").expectMsgType[TagWrite]
      writer("blue").reply(Done)
      sender.expectMsg(ActorNotRunning)
    }
  }

  "A flush of all tag writers" must {

    "complete when all have flushed" in new Tags("red", "blue") {
      startActor("p1")
      startWriters("p1")
      tagWriters ! FlushAllTagWriters(Timeout(20.seconds))
      writer("blue").expectMsg(Flush)
      writer("blue").reply(FlushComplete)
      writer("red").expectMsg(Flush)
      sender.expectNoMessage(100.millis)
      writer("red").reply(FlushComplete)
      sender.expectMsg(AllFlushed)
    }

    "fail when one of them fails" in new Tags("red", "blue") {
      startActor("p1")
      startWriters("p1")
      tagWriters ! FlushAllTagWriters(Timeout(20.seconds))
      writer("blue").expectMsg(Flush)
      writer("blue").reply(FlushComplete)
      writer("red").expectMsg(Flush)
      writer("red").reply(Status.Failure(DatabaseFailure))
      sender.expectMsg(Status.Failure(DatabaseFailure))
    }

    "complete right away when no tags have been used" in new Tags() {
      tagWriters ! FlushAllTagWriters(Timeout(20.seconds))
      sender.expectMsg(AllFlushed)
    }
  }

  "Tag progress" must {

    "be reset for all tags, also for those without progress" in new Tags("red", "blue", "green") {
      startActor("p1")
      tagWriters ! WriteEvents(List(event("p1", 1, tags = Set("red", "blue"))))
      writer("red").expectMsgType[TagWrite]
      writer("blue").expectMsgType[TagWrite]

      // green has not been used on this node yet
      val progress = Map("red" -> TagProgress("p2", 20, 2), "green" -> TagProgress("p2", 30, 3))
      tagWriters ! SetTagProgress("p2", progress)
      writer("red").expectMsg(ResetPersistenceId("red", TagProgress("p2", 20, 2)))
      writer("green").expectMsg(ResetPersistenceId("green", TagProgress("p2", 30, 3)))
      // This one may have events that were never written.
      writer("blue").expectMsg(ResetPersistenceId("blue", TagProgress("p2", 0, 0)))

      // The recovery must not go on before all writers are ready.
      List("green", "blue", "red").foreach { tag =>
        sender.expectNoMessage(50.millis)
        writer(tag).reply(ResetPersistenceIdComplete)
      }
      sender.expectMsg(TagProcessAck)
    }

    "be acknowledged right away for the first persistence id" in new Tags() {
      tagWriters ! SetTagProgress("p1", Map.empty)
      sender.expectMsg(TagProcessAck)
    }
  }

  "The end of a persistent actor" must {

    "be told to all tag writers" in new Tags("red", "blue") {
      val persistentActor = startActor("p1")
      startWriters("p1")
      system.stop(persistentActor)
      writer("blue").expectMsg(DropState("p1"))
      writer("red").expectMsg(DropState("p1"))
    }

    // Otherwise they would be written with a wrong number, or after those of the next incarnation of the actor.
    "drop events that come later" in new Tags("red") {
      startActor("p2")
      val persistentActor = startActor("p1")
      startWriters("p1")
      system.stop(persistentActor)
      writer("red").expectMsg(DropState("p1"))

      tagWriters ! WriteEvents(List(event("p1", 2, tags = Set("red"))))
      sender.expectMsg(ActorNotRunning)
      expectLog("actor not active")

      val other = event("p2", 1, tags = Set("red"))
      tagWriters ! WriteEvents(List(other))
      writer("red").expectMsg(TagWrite(List(other)))
    }

    "drop events of an actor that has never been started" in new Tags("red") {
      tagWriters ! WriteEvents(List(event("p1", 1, tags = Set("red"))))
      sender.expectMsg(ActorNotRunning)
      expectLog("actor not active")
      writer("red").expectNoMessage(50.millis)
    }

    "not matter for events that are written without an actor" in new Tags("red") {
      val e1 = event("p1", 1, tags = Set("red"))
      // this is what the journal uses as actor when nobody expects an answer
      tagWriters ! PersistentActorStarting("p1", system.deadLetters)
      sender.expectMsg(PersistentActorStartingAck)
      tagWriters ! WriteEvents(List(e1), checkActor = false)
      writer("red").expectMsg(TagWrite(List(e1)))
      writer("red").reply(Done)
      sender.expectMsg(Done)
    }

    "not matter when the next incarnation has already started" in new Tags("red") {
      val previous = startActor("p1")
      startWriters("p1")
      val current = startActor("p1")
      expectLog("Old ref hasn't terminated yet")

      sender.watch(previous)
      system.stop(previous)
      sender.expectTerminated(previous)
      awaitHandled(tagWriters)
      val e2 = event("p1", 2, tags = Set("red"))
      tagWriters ! WriteEvents(List(e2))
      // not DropState, that would let the numbers start at 1 again
      writer("red").expectMsg(TagWrite(List(e2)))

      system.stop(current)
      writer("red").expectMsg(DropState("p1"))
    }
  }
}
