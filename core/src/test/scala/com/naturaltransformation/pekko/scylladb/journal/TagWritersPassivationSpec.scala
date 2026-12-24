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

import com.naturaltransformation.pekko.scylladb.Tag
import com.naturaltransformation.pekko.scylladb.journal.FakeTagStorage._
import com.naturaltransformation.pekko.scylladb.journal.TagWriter._
import com.naturaltransformation.pekko.scylladb.journal.TagWriters._

import org.apache.pekko.Done
import org.apache.pekko.actor.{ActorIdentity, ActorRef, Identify, PoisonPill, Props, Status}
import org.apache.pekko.testkit.{TestActors, TestProbe}
import org.apache.pekko.util.Timeout

/** Tag writers stop when they are not used. No message must get lost when one arrives at that time. */
class TagWritersPassivationSpec extends TagWriterFixture {

  /** Every writer of the tag is a new probe. */
  private class PassivationSetup {
    val sender: TestProbe            = TestProbe()
    implicit val senderRef: ActorRef = sender.ref
    private val started: TestProbe   = TestProbe()

    val tagWriters: ActorRef = system.actorOf(Props(new TagWriters(defaultSettings, storage = null) {
      override def createTagWriter(tag: Tag): ActorRef = {
        val writer = TestProbe()
        started.ref ! writer
        writer.ref
      }
    }))

    def expectNewWriter(): TestProbe = started.expectMsgType[TestProbe]
    def expectNoNewWriter(): Unit    = started.expectNoMessage(100.millis)

    def write(event: Serialized, timeout: Timeout = 10.seconds): Unit =
      tagWriters ! WriteEvents(List(event), checkActor = false, timeout)

    /** A writer that has done its work, and is now waiting for the message that tells it to stop. */
    def passivatingWriter(): TestProbe = {
      write(event("p0", 1, tags = Set("red")))
      val writer = expectNewWriter()
      writer.expectMsgType[TagWrite]
      writer.reply(Done)
      sender.expectMsg(Done)
      tagWriters.tell(PassivateTagWriter("red"), writer.ref)
      writer.expectMsg(StopTagWriter)
      writer
    }

    def flushAll(): Unit = tagWriters ! FlushAllTagWriters(Timeout(20.seconds))
  }

  private val e1 = event("p1", 1, tags = Set("red"))
  private val e2 = event("p2", 1, tags = Set("red"))

  "Messages for a tag writer that is stopping" must {

    "be sent to the same writer when it doesn't stop" in new PassivationSetup {
      val writer = passivatingWriter()
      flushAll()
      write(e1)
      // passivate in progress, so they are buffered
      writer.expectNoMessage(100.millis)

      tagWriters.tell(CancelPassivateTagWriter("red"), writer.ref)
      writer.expectMsg(Flush)
      writer.reply(FlushComplete)
      sender.expectMsg(AllFlushed)
      writer.expectMsg(TagWrite(List(e1)))
      writer.reply(Done)
      sender.expectMsg(Done)

      // from now on it gets messages directly
      write(e2)
      writer.expectMsg(TagWrite(List(e2)))
      expectNoNewWriter()
    }

    "be sent to a new writer when it has stopped" in new PassivationSetup {
      val writer = passivatingWriter()
      write(e1)
      tagWriters ! SetTagProgress("p2", Map("red" -> TagProgress("p2", 5, 5)))
      write(e2)
      flushAll()
      expectNoNewWriter()

      writer.ref ! PoisonPill
      val next = expectNewWriter()
      // in the same order as they have been sent
      next.expectMsg(TagWrite(List(e1)))
      next.reply(Done)
      sender.expectMsg(Done)
      next.expectMsg(ResetPersistenceId("red", TagProgress("p2", 5, 5)))
      next.reply(ResetPersistenceIdComplete)
      sender.expectMsg(TagProcessAck)
      next.expectMsg(TagWrite(List(e2)))
      next.reply(Done)
      sender.expectMsg(Done)
      next.expectMsg(Flush)
      next.reply(FlushComplete)
      sender.expectMsg(AllFlushed)
      expectNoNewWriter()
    }

    "fail when the new writer fails" in new PassivationSetup {
      val writer = passivatingWriter()
      write(e1)
      writer.ref ! PoisonPill
      val next = expectNewWriter()
      next.expectMsg(TagWrite(List(e1)))
      next.reply(Status.Failure(DatabaseFailure))
      sender.expectMsg(Status.Failure(DatabaseFailure))
    }

    // A write can have more time than the 10 seconds that messages between these actors usually have.
    "have the time that the sender gives them" in new PassivationSetup {
      val writer = passivatingWriter()
      write(e1, timeout = 60.seconds)
      awaitHandled(tagWriters)
      tagWriters.tell(CancelPassivateTagWriter("red"), writer.ref)
      writer.expectMsg(TagWrite(List(e1)))
      timePasses(15.seconds, tagWriters)
      writer.reply(Done)
      sender.expectMsg(Done)
    }

    "not be lost when the writer wants to stop a second time" in new PassivationSetup {
      val writer = passivatingWriter()
      write(e1)
      tagWriters.tell(PassivateTagWriter("red"), writer.ref)
      writer.expectMsg(StopTagWriter)
      write(e2)
      writer.ref ! PoisonPill
      val next = expectNewWriter()
      next.expectMsg(TagWrite(List(e1)))
      next.expectMsg(TagWrite(List(e2)))
    }
  }

  "Every tag" must {

    "have a writer, whatever its name is" in {
      val names      = List("red", "", "a/b", "with space", "$tag", "\u00fc\u4e2d")
      val tables     = TestProbe()
      val sender     = TestProbe()
      val settings   = defaultSettings.copy(flushInterval = Duration.Zero)
      val tagWriters = system.actorOf(TagWriters.props(settings, new FakeTagStorage(tables.ref)))
      tagWriters.tell(WriteEvents(List(event("p1", 1, tags = names.toSet)), checkActor = false), sender.ref)
      sender.expectMsg(Done)
      val written = tables.receiveWhile(messages = names.size * 2) { case write => write }
      written.collect { case EventsWrite(tag, _) => tag } should contain theSameElementsAs names
    }
  }

  "A tag writer that has stopped" must {

    "only be started again for the next message" in new PassivationSetup {
      val writer = passivatingWriter()
      writer.ref ! PoisonPill
      expectNoNewWriter()
      write(e1)
      expectNewWriter().expectMsg(TagWrite(List(e1)))
    }

    "continue with the numbers that a persistent actor has recovered" in {
      val sender   = TestProbe()
      val tables   = TestProbe()
      val storage  = new FakeTagStorage(tables.ref)
      val settings = defaultSettings.copy(flushInterval = Duration.Zero)
      // these are real writers
      val tagWriters = system.actorOf(TagWriters.props(settings, storage))

      def ask(message: Any, answer: Any): Unit = {
        tagWriters.tell(message, sender.ref)
        sender.expectMsg(answer)
      }

      (1L to 3L).foreach { n =>
        val persistentActor = system.actorOf(TestActors.blackholeProps)
        val progress        = if (n == 1) Map.empty[Tag, TagProgress] else Map("red" -> TagProgress("p1", n - 1, n - 1))
        ask(PersistentActorStarting("p1", persistentActor), PersistentActorStartingAck)
        ask(SetTagProgress("p1", progress), TagProcessAck)

        // The writer is the only child. It has another life than the persistent actor, so find out who it is.
        val e = event("p1", n, tags = Set("red"))
        ask(WriteEvents(List(e)), Done)
        tables.expectMsg(EventsWrite("red", List(("p1", n, n))))
        tables.expectMsg(ProgressWrite("red", TagProgress("p1", n, n), e.timeUuid))
        system.actorSelection(tagWriters.path / "*").tell(Identify("red"), sender.ref)
        val writer = sender.expectMsgType[ActorIdentity].ref.get

        sender.watch(persistentActor)
        sender.watch(writer)
        system.stop(persistentActor)
        sender.expectTerminated(persistentActor)
        awaitHandled(tagWriters)
        // now it has nothing to do any more
        timePasses(settings.stopTagWriterWhenIdle, writer)
        sender.expectTerminated(writer)
      }
    }
  }
}
