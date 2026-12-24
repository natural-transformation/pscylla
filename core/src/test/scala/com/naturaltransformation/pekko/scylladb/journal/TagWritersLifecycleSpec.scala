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
import org.apache.pekko.actor.{
  Actor,
  ActorIdentity,
  ActorRef,
  Identify,
  OneForOneStrategy,
  Props,
  SupervisorStrategy,
  Terminated
}
import org.apache.pekko.testkit.{TestActors, TestProbe}

/** Tag writers and persistent actors that start, stop and restart in an unusual order. */
class TagWritersLifecycleSpec extends TagWriterFixture {

  private val settings = defaultSettings.copy(flushInterval = Duration.Zero)

  "The writer of a tag that is not used any more" must {

    // It would stay forever if it remembered all persistence ids.
    "stop, also when persistent actors run that have never used the tag" in {
      val sender     = TestProbe()
      val tables     = TestProbe()
      val tagWriters = system.actorOf(TagWriters.props(settings, new FakeTagStorage(tables.ref)))

      def startActor(pid: PersistenceId): ActorRef = {
        val actor = system.actorOf(TestActors.blackholeProps)
        tagWriters.tell(PersistentActorStarting(pid, actor), sender.ref)
        sender.expectMsg(PersistentActorStartingAck)
        tagWriters.tell(SetTagProgress(pid, Map.empty), sender.ref)
        sender.expectMsg(TagProcessAck)
        actor
      }

      val user = startActor("p1")
      tagWriters.tell(WriteEvents(List(event("p1", 1, tags = Set("red")))), sender.ref)
      sender.expectMsg(Done)
      system.actorSelection(tagWriters.path / "*").tell(Identify("red"), sender.ref)
      val writer = sender.expectMsgType[ActorIdentity].ref.get

      startActor("p2") // it runs for a long time, and has nothing to do with the tag
      sender.watch(user)
      sender.watch(writer)
      system.stop(user)
      sender.expectTerminated(user)
      awaitHandled(tagWriters)
      (1 to 100).foreach { _ =>
        timePasses(settings.stopTagWriterWhenIdle, tagWriters)
        Thread.sleep(10) // the writer runs on another thread
      }
      sender.expectTerminated(writer, 3.seconds)
    }
  }

  "The tag writers" must {

    // For example an actor that uses a new UUID as persistence id whenever it starts.
    "survive an actor that has another persistence id after a restart" in {
      val failures = TestProbe()
      val parent   = system.actorOf(Props(new Actor {
        override def supervisorStrategy: SupervisorStrategy = OneForOneStrategy() { case e: Exception =>
          failures.ref ! e
          SupervisorStrategy.Stop
        }
        override def receive: Receive = { case props: Props => this.sender() ! context.actorOf(props) }
      }))
      val sender = TestProbe()
      parent.tell(TagWriters.props(settings, new FakeTagStorage(TestProbe().ref)), sender.ref)
      val tagWriters = sender.expectMsgType[ActorRef]
      val actor      = system.actorOf(TestActors.blackholeProps)
      tagWriters.tell(PersistentActorStarting("first", actor), sender.ref)
      sender.expectMsg(PersistentActorStartingAck)
      tagWriters.tell(PersistentActorStarting("second", actor), sender.ref)
      sender.expectMsg(PersistentActorStartingAck)
      failures.expectNoMessage(100.millis)
    }
  }
}
