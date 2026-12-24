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
import scala.util.control.NoStackTrace

import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.journal.FakeTagStorage._

import org.apache.pekko.actor.{ActorIdentity, ActorRef, ActorSystem, Identify, Status}
import org.apache.pekko.event.Logging.{Error, LogEvent, Warning}
import org.apache.pekko.testkit.{ExplicitlyTriggeredScheduler, TestKit, TestProbe}

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}

/**
 * Base class of the tests of the actors that write events by tag.
 *
 * The database is a fake one, and the timers of the actors only run when a test calls `timePasses`. So it doesn't matter
 * how fast the computer is.
 */
abstract class TagWriterFixture
    extends TestKit(ActorSystem("TagWriterSpec", TagWriterFixture.config))
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterEach
    with BeforeAndAfterAll {

  case object DatabaseFailure extends RuntimeException("The database is not available") with NoStackTrace

  val defaultSettings: TagWriterSettings = TagWriterSettings(
    maxBatchSize = 10,
    maxBufferSize = 0,
    flushInterval = 10.seconds,
    scanningFlushInterval = 20.seconds,
    stopTagWriterWhenIdle = 5.seconds,
    pubsubNotification = Duration.Undefined
  )

  private val logProbe = TestProbe()
  system.eventStream.subscribe(logProbe.ref, classOf[Warning])
  system.eventStream.subscribe(logProbe.ref, classOf[Error])

  def expectLog(text: String): Unit =
    logProbe.expectMsgType[LogEvent].message.toString should include(text)

  // A test must say which problems it expects. So this also notices when an actor fails.
  override protected def afterEach(): Unit = {
    logProbe.expectNoMessage(50.millis)
    super.afterEach()
  }

  override protected def afterAll(): Unit = shutdown(system)

  /** Runs the timers of the given time, after the actor has handled all messages that it has received until now. */
  def timePasses(amount: FiniteDuration, actor: ActorRef): Unit = {
    awaitHandled(actor)
    system.scheduler.asInstanceOf[ExplicitlyTriggeredScheduler].timePasses(amount)
  }

  def awaitHandled(actor: ActorRef): Unit = {
    val probe = TestProbe()
    actor.tell(Identify(None), probe.ref)
    probe.expectMsg(ActorIdentity(None, Some(actor)))
  }

  /** A tag writer, along with everybody that it talks to. */
  class Setup(settings: TagWriterSettings = defaultSettings) {
    val tag                          = "tag-1"
    val sender: TestProbe            = TestProbe()
    implicit val senderRef: ActorRef = sender.ref
    val parent: TestProbe            = TestProbe()
    val tables: TestProbe            = TestProbe()
    val storage                      = new FakeTagStorage(tables.ref)
    val writer: ActorRef             = system.actorOf(TagWriter.props(settings, storage, tag, parent.ref))

    /** Expects a batch with these events. The numbers are those within the tag. */
    def expectWrite(events: (Serialized, Long)*): Unit = tables.expectMsg(EventsWrite.of(tag, events))

    def expectProgress(last: Serialized, number: Long): Unit =
      tables.expectMsg(ProgressWrite(tag, TagProgress(last.persistenceId, last.sequenceNr, number), last.timeUuid))

    def expectNoWrite(): Unit = tables.expectNoMessage(100.millis)

    def timePasses(amount: FiniteDuration): Unit = TagWriterFixture.this.timePasses(amount, writer)

    /** Waits until the writer knows that a write of events has failed. */
    def expectWriteFailure(): Unit = {
      parent.expectMsg(TagWriters.TagWriteFailed(DatabaseFailure))
      expectLog("Writing tags has failed")
    }

    /** Expects that the last events have not been accepted. */
    def expectRejected(): Unit = {
      sender.expectMsgType[Status.Failure].cause shouldBe a[TagWriter.TagWriterBufferFullException]
      expectLog("Buffer for tagged events is full")
    }
  }
}

object TagWriterFixture {
  private val config = ConfigFactory.parseString("""
    pekko {
      loglevel = WARNING
      scheduler.implementation = "org.apache.pekko.testkit.ExplicitlyTriggeredScheduler"
      test.single-expect-default = 20s
    }
  """)
}
