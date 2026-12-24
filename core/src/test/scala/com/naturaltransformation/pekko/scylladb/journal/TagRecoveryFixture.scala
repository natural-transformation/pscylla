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

import java.util.UUID

import scala.concurrent.duration._
import scala.concurrent.{Future, Promise}

import com.datastax.oss.driver.api.core.uuid.Uuids
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.journal.TagWriters.WriteEvents
import com.naturaltransformation.pekko.scylladb.query.PersistenceIdEvents
import com.naturaltransformation.pekko.scylladb.session.{FakeCqlSession, FakeStatement, ScyllaSession}
import com.naturaltransformation.pekko.scylladb.{PluginSettings, Tag}

import org.apache.pekko.Done
import org.apache.pekko.actor.{ActorRef, ActorSystem, Identify}
import org.apache.pekko.pattern.ask
import org.apache.pekko.testkit.{TestActors, TestKit}
import org.apache.pekko.util.Timeout

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike

/** For tests of [[TagRecovery]] with [[FakeTagTables]]. There is only the persistence id "p". */
abstract class TagRecoveryFixture(name: String, config: String = "")
    extends TestKit(ActorSystem(name, ConfigFactory.parseString("pekko.loglevel = OFF\n" + config)))
    with AnyWordSpecLike
    with Matchers
    with ScalaFutures
    with BeforeAndAfterAll {
  import system.dispatcher

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(10, Millis))
  private implicit val timeout: Timeout = 20.seconds

  override protected def afterAll(): Unit = shutdown(system)

  private val settings              = PluginSettings(system)
  val statements: JournalStatements = new JournalStatements(settings)
  val red: Set[Tag]                 = Set("red")

  /** A node of the application. */
  class Node(driver: FakeCqlSession) {
    private val session       = new ScyllaSession(() => Future.successful(driver.session))(system, dispatcher)
    private val tables        = new TagTables(system, session, statements, settings.eventsByTagSettings, "w", "r")
    private val events        = new PersistenceIdEvents(session, statements, settings, "r")
    private val serialization = new EventSerialization(system, settings.eventsByTagSettings.bucketSize, async = false)
    private val tagWriters    = system.actorOf(TagWriters.props(settings.eventsByTagSettings.tagWriterSettings, tables))
    private val recovery      = new TagRecovery(system, tables, events, serialization, tagWriters)

    def deleteProgress(tag: Tag): Unit = tables.deleteProgress(tag, "p").futureValue

    def rebuild(): Future[Done] = recovery.rebuild("p")

    def recover(highest: Long, actor: ActorRef = newActor()): Future[Done] =
      recover(Future.successful(highest), actor)

    def recover(highest: Future[Long], actor: ActorRef): Future[Done] = recovery.recover("p", actor, highest)

    /** @param offset the time of the event, on the clock of this node */
    def write(sequenceNr: Long, tags: Set[Tag], offset: UUID = Uuids.timeBased()): Unit = {
      val event = FakeTagStorage.event("p", sequenceNr, tags = tags, offset = offset)
      (tagWriters ? WriteEvents(List(event))).futureValue shouldBe Done
    }

    /** Waits until the tag writers have handled everything that they have been told, also that an actor has stopped. */
    def awaitHandled(): Unit = (tagWriters ? Identify(None)).futureValue
  }

  /** A persistent actor. It doesn't have to do anything. */
  def newActor(): ActorRef = system.actorOf(TestActors.blackholeProps)

  def stop(actor: ActorRef): Unit = {
    watch(actor)
    system.stop(actor)
    expectTerminated(actor)
  }

  /** The rows of tag_views for events with these sequence numbers, when they are numbered without gaps. */
  def numbered(sequenceNrs: Seq[Long], first: Long = 1): Map[(Tag, Long), Set[Long]] =
    sequenceNrs.zipWithIndex.map { case (sequenceNr, i) => ("red", first + i) -> Set(sequenceNr) }.toMap

  /** Lets the first statement that matches wait, until the test opens the barrier. */
  class Barrier(matches: FakeStatement => Boolean) extends (FakeStatement => Future[Any]) {
    private val reached = Promise[Unit]()
    private val opened  = Promise[Unit]()

    override def apply(statement: FakeStatement): Future[Any] =
      if (matches(statement) && reached.trySuccess(())) opened.future else Future.unit

    def awaitReached(): Unit = reached.future.futureValue
    def open(): Unit         = opened.success(())
  }
}
