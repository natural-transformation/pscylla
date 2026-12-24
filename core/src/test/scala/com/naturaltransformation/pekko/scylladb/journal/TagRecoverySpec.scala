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

import com.naturaltransformation.pekko.scylladb.journal.TagWriters.WriteEvents
import com.naturaltransformation.pekko.scylladb.query.PersistenceIdEvents
import com.naturaltransformation.pekko.scylladb.session.ScyllaSession
import com.naturaltransformation.pekko.scylladb.{PluginSettings, Tag}

import org.apache.pekko.Done
import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.pattern.ask
import org.apache.pekko.testkit.{TestActors, TestKit}
import org.apache.pekko.util.Timeout

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike

/**
 * The repair of tag writes on tables in memory, with writes that fail.
 *
 * A number within a tag must never be used for two events. Queries drop the second one.
 */
class TagRecoverySpec
    extends TestKit(ActorSystem("TagRecoverySpec", ConfigFactory.parseString("pekko.loglevel = OFF")))
    with AnyWordSpecLike
    with Matchers
    with ScalaFutures
    with BeforeAndAfterAll {
  import system.dispatcher

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(10, Millis))
  private implicit val timeout: Timeout = 20.seconds

  override protected def afterAll(): Unit = shutdown(system)

  private case object DatabaseFailure extends RuntimeException("write timeout") with NoStackTrace

  private val settings   = PluginSettings(system)
  private val statements = new JournalStatements(settings)
  private val none       = Set.empty[Tag]
  private val red        = Set("red")

  /** A node that uses these tables. */
  private class Node(db: FakeTagTables) {
    private val session =
      new ScyllaSession(() => scala.concurrent.Future.successful(db.driver.session))(system, dispatcher)
    private val tables        = new TagTables(system, session, statements, settings.eventsByTagSettings, "w", "r")
    private val events        = new PersistenceIdEvents(session, statements, settings, "r")
    private val serialization =
      new EventSerialization(system, settings.eventsByTagSettings.bucketSize, async = false)
    private val tagWriters: ActorRef =
      system.actorOf(TagWriters.props(settings.eventsByTagSettings.tagWriterSettings, tables))
    private val recovery = new TagRecovery(system, tables, events, serialization, tagWriters)

    def recover(highest: Long) = recovery.recover("p", system.actorOf(TestActors.blackholeProps), highest)

    def write(sequenceNr: Long, tags: Set[Tag]): Unit =
      (tagWriters ? WriteEvents(List(FakeTagStorage.event("p", sequenceNr, tags = tags)))).futureValue shouldBe Done
  }

  private def numbered(tag: Tag, sequenceNrs: Seq[Long]): Map[(Tag, Long), Set[Long]] =
    sequenceNrs.zipWithIndex.map { case (sequenceNr, i) => (tag, i + 1L) -> Set(sequenceNr) }.toMap

  "The repair of tag writes" must {

    "save its position after every 1000 events, when the progress has been saved" in {
      val db = new FakeTagTables(statements, Seq.fill(2500)(red))
      new Node(db).recover(2500).futureValue shouldBe Done
      db.tagViews shouldBe numbered("red", 1L to 2500L)
      db.scannedTo shouldBe Some(2000)
      val writes =
        db.driver.statements.map(_.cql).filter(Set(statements.insertTagProgress, statements.insertTagScanning))
      writes.indexOf(statements.insertTagScanning) should be > writes.indexOf(statements.insertTagProgress)
    }

    // The next one would start after these events, and would not know how many of them have the tag.
    "not save its position when the progress can't be saved" in {
      val db = new FakeTagTables(statements, Seq.fill(500)(red) ++ Seq.fill(1000)(none))
      db.failing = { case statement if statement.cql == statements.insertTagProgress => DatabaseFailure }
      new Node(db).recover(1500).failed.futureValue shouldBe DatabaseFailure
      db.scannedTo shouldBe None

      db.failing = PartialFunction.empty
      val next = new Node(db)
      next.recover(1500).futureValue shouldBe Done
      next.write(1501, red)
      db.tagViews shouldBe numbered("red", (1L to 500L) :+ 1501L)
    }

    "not fail because of the progress when it doesn't save its position" in {
      val db = new FakeTagTables(statements, Seq.fill(11)(red))
      db.failing = { case statement if statement.cql == statements.insertTagProgress => DatabaseFailure }
      val node = new Node(db)
      node.recover(10).futureValue shouldBe Done
      node.write(11, red)
      db.scannedTo shouldBe None

      db.failing = PartialFunction.empty
      val next = new Node(db)
      next.recover(11).futureValue shouldBe Done
      next.write(12, red)
      db.tagViews shouldBe numbered("red", 1L to 12L)
    }

    "go on from the saved position" in {
      val db = new FakeTagTables(statements, Seq.fill(1200)(red))
      db.scannedTo = Some(1000)
      db.progress = Map("red" -> (1000L, 1000L))
      new Node(db).recover(1200).futureValue shouldBe Done
      db.tagViews.keySet.map(_._2) shouldBe (1001L to 1200L).toSet
      db.driver.statements.collect { case s if s.cql == statements.selectMessages => s.values(2) }.head shouldBe 1000L
    }
  }

  "The progress of a tag" must {
    // The driver repeats a write on another node when the first one doesn't answer. With a new timestamp the old progress
    // would win from the progress that has been written since.
    "get its timestamp when it is known, and not when it is sent" in {
      val db   = new FakeTagTables(statements, Nil)
      val node = new Node(db)
      node.recover(0).futureValue shouldBe Done
      (1L to 5L).foreach(node.write(_, red))
      eventuallyProgress(db, "red" -> (5L, 5L))
      val timestamps =
        db.driver.requests.filter(_.statements.exists(_.cql == statements.insertTagProgress)).map(_.timestamp)
      timestamps.flatten should have size 5
      timestamps shouldBe sorted
      timestamps.distinct should have size 5
    }
  }

  private def eventuallyProgress(db: FakeTagTables, expected: (Tag, (Long, Long))): Unit =
    awaitAssert(db.progress shouldBe Map(expected))
}
