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

import scala.concurrent.{Future, Promise}
import scala.concurrent.duration._
import scala.util.control.NoStackTrace

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.Tag

import org.apache.pekko.Done

/**
 * Somebody has deleted the progress of a tag, to have all events written again. ScyllaDB hides everything that has an
 * earlier timestamp than the delete, and the events are older than that.
 */
class DeletedProgressSpec
    extends TagRecoveryFixture(
      "DeletedProgressSpec",
      "pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 100ms"
    ) {
  import system.dispatcher

  private case object DatabaseFailure extends RuntimeException("timeout") with NoStackTrace

  private val blue: Set[Tag] = Set("blue")

  /** The time for a delete on a node with a clock that is ahead. */
  private def ahead(difference: FiniteDuration): Long = (System.currentTimeMillis() + difference.toMillis) * 1000

  /** One event per hour, until an hour ago. Each hour is a time bucket. A recovery writes 10 of them at a time. */
  private def hourly(count: Int)(sequenceNr: Int): UUID =
    Uuids.startOf(System.currentTimeMillis() - (count + 1 - sequenceNr) * 3600000L)

  /** The tables after the delete. The rows of tag_views are gone too. */
  private def afterDelete(tags: Seq[Set[Tag]], time: Long = ahead(Duration.Zero)): FakeTagTables = {
    val db = new FakeTagTables(statements, tags, hourly(tags.size))
    tags.flatten.distinct.foreach(db.deleteProgress(_, time))
    db
  }

  /** The next recovery, and a new event after it. All events must have the right number then. */
  private def checkNext(db: FakeTagTables, highest: Long): Unit = {
    val node = new Node(db.driver)
    node.recover(highest).futureValue shouldBe Done
    node.write(highest + 1, red)
    awaitAssert(db.progress shouldBe Map("red" -> (highest + 1, highest + 1)))
    db.tagViews shouldBe numbered(1L to highest + 1)
  }

  "Progress that has been deleted" must {

    "be saved again by a recovery" in {
      val db = afterDelete(Seq.fill(25)(red))
      new Node(db.driver).recover(25).futureValue shouldBe Done
      awaitAssert(db.progress shouldBe Map("red" -> (25L, 25L)))
      checkNext(db, 25)
    }

    "be saved again when there are many events" in {
      val db = afterDelete(Seq.fill(2500)(red))
      new Node(db.driver).recover(2500).futureValue shouldBe Done
      checkNext(db, 2500)
    }

    "be saved again when the clock of the node that has deleted it is ahead" in
      checkNext(afterDelete(Seq.fill(5)(red), ahead(5.seconds)), 5)

    "be saved again by a rebuild, after the plugin has deleted it" in {
      val db   = new FakeTagTables(statements, Seq.fill(1500)(red))
      val node = new Node(db.driver)
      node.rebuild().futureValue shouldBe Done
      awaitAssert(db.progress shouldBe Map("red" -> (1500L, 1500L)))
      node.deleteProgress("red")
      db.progress shouldBe empty
      new Node(db.driver).rebuild().futureValue shouldBe Done
      awaitAssert(db.progress shouldBe Map("red" -> (1500L, 1500L)))
      db.tagViews shouldBe numbered(1L to 1500L)
    }

    "only count the events that have the tag" in {
      val db = afterDelete(List(red, blue, red, blue, blue, Set.empty), ahead(3.seconds))
      new Node(db.driver).recover(6).futureValue shouldBe Done
      awaitAssert(db.progress shouldBe Map("red" -> (3L, 2L), "blue" -> (5L, 3L)))
    }

    "not change the progress of other tags" in {
      val both = red ++ blue
      // The journal has lost its last two events, but the progress of the blue ones includes them.
      val db = new FakeTagTables(statements, Seq.fill(3)(both))
      db.progress = Map("blue" -> (5L, 5L))
      db.deleteProgress("red", ahead(3.seconds))

      val node = new Node(db.driver)
      node.recover(3).futureValue shouldBe Done
      awaitAssert(db.progress shouldBe Map("blue" -> (5L, 5L), "red" -> (3L, 3L)))
      node.write(4, both)
      awaitAssert(db.progress shouldBe Map("blue" -> (4L, 6L), "red" -> (4L, 4L)))
      db.tagViews shouldBe numbered(1L to 4L) ++ Map(("blue", 6L) -> Set(4L))
    }

    "be saved again for a tag whose first event comes after many others" in {
      val db = new FakeTagTables(statements, Seq.fill(1100)(red) ++ Seq.fill(10)(red ++ blue))
      List("red", "blue").foreach(db.deleteProgress(_, ahead(1.second)))
      new Node(db.driver).recover(1110).futureValue shouldBe Done
      awaitAssert(db.progress shouldBe Map("red" -> (1110L, 1110L), "blue" -> (1110L, 10L)))
      db.tagViews.keySet.count(_._1 == "red") shouldBe 1110
    }

    // A new event would get number 1 again.
    "fail the recovery when it can't be saved again" in {
      val db      = afterDelete(Seq.fill(5)(red), ahead(1.day))
      val failure = new Node(db.driver).recover(5).failed.futureValue
      failure.getMessage should startWith("The progress of [p] can't be saved for the tags [red].")
      db.tagViews shouldBe empty
      db.scannedTo shouldBe None
    }
  }

  "A recovery after that" must {

    // It gives up after recovery-event-timeout, or its shard moves to another node.
    "be continued by the next one when its persistent actor stops" in {
      val db      = afterDelete(Seq.fill(25)(red))
      val writing = new Barrier(s => s.cql == statements.insertTagView && s.columns("sequence_nr") == 21L)
      val actor   = newActor()
      val first   = new Node(db.slowDriver(arrives = writing))
      val result  = first.recover(25, actor)
      writing.awaitReached()
      stop(actor)
      first.awaitHandled()
      writing.open()
      result.futureValue shouldBe Done
      // The position is not ahead of the progress.
      awaitAssert(db.scannedTo shouldBe Some(20L))
      db.progress shouldBe Map("red" -> (20L, 20L))

      checkNext(db, 25)
      // It has not started from the first event again.
      val again = db.driver.statements.filter(_.cql == statements.insertTagView).map(_.columns("sequence_nr"))
      again shouldBe (21L to 26L)
    }

    "not write anything when it can't read the progress" in {
      val db = afterDelete(Seq.fill(5)(red))
      // The first read is at the start of the recovery.
      var reads = 0
      db.failing = {
        case s if s.cql == statements.selectTagProgressForPersistenceId && { reads += 1; reads > 1 } => DatabaseFailure
      }
      new Node(db.driver).recover(5).failed.futureValue shouldBe DatabaseFailure
      db.tagViews shouldBe empty
      db.failing = PartialFunction.empty
      checkNext(db, 5)
    }

    // The persistent actor has moved to another node.
    "not replace newer progress when its writes arrive late" in {
      val db = afterDelete(Seq.fill(1500)(red))
      // The first attempt to start the tag is hidden, and the second one is on its way.
      var starts   = 0
      val starting =
        new Barrier(s => s.cql == statements.insertTagProgress && s.values(3) == 0L && { starts += 1; starts == 2 })
      val actor = newActor()
      val first = new Node(db.slowDriver(arrives = starting)).recover(1500, actor)
      starting.awaitReached()
      stop(actor)
      expectNoMessage(10.millis)
      new Node(db.driver).recover(1500).futureValue shouldBe Done
      awaitAssert(db.progress shouldBe Map("red" -> (1500L, 1500L)))

      starting.open()
      first.futureValue shouldBe Done
      db.progress shouldBe Map("red" -> (1500L, 1500L))
      checkNext(db, 1500)
    }

    // Found with a model of the protocol. The third recovery goes on from the first row of the first one, and doesn't know
    // the one of the second recovery.
    "not replace newer progress when its persistent actor has moved twice" in {
      awaitCond(System.currentTimeMillis() % 10000 < 8000)
      val db                     = afterDelete(Seq.fill(5)(red))
      def secondStart(): Barrier = {
        var starts = 0
        new Barrier(s => s.cql == statements.insertTagProgress && s.values(3) == 0L && { starts += 1; starts == 2 })
      }
      val (first, second) = (secondStart(), secondStart())
      val (actor1, node1) = (newActor(), new Node(db.slowDriver(arrives = first)))
      val recovery1       = node1.recover(5, actor1)
      first.awaitReached()
      stop(actor1)
      expectNoMessage(10.millis)
      val (actor2, node2) = (newActor(), new Node(db.slowDriver(arrives = second)))
      val recovery2       = node2.recover(5, actor2)
      second.awaitReached()
      stop(actor2)

      first.open()
      recovery1.futureValue shouldBe Done
      new Node(db.driver).recover(5).futureValue shouldBe Done
      awaitAssert(db.progress shouldBe Map("red" -> (5L, 5L)))
      second.open()
      recovery2.futureValue shouldBe Done
      db.progress shouldBe Map("red" -> (5L, 5L))
      checkNext(db, 5)
    }

    "not replace newer progress when an answer is slow" in {
      val db     = afterDelete(Seq.fill(5)(red))
      val answer = Promise[Unit]()
      var reads  = 0
      val slow   = db.slowDriver(answered =
        s =>
          if (s.cql == statements.selectTagProgressForPersistenceId && { reads += 1; reads == 2 }) answer.future
          else Future.unit
      )
      val actor = newActor()
      val first = new Node(slow).recover(5, actor)
      awaitCond(reads == 2)
      stop(actor)
      expectNoMessage(10.millis)
      checkNext(db, 5)

      answer.success(())
      first.futureValue shouldBe Done
      db.progress shouldBe Map("red" -> (6L, 6L))
    }
  }

  "The delete" must {

    "work when the progress comes from a node with a clock that is ahead" in {
      val db   = new FakeTagTables(statements, Seq.fill(5)(red), _ => Uuids.startOf(ahead(5.seconds) / 1000))
      val node = new Node(db.driver)
      node.recover(5).futureValue shouldBe Done
      awaitAssert(db.progress shouldBe Map("red" -> (5L, 5L)))
      node.deleteProgress("red")
      db.progress shouldBe empty
    }

    // The node has stopped before it got an answer, and only one replica has the row. Some reads don't find it.
    "also hide progress that was written before, and is stored later" in {
      val db     = new FakeTagTables(statements, Seq.fill(5)(red))
      val saving = new Barrier(s => s.cql == statements.insertTagProgress && s.values(3) == 5L)
      new Node(db.slowDriver(arrives = saving)).recover(5).futureValue shouldBe Done
      saving.awaitReached()

      expectNoMessage(10.millis)
      db.tagViews = Map.empty
      new Node(db.driver).deleteProgress("red")
      saving.open()
      expectNoMessage(100.millis)
      db.progress shouldBe empty
      new Node(db.driver).rebuild().futureValue shouldBe Done
      db.tagViews shouldBe numbered(1L to 5L)
    }
  }

  "A recovery" must {
    "only look at the progress again for tags that had none" in {
      val db = new FakeTagTables(statements, Seq.fill(5)(red))
      db.progress = Map("red" -> (2L, 2L))
      new Node(db.driver).recover(5).futureValue shouldBe Done
      awaitAssert(db.progress shouldBe Map("red" -> (5L, 5L)))
      db.driver.statements.count(_.cql == statements.selectTagProgressForPersistenceId) shouldBe 1
    }
  }
}
