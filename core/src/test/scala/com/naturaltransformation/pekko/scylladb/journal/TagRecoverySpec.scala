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

import scala.concurrent.Promise
import scala.util.control.NoStackTrace

import com.naturaltransformation.pekko.scylladb.{Hour, PropertyChecks, Tag}

import org.apache.pekko.Done

import org.scalacheck.Gen

/**
 * The repair of tag writes on tables in memory, with writes that fail.
 *
 * A number within a tag must never be used for two events. Queries drop the second one.
 */
class TagRecoverySpec extends TagRecoveryFixture("TagRecoverySpec") with PropertyChecks {

  private case object DatabaseFailure extends RuntimeException("write timeout") with NoStackTrace

  private val none = Set.empty[Tag]

  "The repair of tag writes" must {

    "save its position after every 1000 events, when the progress has been saved" in {
      val db = new FakeTagTables(statements, Seq.fill(2500)(red))
      new Node(db.driver).recover(2500).futureValue shouldBe Done
      db.tagViews shouldBe numbered(1L to 2500L)
      db.scannedTo shouldBe Some(2000)
      val writes =
        db.driver.statements.map(_.cql).filter(Set(statements.insertTagProgress, statements.insertTagScanning))
      writes.indexOf(statements.insertTagScanning) should be > writes.indexOf(statements.insertTagProgress)
    }

    // The next one would start after these events, and would not know how many of them have the tag.
    "not save its position when the progress can't be saved" in {
      val db = new FakeTagTables(statements, Seq.fill(500)(red) ++ Seq.fill(1000)(none))
      db.failing = { case statement if statement.cql == statements.insertTagProgress => DatabaseFailure }
      new Node(db.driver).recover(1500).failed.futureValue shouldBe DatabaseFailure
      db.scannedTo shouldBe None

      db.failing = PartialFunction.empty
      val next = new Node(db.driver)
      next.recover(1500).futureValue shouldBe Done
      next.write(1501, red)
      db.tagViews shouldBe numbered((1L to 500L) :+ 1501L)
    }

    "not fail because of the progress when it doesn't save its position" in {
      val db = new FakeTagTables(statements, Seq.fill(11)(red))
      db.progress = Map("red" -> (4L, 4L))
      db.failing = { case statement if statement.cql == statements.insertTagProgress => DatabaseFailure }
      val node = new Node(db.driver)
      node.recover(10).futureValue shouldBe Done
      node.write(11, red)
      db.scannedTo shouldBe None

      db.failing = PartialFunction.empty
      val next = new Node(db.driver)
      next.recover(11).futureValue shouldBe Done
      next.write(12, red)
      db.tagViews shouldBe numbered(5L to 12L, first = 5)
    }

    // Each time bucket needs a write of its own, and other persistent actors with the same tag wait for all of them.
    "be done in parts with a limited number of time buckets" in {
      forAll(Gen.listOf(Gen.choose(0, 5)), Gen.choose(1, 4)) { (hours, max) =>
        val events = hours.zipWithIndex.map { case (hour, i) =>
          FakeTagStorage.event("p", i + 1L, TimeBucket(hour * 3600000L, Hour))
        }
        val parts = TagRecovery.byTimeBuckets(events, max)
        parts.flatten shouldBe events
        def runs(part: Seq[Serialized]) =
          if (part.isEmpty) 0
          else 1 + part.zip(part.tail).count { case (one, next) => one.timeBucket != next.timeBucket }
        parts.map(runs).dropRight(1).foreach(_ shouldBe max)
        parts.map(runs).foreach(_ should be <= max)
      }
    }

    "go on from the saved position" in {
      val db = new FakeTagTables(statements, Seq.fill(1200)(red))
      db.scannedTo = Some(1000)
      db.progress = Map("red" -> (1000L, 1000L))
      new Node(db.driver).recover(1200).futureValue shouldBe Done
      db.tagViews.keySet.map(_._2) shouldBe (1001L to 1200L).toSet
      db.driver.statements.collect { case s if s.cql == statements.selectMessages => s.values(2) }.head shouldBe 1000L
    }
  }

  "New events" must {
    // The commit log of ScyllaDB is written to disk every few seconds. After a power failure the last events can be gone,
    // but not the progress, because that is in another table.
    "be accepted when the journal has lost events that are included in the progress" in {
      val db = new FakeTagTables(statements, Seq.fill(3)(red))
      db.progress = Map("red" -> (5L, 5L))
      val node = new Node(db.driver)
      node.recover(3).futureValue shouldBe Done
      node.write(4, red)
      // Queries may have delivered 4 and 5. So the numbers within the tag must go on from there.
      db.tagViews shouldBe Map(("red", 6L) -> Set(4L))
    }
  }

  "A recovery" must {
    // It would count for the circuit breaker of the journal otherwise, which is there for failures of the database.
    "not fail when nobody waits for it any more, because the persistent actor has stopped" in {
      val db    = new FakeTagTables(statements, Seq.fill(3)(red))
      val node  = new Node(db.driver)
      val actor = newActor()
      stop(actor)
      node.recover(3, actor).futureValue shouldBe Done
      db.tagViews shouldBe empty
    }
  }

  "The progress of a tag" must {
    // Without it the next recovery uses the number again, if the event has been deleted by then.
    "be saved later when that fails at first" in {
      val db     = new FakeTagTables(statements, Nil)
      val failed = Promise[Unit]()
      db.failing = {
        case statement if statement.cql == statements.insertTagProgress =>
          failed.trySuccess(())
          DatabaseFailure
      }
      val node = new Node(db.driver)
      node.recover(0).futureValue shouldBe Done
      node.write(1, red)
      db.tagViews shouldBe Map(("red", 1L) -> Set(1L))
      failed.future.futureValue
      db.progress shouldBe empty

      db.failing = PartialFunction.empty
      eventuallyProgress(db, "red" -> (1L, 1L))
      val timestamps =
        db.driver.requests.filter(_.statements.exists(_.cql == statements.insertTagProgress)).map(_.timestamp)
      timestamps.size should be > 1
      // The same as the first time. So it can't replace progress that has been saved since.
      timestamps.toSet should have size 1
    }

    // The driver repeats a write on another node when the first one doesn't answer. With a new timestamp the old progress
    // would win from the progress that has been written since.
    "get its timestamp when it is known, and not when it is sent" in {
      val db   = new FakeTagTables(statements, Nil)
      val node = new Node(db.driver)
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
