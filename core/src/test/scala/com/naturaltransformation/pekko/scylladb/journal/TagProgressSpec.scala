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

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.Tag
import com.naturaltransformation.pekko.scylladb.session.FakeCqlSession

import org.apache.pekko.Done

/**
 * The next recovery must always find the progress of the last event. Otherwise it uses numbers again that queries have
 * seen already, and they drop these events.
 */
class TagProgressSpec extends TagRecoveryFixture("TagProgressSpec") {
  import system.dispatcher

  private def currentMicros(): Long = System.currentTimeMillis() * 1000

  /** The timestamps of all writes of progress, by the number within the tag. */
  private def timestamps(drivers: FakeCqlSession*): Map[Long, Set[Long]] = (for {
    request   <- drivers.flatMap(_.requests)
    statement <- request.statements if statement.cql == statements.insertTagProgress
  } yield statement.values(3).asInstanceOf[Long] -> request.timestamp.get).toSet.groupMap(_._1)(_._2)

  "Progress that arrives late" must {

    // The persistence id has moved to the second node, whose clock is 3 seconds behind.
    "not replace newer progress of another node" in {
      val db     = new FakeTagTables(statements, Seq.fill(3)(red))
      val saving = new Barrier(_.cql == statements.insertTagProgress)
      val slow   = db.slowDriver(arrives = saving)
      val first  = new Node(slow).recover(3)
      saving.awaitReached()

      val second = new Node(db.driver)
      second.recover(3).futureValue shouldBe Done
      second.write(4, red, offset = Uuids.startOf(System.currentTimeMillis() - 3000))
      awaitAssert(db.progress shouldBe Map("red" -> (4L, 4L)))

      saving.open()
      first.futureValue shouldBe Done
      db.progress shouldBe Map("red" -> (4L, 4L))
      db.tagViews shouldBe numbered(1L to 4L)

      // Both nodes have saved the third event, with the same timestamp. That of the fourth one is higher.
      val used = timestamps(slow, db.driver)
      used.keySet shouldBe Set(3L, 4L)
      used(3L) should have size 1
      used(4L).min should be > used(3L).max
    }
  }

  // ScyllaDB hides everything that has an earlier timestamp than a delete. The events are older than that.
  "Progress that has been deleted" must {

    def checkRepair(tags: Seq[Set[Tag]])(delete: FakeTagTables => Unit): Unit = {
      val db = new FakeTagTables(statements, tags)
      new Node(db.driver).recover(tags.size.toLong).futureValue shouldBe Done
      delete(db)
      db.scannedTo = None
      db.progress shouldBe empty

      val node = new Node(db.driver)
      node.recover(tags.size.toLong).futureValue shouldBe Done
      db.progress shouldBe Map("red" -> (tags.size.toLong, tags.size.toLong))
      node.write(tags.size + 1L, red)
      awaitAssert(db.progress shouldBe Map("red" -> (tags.size + 1L, tags.size + 1L)))
      db.tagViews shouldBe numbered(1L to tags.size + 1L)
    }

    "be saved again by a recovery" in checkRepair(Seq.fill(5)(red))(_.deleteProgress("red"))

    "be saved again when there are many events" in {
      checkRepair(Seq.fill(2500)(red))(_.deleteProgress("red"))
    }

    "be saved again when the clock of the node that has deleted it is ahead" in {
      checkRepair(Seq.fill(5)(red))(_.deleteProgress("red", currentMicros() + 5000000))
    }

    "be saved again after the plugin has deleted it" in {
      checkRepair(Seq.fill(5)(red))(db => new Node(db.driver).deleteProgress("red"))
    }

    "be saved again when all events are written again" in {
      val db   = new FakeTagTables(statements, Seq.fill(1500)(red))
      val node = new Node(db.driver)
      node.rebuild().futureValue shouldBe Done
      node.deleteProgress("red")
      db.progress shouldBe empty
      new Node(db.driver).rebuild().futureValue shouldBe Done
      db.progress shouldBe Map("red" -> (1500L, 1500L))
      db.tagViews shouldBe numbered(1L to 1500L)
    }

    "not change the progress of other tags" in {
      val both = Set("red", "blue")
      // The journal has lost its last two events, but the progress of the blue ones includes them.
      val db = new FakeTagTables(statements, Seq.fill(3)(both))
      db.progress = Map("blue" -> (5L, 5L))
      db.deleteProgress("red")

      val node = new Node(db.driver)
      node.recover(3).futureValue shouldBe Done
      db.progress shouldBe Map("blue" -> (5L, 5L), "red" -> (3L, 3L))
      node.write(4, both)
      awaitAssert(db.progress shouldBe Map("blue" -> (4L, 6L), "red" -> (4L, 4L)))
      db.tagViews shouldBe numbered(1L to 4L) ++ Map(("blue", 6L) -> Set(4L))
    }

    // A new event would get number 1 again.
    "fail the recovery when it can't be saved again" in {
      val db = new FakeTagTables(statements, Seq.fill(5)(red))
      db.deleteProgress("red", currentMicros() + 24L * 60 * 60 * 1000000)
      val failure = new Node(db.driver).recover(5).failed.futureValue
      failure.getMessage should include("The progress of [p] has been saved for the tags [red], but it can't be read.")
      db.scannedTo shouldBe None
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
