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

import com.naturaltransformation.pekko.scylladb.session.FakeCqlSession

import org.apache.pekko.Done

/**
 * The next recovery must always find the progress of the last event. Otherwise it uses numbers again that queries have
 * seen already, and they drop these events.
 */
class TagProgressSpec extends TagRecoveryFixture("TagProgressSpec") {
  import system.dispatcher

  /** The timestamps of all writes of progress, by the number within the tag. */
  private def timestamps(drivers: FakeCqlSession*): Map[Long, Set[Long]] = (for {
    request   <- drivers.flatMap(_.requests)
    statement <- request.statements if statement.cql == statements.insertTagProgress
  } yield statement.values(3).asInstanceOf[Long] -> request.timestamp.get).toSet.groupMap(_._1)(_._2)

  "Progress that arrives late" must {

    // The persistence id has moved to the second node, whose clock is 3 seconds behind.
    "not replace newer progress of another node" in {
      val db     = new FakeTagTables(statements, Seq.fill(3)(red))
      val saving = new Barrier(s => s.cql == statements.insertTagProgress && s.values(3) == 3L)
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

      // Both nodes have started the tag and saved the third event, with the same timestamps. Later progress has higher ones.
      val used = timestamps(slow, db.driver).toSeq.sortBy(_._1)
      used.map(_._1) shouldBe List(0L, 3L, 4L)
      used.foreach(_._2 should have size 1)
      used.map(_._2.head) shouldBe sorted
    }

    // A recovery writes the first row of a tag, with number 0, before it writes the events.
    "not be hidden by the first row of a tag" in {
      val start = System.currentTimeMillis() - 10000
      val db    = new FakeTagTables(statements, Seq.fill(3)(red), nr => Uuids.startOf(start + nr * 1000))
      new Node(db.driver).recover(3).futureValue shouldBe Done
      timestamps(db.driver)(0L) shouldBe Set((start + 1000) * 1000 - 1)
    }

    // The first node has written an event, but its progress arrives only when the second one starts the tag.
    "be used by another node that is just starting" in {
      val db     = new FakeTagTables(statements, Seq.fill(5)(red))
      val saving = new Barrier(_.cql == statements.insertTagProgress)
      val first  = new Node(db.slowDriver(arrives = saving))
      first.recover(0).futureValue shouldBe Done
      first.write(1, red)
      saving.awaitReached()

      // The first read is at the start of the recovery.
      var reads   = 0
      val reading =
        new Barrier(s => s.cql == statements.selectTagProgressForPersistenceId && { reads += 1; reads == 2 })
      val driver = db.slowDriver(arrives = reading)
      val result = new Node(driver).recover(5)
      reading.awaitReached()
      saving.open()
      awaitAssert(db.progress shouldBe Map("red" -> (1L, 1L)))
      reading.open()
      result.futureValue shouldBe Done
      awaitAssert(db.progress shouldBe Map("red" -> (5L, 5L)))
      db.tagViews shouldBe numbered(1L to 5L)
      // The first event has not been written again.
      driver.statements.count(_.cql == statements.insertTagView) shouldBe 4
    }
  }
}
