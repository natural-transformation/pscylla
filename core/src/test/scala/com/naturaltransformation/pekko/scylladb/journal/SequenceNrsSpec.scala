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

import scala.concurrent.{ExecutionContext, Future}

import com.naturaltransformation.pekko.scylladb.TestSettings
import com.naturaltransformation.pekko.scylladb.session.ScyllaSession

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.TestKit

import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

/**
 * All events are deleted while the next incarnation of the persistent actor starts. It must not use their sequence numbers
 * again, so it has to find the last event or the mark of the delete.
 */
class SequenceNrsSpec
    extends TestKit(ActorSystem("SequenceNrsSpec"))
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {

  // Everything runs on the thread of the test, so every future is completed as soon as we have it.
  private implicit val ec: ExecutionContext = ExecutionContext.parasitic

  override protected def afterAll(): Unit = shutdown(system)

  /**
   * The highest sequence number that is found, and what is marked as deleted afterwards.
   *
   * @param at a complete delete of all events happens right before the search reads this partition
   */
  private def highestWhileDeleting(events: Int, partitionSize: Int, at: Long): (Long, Option[Long]) = {
    val plugin      = TestSettings(s"journal.target-partition-size = $partitionSize")
    val statements  = new JournalStatements(plugin)
    val tables      = new FakeJournalTables(statements, FakeJournalTables.partitionsOf(Seq.fill(events)(1), partitionSize))
    val session     = new ScyllaSession(() => Future.successful(tables.driver.session))
    val sequenceNrs = new SequenceNrs(session, statements, plugin.journalSettings, readProfile = "my-profile")
    val deletion    = new EventDeletion(session, statements, plugin.journalSettings, sequenceNrs, system.log)

    var deleted = false
    tables.failing = Function.unlift { statement =>
      if (!deleted && statement.cql == statements.selectHighestSequenceNrGreaterThan && statement.values(1) == at) {
        deleted = true
        deletion.deleteTo("p", events.toLong).value.get.get
      }
      None // no request fails
    }
    (sequenceNrs.highest("p", from = 0).value.get.get, tables.deletedTo)
  }

  "The highest sequence number" must {
    "not be lost when all events are deleted during the search" in {
      highestWhileDeleting(events = 3, partitionSize = 500000, at = 0) shouldBe (3L, Some(3L))
      highestWhileDeleting(events = 12, partitionSize = 2, at = 3) shouldBe (12L, Some(12L))
    }
  }
}
