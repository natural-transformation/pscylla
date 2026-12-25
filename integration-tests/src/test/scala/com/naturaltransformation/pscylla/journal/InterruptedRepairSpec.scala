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

package com.naturaltransformation.pscylla.journal

import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.duration._

import com.datastax.oss.driver.api.core.cql.{BatchStatement, BoundStatement}

import com.naturaltransformation.pscylla.ControlledRequests._
import com.naturaltransformation.pscylla.reconciler.Reconciliation
import com.naturaltransformation.pscylla.{ControlledRequests, ScyllaSpec, StoredRows, TagFixtures, TestEntity}

import org.apache.pekko.actor.PoisonPill
import org.apache.pekko.pattern.{BackoffOpts, BackoffSupervisor}
import org.apache.pekko.testkit.TestProbe

/** The tool has deleted the tagged events of a persistence id. Then the application starts, and writes them again. */
trait DeletedTagViews extends StoredRows with TagFixtures { this: ScyllaSpec =>

  lazy val tool = new Reconciliation(system)

  /** Stores one event in every hour, and lets a persistent actor write them to tag_views. */
  def writeHourly(pid: String, tag: String, count: Int): Unit = {
    val now = System.currentTimeMillis()
    writeMessages((1L to count.toLong).map { nr =>
      newEvent(pid, nr, Set(tag), offsetAt(now - (count + 1 - nr) * 3600000L))
    })
    stop(start(pid))
    awaitTagProgress(pid, tag, count.toLong)
  }
}

class InterruptedRepairSpec
    extends ScyllaSpec(
      TagFixtures.Patient + TagFixtures.startingFrom(hoursAgo = 100) + ControlledRequests.config +
        "pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 1s"
    )
    with ControlledRequests
    with DeletedTagViews {

  "After Reconciliation.deleteTagViewForPersistenceIds" must {

    "a recovery go on where the last one has stopped" in {
      val (pid, tag) = (newPid(), newTag())
      writeHourly(pid, tag, 25)
      eventually(scannedTo(pid) shouldBe Some(25))
      tool.deleteTagViewForPersistenceIds(Set(pid), tag).futureValue
      tagNumbers(tag, pid) shouldBe Nil
      scannedTo(pid) shouldBe None

      // The repair writes ten time buckets at a time. The third part has to wait, until the persistent actor has stopped.
      val goOn = signal()
      withRule {
        case (cql, _: BatchStatement)
            if cql.contains("INSERT INTO") && cql.contains("tag_views") && tagNumbers(tag, pid).size == 20 =>
          sendAfter(goOn)
      } {
        val entity = watch(system.actorOf(TestEntity.props(pid)))
        eventually(tagNumbers(tag, pid) should have size 20)
        entity ! PoisonPill
        expectTerminated(entity)
        goOn.complete(())
      }
      // Now the next recovery doesn't look at the first events any more. So it must know how many there are.
      eventually(scannedTo(pid) shouldBe Some(20))
      // It can be more than 20, when the write that had to wait is faster than the news that the persistent actor has
      // stopped. Those events count too then.
      tagProgress(pid, tag).getOrElse(0L) should be >= 20L

      persistTagged(start(pid), Set(tag), "new-1", "new-2")
      currentEventsOfTag(tag) shouldBe (1L to 25L).map(textOf(pid, _)) ++ List("new-1", "new-2")
      tagNumbers(tag, pid) shouldBe numbered(1L to 27L)
    }

    // The write of the progress has not reached the server yet. The tool can't see it.
    "a rebuild write all events, also when old progress arrives late" in {
      val (pid, tag) = (newPid(), newTag())
      val arrive     = signal()
      withRule {
        case (cql, _) if cql.contains("INSERT INTO") && cql.contains("tag_write_progress") => sendAfter(arrive)
      } {
        val entity = start(pid)
        persistTagged(entity, Set(tag), "1", "2", "3")
        stop(entity)
        tool.deleteTagViewForPersistenceIds(Set(pid), tag).futureValue
        tagNumbers(tag, pid) shouldBe Nil
        arrive.complete(())
        expectNoMessage(500.millis)
      }
      tool.rebuildTagViewForPersistenceIds(pid).futureValue
      tagNumbers(tag, pid) shouldBe numbered(1L to 3L)
      currentEventsOfTag(tag) shouldBe List("1", "2", "3")
    }
  }

  "The tag writes of a running persistent actor" must {

    // The actor has stopped right after its start, and started again. The first one still reads the highest sequence number.
    "not be dropped when the recovery of the last one gets its answer later" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "1")
      stop(entity)

      val (answer, isFirst) = (signal(), new AtomicBoolean(true))
      withRule {
        case (cql, statement: BoundStatement)
            if cql.contains("SELECT deleted_to") && statement.getString(0) == pid && isFirst.getAndSet(false) =>
          answerAfter(answer)
      } {
        val second = system.actorOf(TestEntity.props(pid))
        eventually(isFirst.get shouldBe false)
        stop(second)
        val third = system.actorOf(TestEntity.props(pid))
        expectNoMessage(500.millis)
        answer.complete(())
        persistTagged(third, Set(tag), "2", "3")
      }
      tagNumbers(tag, pid) shouldBe numbered(1L to 3L)
      currentEventsOfTag(tag) shouldBe List("1", "2", "3")
    }
  }
}

/** Many persistent actors with the same tag start again. The repair takes longer than they wait for their recovery. */
class RepairInSeveralAttemptsSpec
    extends ScyllaSpec(TagFixtures.Patient + TagFixtures.startingFrom(hoursAgo = 100))
    with DeletedTagViews {

  private val events = 60

  "After Reconciliation.deleteTagViewForPersistenceIds" must {
    "all events be written again, when the persistent actors need several attempts" in {
      val (pids, tag) = (List.fill(40)(newPid()), newTag())
      pids.foreach(writeHourly(_, tag, events))
      tool.deleteTagViewForPersistenceIds(pids.toSet, tag).futureValue
      pids.foreach(tagNumbers(tag, _) shouldBe Nil)

      val node = newSystem("""
        pekko.persistence.scylladb.journal.recovery-event-timeout = 1s
        pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 1s
      """)
      try {
        val entities = pids.map { pid =>
          val restarts = BackoffOpts.onStop(TestEntity.props(pid), "entity", 200.millis, 1.second, randomFactor = 0.2)
          node.actorOf(BackoffSupervisor.props(restarts))
        }
        val probe = TestProbe()(node)
        entities.foreach { entity =>
          probe.awaitAssert(
            {
              entity.tell(TestEntity.GetState, probe.ref)
              probe.expectMsgType[TestEntity.State](500.millis).lastSequenceNr shouldBe events
            },
            1.minute
          )
        }
      } finally shutdown(node, 30.seconds)

      pids.foreach(tagNumbers(tag, _) shouldBe numbered(1L to events.toLong))
      currentEnvelopes(tag).map(e => e.persistenceId -> e.sequenceNr).toSet shouldBe
        pids.flatMap(pid => (1L to events.toLong).map(pid -> _)).toSet
      // The next event goes on after them.
      pids.foreach { pid =>
        val entity = start(pid)
        persistTagged(entity, Set(tag), "new")
        stop(entity)
        tagNumbers(tag, pid) shouldBe numbered(1L to events + 1L)
      }
    }
  }
}
