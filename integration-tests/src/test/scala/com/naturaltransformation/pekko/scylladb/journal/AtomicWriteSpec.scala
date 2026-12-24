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

import com.naturaltransformation.pekko.scylladb.TestEntity
import com.naturaltransformation.pekko.scylladb.TestEntity.State
import com.naturaltransformation.pekko.scylladb.journal.ObservedEntity.PersistFailed

import org.apache.pekko.actor.ActorRef
import org.apache.pekko.testkit.TestProbe

/**
 * All events of a `persistAll` are written to one partition, because only then the write is atomic. It is the partition
 * of the last event. Replays look for an event in its own partition and in the next one, so a write can't span three.
 */
class AtomicWriteSpec extends JournalSuite(JournalSuite.withoutTags + """
      pekko.persistence.scylladb.journal {
        target-partition-size = 3
        max-message-batch-size = 2
      }
    """) {

  private val partitionSize = 3

  private def partitionOf(sequenceNr: Int): Int = (sequenceNr - 1) / partitionSize

  private def isSupported(before: Int, size: Int): Boolean =
    partitionOf(before + size) - partitionOf(before + 1) <= 1

  /** Persists events one by one, and stops. */
  private def persisted(count: Int): String = {
    val pid    = newPid()
    val entity = start(pid)
    persist(entity, events(1 to count): _*)
    stop(entity)
    pid
  }

  private def startObserved(pid: String): (ActorRef, TestProbe) = {
    val observer = TestProbe()
    val entity   = system.actorOf(ObservedEntity.props(pid, observer.ref))
    stateOf(entity)
    (entity, observer)
  }

  /** The journal refuses this write. The actor stops then, as with any other failure. */
  private def refuse(entity: ActorRef, observer: TestProbe, refused: Seq[String]): PersistFailed = {
    watch(entity)
    entity ! TestEntity.PersistAll(refused)
    val failure = observer.expectMsgType[PersistFailed](30.seconds)
    expectTerminated(entity, 30.seconds)
    failure
  }

  private val supported = for {
    before <- 0 to partitionSize
    size   <- 1 to 2 * partitionSize
    if isSupported(before, size)
  } yield (before, size)

  private val unsupported = for {
    before <- 0 to partitionSize
    size   <- 1 to 2 * partitionSize + 1
    if !isSupported(before, size)
  } yield (before, size)

  "An atomic write" must {

    "be stored in one partition and be replayed, for every size that spans at most two partitions" in {
      supported should contain allOf ((0, 3), (1, 3), (2, 3), (3, 3)) // a full partition fits at every position
      supported.foreach { case (before, size) =>
        withClue(s"$size events after $before others: ") {
          val pid    = newPid()
          val entity = start(pid)
          persist(entity, events(1 to before): _*)
          persistAll(entity, events(before + 1 to before + size))
          // Something has to come after it, to see that a replay finds the way out of a partition that was skipped.
          persist(entity, event(before + size + 1L))
          stop(entity)

          val written = (before + 1 to before + size).map(_.toLong)
          partitionsOf(pid)(partitionOf(before + size).toLong) should contain allElementsOf written
          recover(pid) shouldBe allReplayed(before + size + 1)
          currentEvents(pid) shouldBe events(1 to before + size + 1)
        }
      }
    }

    "be refused when it spans three partitions, and not leave anything behind" in {
      unsupported should not be empty
      unsupported.foreach { case (before, size) =>
        withClue(s"$size events after $before others: ") {
          val pid                = persisted(before)
          val (entity, observer) = startObserved(pid)
          val failure            = refuse(entity, observer, events(before + 1 to before + size))
          failure.sequenceNr shouldBe before + 1
          failure.cause.getMessage should include("span 3 partitions")

          rowsOf(pid).map(_.getLong("sequence_nr")) shouldBe (1 to before)
          recover(pid) shouldBe allReplayed(before)
        }
      }
    }

    "not harm the journal when it is refused" in {
      val pid                = persisted(2)
      val (entity, observer) = startObserved(pid)
      val other              = start(newPid())
      refuse(entity, observer, List.fill(10)("refused"))

      // The next incarnation goes on without a gap, and may even write the same events in smaller portions.
      val next = start(pid)
      persistAll(next, events(3 to 5))
      persistAll(next, events(6 to 8))
      stop(next)
      recover(pid) shouldBe allReplayed(8)

      persist(other, event(1))
      stateOf(other).lastSequenceNr shouldBe 1
    }

    "not take back the writes before it in the same batch when it is refused" in {
      val pid                = newPid()
      val (entity, observer) = startObserved(pid)
      watch(entity)
      // The first write is in progress when the others arrive. They wait, and then go to the journal together.
      entity ! TestEntity.PersistAsync(events(1 to 1))
      entity ! TestEntity.PersistAsync(events(2 to 4))
      entity ! TestEntity.PersistAll(events(5 to 11))
      expectMsg(TestEntity.Persisted)
      observer.expectMsgType[PersistFailed](30.seconds)
      expectTerminated(entity, 30.seconds)

      // Events are written in order. So there is no gap, whatever has been stored.
      val state = recover(pid)
      state shouldBe allReplayed(4)
      val next = start(pid)
      persist(next, event(5))
      stop(next)
      recover(pid) shouldBe State(events(1 to 5), replayed = 5, lastSequenceNr = 5)
    }

    "not be split when it has more events than a batch" in {
      val pid    = newPid()
      val entity = start(pid)
      // max-message-batch-size is 2. All 6 rows are in one partition, so it was one batch.
      persistAll(entity, events(1 to 6))
      stop(entity)
      partitionsOf(pid) shouldBe Map(1L -> (1L to 6L))
      recover(pid) shouldBe allReplayed(6)
    }
  }
}
