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

import com.datastax.oss.driver.api.core.context.DriverContext
import com.datastax.oss.driver.api.core.time.TimestampGenerator
import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.TestEntity.State
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, StoredRows, TagFixtures, TestEntity}

import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.persistence.DeleteMessagesSuccess

/** The timestamps of writes on a node whose clock is ahead. The driver takes them from the clock. */
class ClockAhead(context: DriverContext) extends TimestampGenerator {
  private var last = 0L

  override def next(): Long = synchronized {
    last = math.max(last + 1, ClockAhead.now())
    last
  }
  override def close(): Unit = ()
}

object ClockAhead {

  /** What the clock says, in microseconds. */
  def now(): Long = (System.currentTimeMillis() + 4000) * 1000

  val config: String = s"""
    datastax-java-driver.advanced.timestamp-generator.class = "${classOf[ClockAhead].getName}"
    pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 1h
  """
}

/**
 * A persistent actor moves from a node with a clock that is 4 seconds ahead to one with the right time. ScyllaDB keeps the
 * value with the highest timestamp. So what the second node writes would lose against older values.
 */
class ClockDifferenceSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb {
        events-by-tag.scanning-flush-interval = 1s
        query.events-by-persistence-id-gap-timeout = 5s
      }
    """)
    with StoredRows
    with TagFixtures {

  private def withNodeAhead(test: ActorSystem => Unit): Unit = {
    val ahead = newReadySystem(ClockAhead.config)
    try test(ahead)
    finally shutdown(ahead)
  }

  private def deleteTo(entity: ActorRef, sequenceNr: Long): Unit = {
    entity ! TestEntity.DeleteTo(sequenceNr)
    expectMsg(DeleteMessagesSuccess(sequenceNr))
  }

  // The plugin takes some timestamps from the clock of the JVM, which is the same one for both nodes here. So these two
  // write the row once more, with the time that it has when the clock is ahead.

  private def markWrittenAhead(pid: String): Unit =
    cql(
      s"INSERT INTO $keyspace.metadata (persistence_id, deleted_to) VALUES (?, ?) USING TIMESTAMP ?",
      pid,
      deletedTo(pid).get,
      ClockAhead.now()
    )

  private def progressWrittenAhead(pid: String, tag: String): Unit =
    writeProgress(pid, tag, tagViewRows(tag, pid).last.sequenceNr, ClockAhead.now())

  /** Saves that everything has been written up to this event. */
  private def writeProgress(pid: String, tag: String, sequenceNr: Long, timestamp: Long): Unit = {
    val last = tagViewRows(tag, pid).find(_.sequenceNr == sequenceNr).get
    cql(
      s"""INSERT INTO $keyspace.tag_write_progress (persistence_id, tag, sequence_nr, tag_pid_sequence_nr, offset)
         |VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?""".stripMargin,
      pid,
      tag,
      last.sequenceNr,
      last.tagPidSequenceNr,
      last.offset,
      timestamp
    )
  }

  /** The timestamp of the progress, in microseconds. */
  private def progressTime(pid: String, tag: String): Long =
    cql(
      s"SELECT WRITETIME(sequence_nr) AS written FROM $keyspace.tag_write_progress WHERE persistence_id = ? AND tag = ?",
      pid,
      tag
    ).head.getLong("written")

  "A persistent actor that moves to a node with a clock that is behind" must {

    "still recover after both nodes have deleted events" in withNodeAhead { ahead =>
      val pid   = newPid()
      val first = start(pid, in = ahead)
      persist(first, tagged(1, 10): _*)
      deleteTo(first, 5)
      persist(first, tagged(11, 12): _*)
      stop(first)
      markWrittenAhead(pid)

      val second = start(pid)
      persist(second, tagged(13, 15): _*)
      deleteTo(second, 14)
      persist(second, tagged(16, 16): _*)
      stop(second)

      deletedTo(pid) shouldBe Some(14)
      recover(pid) shouldBe State(List("e-15", "e-16"), replayed = 2, lastSequenceNr = 16)
      currentEvents(pid) shouldBe List("e-15", "e-16")
    }

    "still recover from its snapshot after both nodes have deleted events" in withNodeAhead { ahead =>
      val pid   = newPid()
      val first = start(pid, in = ahead)
      persist(first, tagged(1, 5): _*)
      takeSnapshot(first)
      deleteTo(first, 5)
      persist(first, tagged(6, 7): _*)
      stop(first)
      markWrittenAhead(pid)

      val second = start(pid)
      persist(second, tagged(8, 10): _*)
      takeSnapshot(second)
      deleteTo(second, 10)
      persist(second, tagged(11, 11): _*)
      stop(second)
      recover(pid) shouldBe State(tagged(1, 11).toList, replayed = 1, lastSequenceNr = 11)
    }

    "not use numbers within a tag again" in withNodeAhead { ahead =>
      val (pid, tag) = (newPid(), newTag())
      val first      = start(pid, in = ahead)
      persist(first, tagged(1, 7, tag): _*)
      stop(first)
      awaitTagProgress(pid, tag, 7)
      progressWrittenAhead(pid, tag)

      val second = start(pid)
      persist(second, tagged(8, 10, tag): _*)
      stop(second)
      // From now on a recovery relies on the progress, and doesn't look at these events again.
      eventually(scannedTo(pid) shouldBe Some(10))

      val third = start(pid)
      persist(third, tagged(11, 12, tag): _*)
      stop(third)
      tagNumbers(tag, pid) shouldBe numbered(1L to 12L)
      currentEventsOfTag(tag) shouldBe (1 to 12).map(nr => s"e-$nr")
    }

    "keep its progress within a tag when a write of the first node arrives late" in withNodeAhead { ahead =>
      val (pid, tag) = (newPid(), newTag())
      val first      = start(pid, in = ahead)
      persist(first, tagged(1, 3, tag): _*)
      stop(first)
      awaitTagProgress(pid, tag, 3)
      // All nodes use the time of the event, and none of them its own clock.
      val time = progressTime(pid, tag)
      time / 1000 shouldBe Uuids.unixTimestamp(tagViewRows(tag, pid).last.offset)

      val second = start(pid)
      persist(second, tagged(4, 5, tag): _*)
      stop(second)
      awaitTagProgress(pid, tag, 5)
      writeProgress(pid, tag, sequenceNr = 3, time)

      awaitTagProgress(pid, tag, 5)
      progressTime(pid, tag) should be > time
      persist(start(pid), tagged(6, 6, tag): _*)
      tagNumbers(tag, pid) shouldBe numbered(1L to 6L)
    }
  }
}
