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

import com.naturaltransformation.pekko.scylladb.ScyllaSpec

import org.apache.pekko.persistence.journal.Tagged

/**
 * A write can arrive long after it has failed for the persistent actor, for example when a node of ScyllaDB hangs and
 * goes on later. By then the persistent actor has started again, and has used the sequence number for another event.
 *
 * So there are two events with the same sequence number. The replay filter of Pekko drops the one of the old writer. But
 * it can only do that when it gets both of them.
 */
class LateWriteSpec
    extends ScyllaSpec("""
      # Pekko replays events in batches. A late write must not push other events out of a batch.
      pekko.persistence.scylladb.journal.replay-batch-size = 10
    """) {

  /** Takes an event out of the journal, as if its write was still on its way. Call the result to let it arrive. */
  private def delay(pid: String, sequenceNr: Long): () => Unit = {
    val key = s"persistence_id = '$pid' AND partition_nr = 0 AND sequence_nr = $sequenceNr"
    val row = cql(s"SELECT JSON * FROM $keyspace.messages WHERE $key").head.getString(0)
    cql(s"DELETE FROM $keyspace.messages WHERE $key")
    () => cql(s"INSERT INTO $keyspace.messages JSON ?", row)
  }

  /** The last one of the `before` events is late. It arrives after the `after` events have been written. */
  private def writeWithLateEvent(before: Seq[Any], after: Seq[Any]): String = {
    val pid   = newPid()
    val first = start(pid)
    persist(first, before: _*)
    stop(first)
    val arrive = delay(pid, sequenceNr = before.size)

    val second = start(pid)
    stateOf(second).lastSequenceNr shouldBe before.size - 1
    persist(second, after: _*)
    stop(second)

    arrive()
    pid
  }

  private def events(from: Int, to: Int): Seq[String] = (from to to).map(n => s"e-$n")

  /** Forgets that the events of a persistence id have been written for the tag. The next recovery writes them again. */
  private def forgetTagWrites(pid: String, tag: String): Unit = {
    cql(s"DELETE FROM $keyspace.tag_write_progress WHERE persistence_id = '$pid'")
    cql(s"DELETE FROM $keyspace.tag_scanning WHERE persistence_id = '$pid'")
    cql(s"SELECT DISTINCT tag_name, timebucket FROM $keyspace.tag_views")
      .filter(_.getString("tag_name") == tag)
      .foreach { row =>
        cql(s"DELETE FROM $keyspace.tag_views WHERE tag_name = '$tag' AND timebucket = ${row.getLong("timebucket")}")
      }
  }

  "A write that arrives late" must {

    "not replace the last event" in {
      val pid = writeWithLateEvent(before = List("a", "b", "late"), after = List("c"))
      recover(pid).events shouldBe List("a", "b", "c")
    }

    "not replace the only event" in {
      val pid = writeWithLateEvent(before = List("late"), after = List("a"))
      recover(pid).events shouldBe List("a")
    }

    "not hide the last event of a batch" in {
      val pid = writeWithLateEvent(before = events(1, 2) :+ "late", after = events(3, 25))
      recover(pid).events shouldBe events(1, 25)
    }

    "not replace the last event of a batch" in {
      val pid = writeWithLateEvent(before = events(1, 9) :+ "late", after = events(10, 25))
      recover(pid).events shouldBe events(1, 25)
    }

    "not get into the events of a tag when the recovery writes the missing ones" in {
      val tag                                 = newTag()
      def tagged(names: String*): Seq[Tagged] = names.map(Tagged(_, Set(tag)))

      val atTheEnd = writeWithLateEvent(before = tagged("a", "late"), after = tagged("b"))
      forgetTagWrites(atTheEnd, tag)
      recover(atTheEnd).events shouldBe List("a", "b")
      eventually(currentEventsOfTag(tag) shouldBe List("a", "b"))

      val before = writeWithLateEvent(before = tagged("c", "late"), after = tagged("d", "e"))
      forgetTagWrites(before, tag)
      recover(before).events shouldBe List("c", "d", "e")
      eventually(currentEventsOfTag(tag) shouldBe List("c", "d", "e"))
    }
  }
}
