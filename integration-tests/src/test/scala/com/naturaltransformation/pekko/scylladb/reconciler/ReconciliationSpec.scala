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

package com.naturaltransformation.pekko.scylladb.reconciler

import java.time.format.DateTimeFormatter
import java.time.{LocalDateTime, ZoneOffset}

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, StoredRows, TestEntity}

import org.apache.pekko.persistence.DeleteMessagesSuccess
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.stream.scaladsl.Sink

object ReconciliationSpec {
  private val firstTimeBucket =
    LocalDateTime.now(ZoneOffset.UTC).minusHours(5).format(DateTimeFormatter.ofPattern("yyyyMMdd'T'HH:mm"))

  val config: String = s"""
    pekko.persistence.scylladb.events-by-tag {
      first-time-bucket = "$firstTimeBucket"
      # The journal writes tag_scanning some time after the events. That must not happen after a delete here.
      scanning-flush-interval = 1h
    }
  """
}

/** Repairing the tag_views table: deleting the events of a persistence id, and writing them again. */
class ReconciliationSpec extends ScyllaSpec(ReconciliationSpec.config) with StoredRows {

  private lazy val reconciliation = new Reconciliation(system)

  private def newEntity(events: Seq[Any]): String = {
    val pid = newPid()
    withEntity(pid) { entity =>
      entity ! TestEntity.PersistAsync(events)
      expectMsg(TestEntity.Persisted)
    }
    val lastSequenceNrs = events.zipWithIndex.flatMap {
      case (Tagged(_, tags), index) => tags.map(_ -> (index + 1L))
      case _                        => Nil
    }.toMap
    lastSequenceNrs.foreach { case (tag, sequenceNr) => awaitTagProgress(pid, tag, sequenceNr) }
    pid
  }

  /** What taggedEvents returns when each of n events has the tag. */
  private def numbered(n: Int): Seq[(Int, Int)] = (1 to n).map(i => i -> i)

  private def tagsOf(pid: String): Set[String] = reconciliation.tagsForPersistenceId(pid).futureValue

  private def delete(pid: String, tags: String*): Unit =
    tags.foreach { tag =>
      reconciliation.deleteTagViewForPersistenceIds(Set(pid), tag).futureValue
      taggedEvents(pid, tag) shouldBe Nil
    }

  private def rebuild(pid: String): Unit = reconciliation.rebuildTagViewForPersistenceIds(pid).futureValue

  "deleteTagViewForPersistenceIds" must {

    "delete the events of the given persistence ids from the given tag, and no others" in {
      val (tag, otherTag) = (newTag(), newTag())
      val pids            = List.fill(2)(newEntity(tagged(1, 3, tag, otherTag)))
      val otherPid        = newEntity(tagged(1, 3, tag, otherTag))

      reconciliation.deleteTagViewForPersistenceIds(pids.toSet, tag).futureValue

      pids.foreach { pid =>
        taggedEvents(pid, tag) shouldBe Nil
        taggedEvents(pid, otherTag) shouldBe numbered(3)
        tagsOf(pid) shouldBe Set(otherTag)
        storedSequenceNrs(pid) shouldBe (1 to 3)
      }
      taggedEvents(otherPid, tag) shouldBe numbered(3)
      currentEventsOfTag(tag) shouldBe List("e-1", "e-2", "e-3")
    }

    "find events in all time buckets, and with wrong numbers" in {
      // Two nodes have used the persistence id at the same time, for example.
      val (pid, tag) = (newPid(), newTag())
      val hour       = 3600000L
      List(4L -> 1L, 3L -> 2L, 1L -> 2L, 0L -> 7L).foreach { case (hoursAgo, tagPidSequenceNr) =>
        val time = System.currentTimeMillis() - hoursAgo * hour
        cql(
          s"""INSERT INTO $keyspace.tag_views
             |(tag_name, timebucket, timestamp, persistence_id, tag_pid_sequence_nr) VALUES (?, ?, ?, ?, ?)""".stripMargin,
          tag,
          time / hour * hour,
          Uuids.startOf(time),
          pid,
          tagPidSequenceNr
        )
      }
      delete(pid, tag)
    }

    "be undone when the persistent actor starts again" in {
      val tag = newTag()
      val pid = newEntity(tagged(1, 3, tag))
      delete(pid, tag)
      withEntity(pid)(persist(_, tagged(4, 4, tag): _*))
      taggedEvents(pid, tag) shouldBe numbered(4)
      currentEventsOfTag(tag) shouldBe List("e-1", "e-2", "e-3", "e-4")
    }

    "accept unknown persistence ids and tags" in {
      reconciliation.deleteTagViewForPersistenceIds(Set(newPid()), newTag()).futureValue
      reconciliation.deleteTagViewForPersistenceIds(Set.empty, newTag()).futureValue
    }

    "accept many persistence ids at once" in {
      // The driver refuses more than 1024 requests at the same time on a connection.
      val pids = (1 to 5000).map(n => s"unknown-$n").toSet
      reconciliation.deleteTagViewForPersistenceIds(pids, newTag()).futureValue
    }
  }

  "rebuildTagViewForPersistenceIds" must {

    "have written all events when it completes" in {
      val tag    = newTag()
      val events = 1200 // more than it reads at once
      val pid    = newEntity(tagged(1, events, tag))
      delete(pid, tag)

      rebuild(pid)
      taggedEvents(pid, tag) shouldBe numbered(events)

      // The persistent actor goes on with the right number.
      withEntity(pid)(persist(_, tagged(events + 1, events + 1, tag): _*))
      taggedEvents(pid, tag) shouldBe numbered(events + 1)
      currentEventsOfTag(tag) shouldBe (1 to events + 1).map(n => s"e-$n")
    }

    "number the events of each tag without gaps" in {
      val (all, even) = (newTag(), newTag())
      val pid         = newEntity((1 to 6).flatMap(n => if (n % 2 == 0) tagged(n, n, all, even) else tagged(n, n, all)))
      delete(pid, all, even)

      rebuild(pid)
      taggedEvents(pid, all) shouldBe numbered(6)
      taggedEvents(pid, even) shouldBe List(2 -> 1, 4 -> 2, 6 -> 3)
      currentEventsOfTag(even) shouldBe List("e-2", "e-4", "e-6")
    }

    "write only one tag when only that one has been deleted" in {
      val (kept, deleted) = (newTag(), newTag())
      val pid             = newEntity(tagged(1, 5, kept, deleted))
      delete(pid, deleted)
      rebuild(pid)
      taggedEvents(pid, kept) shouldBe numbered(5)
      taggedEvents(pid, deleted) shouldBe numbered(5)
    }

    "not write events that have been deleted from the journal" in {
      val tag = newTag()
      val pid = newEntity(tagged(1, 5, tag))
      withEntity(pid) { entity =>
        entity ! TestEntity.DeleteTo(2)
        expectMsgType[DeleteMessagesSuccess]
      }
      delete(pid, tag)
      rebuild(pid)
      taggedEvents(pid, tag) shouldBe List(3 -> 1, 4 -> 2, 5 -> 3)
    }

    "change nothing when nothing is missing" in {
      val pid    = newEntity(tagged(1, 5, newTag()))
      val before = stored(pid)
      rebuild(pid)
      stored(pid) shouldBe before
    }

    "accept a persistence id without tags, or without events" in {
      rebuild(newEntity(tagged(1, 3)))
      rebuild(newPid())
    }
  }

  "tagsForPersistenceId and allTags" must {

    "return every tag once" in {
      val (tag1, tag2, tag3) = (newTag(), newTag(), newTag())
      val pid1               = newEntity(tagged(1, 3, tag1, tag2))
      val pid2               = newEntity(tagged(1, 3, tag2, tag3))
      tagsOf(pid1) shouldBe Set(tag1, tag2)
      tagsOf(pid2) shouldBe Set(tag2, tag3)
      tagsOf(newPid()) shouldBe empty

      val all = reconciliation.allTags().runWith(Sink.seq).futureValue
      all should contain allOf (tag1, tag2, tag3)
      all.distinct shouldBe all
    }
  }
}
