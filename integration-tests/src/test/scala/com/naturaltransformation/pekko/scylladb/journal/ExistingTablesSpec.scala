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

import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.cql.Row
import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.TestEntity
import com.naturaltransformation.pekko.scylladb.TestEntity.State
import com.naturaltransformation.pekko.scylladb.journal.CassandraPlugin.Event

import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.{DeleteSnapshotsSuccess, SnapshotSelectionCriteria}
import org.apache.pekko.serialization.{SerializationExtension, Serializers}
import org.apache.pekko.stream.scaladsl.Sink

/**
 * Tables and rows of Pekko Persistence Cassandra keep working, without any migration.
 *
 * @param createMessages statements for the messages table
 */
abstract class ExistingTables(createMessages: CassandraPlugin => List[String]) extends JournalSuite("""
      pekko.persistence.scylladb {
        journal {
          keyspace-autocreate = off
          tables-autocreate = off
          target-partition-size = 5
        }
        snapshot {
          keyspace-autocreate = off
          tables-autocreate = off
        }
      }
    """) {

  protected val cassandra = new CassandraPlugin(keyspace, targetPartitionSize = 5)

  override protected def beforeAll(): Unit = {
    (cassandra.createKeyspaces ::: createMessages(cassandra) ::: cassandra.createOtherTables).foreach(cql(_))
    super.beforeAll()
  }

  protected def stored(pid: String, sequenceNr: Int, tags: String*): Event =
    Event(pid, sequenceNr.toLong, event(sequenceNr.toLong), tags.toSet)

  /** The content of a row, without what is different for every actor and every event. */
  private def format(row: Row): Map[String, Any] =
    row.getColumnDefinitions.asScala
      .map(_.getName.asInternal)
      .filterNot(Set("persistence_id", "timestamp", "timebucket", "writer_uuid"))
      .map(column => column -> row.getObject(column))
      .toMap

  "Events that Pekko Persistence Cassandra has written" must {

    "be recovered and queried, also together with new events" in {
      val pid = newPid()
      cassandra.write((1 to 4).map(stored(pid, _)))
      cassandra.write((5 to 8).map(stored(pid, _))) // starts in partition 0, but is stored in partition 1
      (9 to 11).foreach(nr => cassandra.write(List(stored(pid, nr))))
      recover(pid) shouldBe allReplayed(11)
      currentEvents(pid) shouldBe events(1 to 11)

      val entity = start(pid)
      persist(entity, events(12 to 14): _*)
      persistAll(entity, events(15 to 18))
      stop(entity)
      recover(pid) shouldBe allReplayed(18)
      currentEvents(pid) shouldBe events(1 to 18)
      partitionsOf(pid) shouldBe Map(0L -> (1L to 4L), 1L -> (5L to 10L), 2L -> (11L to 14L), 3L -> (15L to 18L))
    }

    "be in the same format as new events, so that it is possible to go back" in {
      val (theirs, ours) = (newPid(), newPid())
      cassandra.write(List(stored(theirs, 1, "blue", "green")))
      cassandra.write(List(stored(theirs, 2)))
      val entity = start(ours)
      persist(entity, Tagged(event(1), Set("blue", "green")), event(2))
      stop(entity)

      rowsOf(ours) should have size 2
      rowsOf(ours).map(format) shouldBe rowsOf(theirs).map(format)
      (rowsOf(ours) ::: rowsOf(theirs)).foreach { row =>
        val hour      = 3600 * 1000L
        val startTime = Uuids.unixTimestamp(row.getUuid("timestamp")) / hour * hour
        row.getString("timebucket") shouldBe startTime.toString
      }
    }

    "be found by queries for persistence ids" in {
      val (theirs, ours) = (newPid(), newPid())
      cassandra.write(List(stored(theirs, 1)))
      val entity = start(ours)
      persist(entity, event(1))
      stop(entity)
      queries.currentPersistenceIds().runWith(Sink.seq).futureValue should contain allOf (theirs, ours)
    }

    "be found by tag, also when the plugin had no time to write the tags" in {
      val pid  = newPid()
      val tag  = newTag()
      val four = (1 to 4).map(stored(pid, _, tag))
      cassandra.write(four)
      cassandra.writeTag(tag, 1, four(0))
      cassandra.writeTag(tag, 2, four(1))
      eventually(currentEventsOfTag(tag) shouldBe events(1 to 2))

      // The recovery finds the other two.
      val entity = start(pid)
      persist(entity, Tagged(event(5), Set(tag)))
      stop(entity)
      eventually(currentEventsOfTag(tag) shouldBe events(1 to 5))
    }

    "not be recovered when they have been deleted" in {
      val pid = newPid()
      cassandra.write((1 to 12).map(stored(pid, _)).drop(7))
      cassandra.writeDeletedTo(pid, 7)
      recover(pid) shouldBe State(events(8 to 12), replayed = 5, lastSequenceNr = 12)

      val allDeleted = newPid()
      cassandra.writeDeletedTo(allDeleted, 12)
      val entity = start(allDeleted)
      stateOf(entity) shouldBe State(Nil, replayed = 0, lastSequenceNr = 12)
      persist(entity, event(13))
      stop(entity)
      recover(allDeleted) shouldBe State(List(event(13)), replayed = 1, lastSequenceNr = 13)
    }
  }

  "Snapshots that Pekko Persistence Cassandra has written" must {

    "be the start of a recovery, and be replaced by new snapshots" in {
      val pid = newPid()
      cassandra.write((1 to 5).map(stored(pid, _)))
      val snapshot   = TestEntity.Snapshot(events(1 to 3))
      val serializer = SerializationExtension(system).findSerializerFor(snapshot)
      cassandra.writeSnapshot(
        pid,
        3,
        serializer.identifier,
        Serializers.manifestFor(serializer, snapshot),
        serializer.toBinary(snapshot)
      )
      recover(pid) shouldBe State(events(1 to 5), replayed = 2, lastSequenceNr = 5)

      val entity = start(pid)
      persist(entity, event(6))
      takeSnapshot(entity)
      persist(entity, event(7))
      recover(pid) shouldBe State(events(1 to 7), replayed = 1, lastSequenceNr = 7)

      entity ! TestEntity.DeleteSnapshots(SnapshotSelectionCriteria(maxSequenceNr = 5))
      expectMsgType[DeleteSnapshotsSuccess]
      stop(entity)
      cql(s"SELECT sequence_nr FROM ${keyspace}_s.snapshots WHERE persistence_id = ?", pid)
        .map(_.getLong("sequence_nr")) shouldBe List(6L)
    }
  }
}

/** Tables that version 2.0 has created, or that were created with the statements in its documentation. */
class ExistingTablesSpec extends ExistingTables(cassandra => List(cassandra.createMessages))

/** Tables that are older than version 1.0. They have more columns, and another primary key. */
class ExistingMigratedTablesSpec extends ExistingTables(_.createMigratedMessages) {

  /** Old versions marked a partition as used when they began to write to it. The mark is not removed with the events. */
  private def markUsed(pid: String, partition: Long): Unit =
    cql(s"INSERT INTO $keyspace.messages (persistence_id, partition_nr, used) VALUES (?, ?, true)", pid, partition)

  "Partitions with only the old static column" must {

    "count as empty" in {
      val pid = newPid()
      (0L to 2L).foreach(markUsed(pid, _))
      cassandra.writeDeletedTo(pid, 12)
      val entity = start(pid)
      stateOf(entity) shouldBe State(Nil, replayed = 0, lastSequenceNr = 12)
      persist(entity, event(13))
      stop(entity)
      recover(pid) shouldBe State(List(event(13)), replayed = 1, lastSequenceNr = 13)
      currentEvents(pid) shouldBe List(event(13))
    }

    "not hide events before and after them" in {
      val pid = newPid()
      (0L to 1L).foreach(markUsed(pid, _))
      cassandra.write((1 to 5).map(stored(pid, _)))
      recover(pid) shouldBe allReplayed(5)

      cassandra.write((6 to 11).map(stored(pid, _))) // leaves partition 1 empty
      recover(pid) shouldBe allReplayed(11)
      currentEvents(pid) shouldBe events(1 to 11)
    }
  }
}
