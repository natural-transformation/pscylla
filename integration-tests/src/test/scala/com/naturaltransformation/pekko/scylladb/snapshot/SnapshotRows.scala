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

package com.naturaltransformation.pekko.scylladb.snapshot

import java.nio.ByteBuffer

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TestEntity}

import org.apache.pekko.actor.{ActorRef, Props}
import org.apache.pekko.persistence.{PersistentActor, Recovery, RecoveryCompleted, SnapshotOffer}
import org.apache.pekko.serialization.{SerializationExtension, Serializers}

/** Access to the rows of the snapshots table, to do what a persistent actor can't do. */
trait SnapshotRows { this: ScyllaSpec =>

  lazy val snapshotTable: String = s"${keyspace}_s.snapshots"

  /** Writes a snapshot with a time of our choice. A persistent actor always uses the current time. */
  def writeSnapshot(pid: String, sequenceNr: Long, timestamp: Long): Unit = {
    val snapshot      = TestEntity.Snapshot(List(s"state-$sequenceNr"))
    val serialization = SerializationExtension(system)
    val serializer    = serialization.findSerializerFor(snapshot)
    cql(
      s"""INSERT INTO $snapshotTable (persistence_id, sequence_nr, timestamp, ser_id, ser_manifest, snapshot_data)
         |VALUES (?, ?, ?, ?, ?, ?)""".stripMargin,
      pid,
      sequenceNr,
      timestamp,
      serializer.identifier,
      Serializers.manifestFor(serializer, snapshot),
      ByteBuffer.wrap(serialization.serialize(snapshot).get)
    )
  }

  /** Sequence number and time of all snapshots that are stored. */
  def snapshotsOf(pid: String): Map[Long, Long] =
    cql(s"SELECT sequence_nr, timestamp FROM $snapshotTable WHERE persistence_id = ?", pid)
      .map(row => row.getLong("sequence_nr") -> row.getLong("timestamp"))
      .toMap
}

/** A persistent actor that has only snapshots, and tells everything that it receives to a listener. */
class SnapshotActor(override val persistenceId: String, override val recovery: Recovery, listener: ActorRef)
    extends PersistentActor {
  import SnapshotActor._

  override def receiveRecover: Receive = {
    case offer: SnapshotOffer => listener ! offer
    case RecoveryCompleted    => listener ! RecoveryCompleted
  }

  override def receiveCommand: Receive = {
    case Save(snapshot)     => saveSnapshot(snapshot)
    case Delete(sequenceNr) => deleteSnapshot(sequenceNr)
    case answer             => listener ! answer
  }
}

object SnapshotActor {
  final case class Save(snapshot: Any)
  final case class Delete(sequenceNr: Long)

  def props(pid: String, listener: ActorRef, recovery: Recovery = Recovery()): Props =
    Props(new SnapshotActor(pid, recovery, listener))
}
