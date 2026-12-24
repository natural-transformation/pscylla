/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file was part of the Apache Pekko project, which was derived from Akka.
 * It has been changed for ScyllaDB by the pekko-scylladb project, which is
 * not affiliated with the Apache Software Foundation.
 */

/*
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pekko.scylladb.journal

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID

import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.cql.{BatchStatement, BatchType, BoundStatement, PreparedStatement}
import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.ScyllaDb
import com.naturaltransformation.pekko.scylladb.journal.CassandraPlugin._

/**
 * Creates tables and writes rows in exactly the same way as Apache Pekko Persistence Cassandra 2.0.
 *
 * The statements are copied from there. They are not those of this library on purpose, so don't replace them.
 *
 * @param keyspace of the journal. The snapshots are in the one with the suffix `_s`.
 */
final class CassandraPlugin(keyspace: String, targetPartitionSize: Long) {

  private val snapshotKeyspace = s"${keyspace}_s"

  private val compaction =
    """{
      |    'class' : 'SizeTieredCompactionStrategy',
      |    'enabled' : true,
      |    'tombstone_compaction_interval' : 86400,
      |    'tombstone_threshold' : 0.2,
      |    'unchecked_tombstone_compaction' : false,
      |    'bucket_high' : 1.5,
      |    'bucket_low' : 0.5,
      |    'max_threshold' : 32,
      |    'min_threshold' : 4,
      |    'min_sstable_size' : 50
      |    }""".stripMargin

  def createKeyspaces: List[String] = List(keyspace, snapshotKeyspace).map { name =>
    s"CREATE KEYSPACE IF NOT EXISTS $name WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', 'datacenter1':1 }"
  }

  def createMessages: String =
    s"""
       |CREATE TABLE IF NOT EXISTS $keyspace.messages (
       |  persistence_id text,
       |  partition_nr bigint,
       |  sequence_nr bigint,
       |  timestamp timeuuid,
       |  timebucket text,
       |  writer_uuid text,
       |  ser_id int,
       |  ser_manifest text,
       |  event_manifest text,
       |  event blob,
       |  meta_ser_id int,
       |  meta_ser_manifest text,
       |  meta blob,
       |  tags set<text>,
       |  PRIMARY KEY ((persistence_id, partition_nr), sequence_nr, timestamp))
       |  WITH gc_grace_seconds =864000
       |  AND compaction = $compaction
    """.stripMargin.trim

  /** The messages table of versions before 1.0, after the migration to 1.0. That leaves the old columns. */
  def createMigratedMessages: List[String] = List(
    s"""
       | CREATE TABLE $keyspace.messages(
       | used boolean static,
       | persistence_id text,
       | partition_nr bigint,
       | sequence_nr bigint,
       | timestamp timeuuid,
       | timebucket text,
       | writer_uuid text,
       | ser_id int,
       | ser_manifest text,
       | event_manifest text,
       | event blob,
       | meta_ser_id int,
       | meta_ser_manifest text,
       | meta blob,
       | tag1 text,
       | tag2 text,
       | tag3 text,
       | message blob,
       | PRIMARY KEY((persistence_id, partition_nr), sequence_nr, timestamp, timebucket))
    """.stripMargin,
    s"ALTER TABLE $keyspace.messages ADD tags set<text>"
  )

  def createOtherTables: List[String] = List(
    s"""
       |CREATE TABLE IF NOT EXISTS $keyspace.tag_views (
       |  tag_name text,
       |  persistence_id text,
       |  sequence_nr bigint,
       |  timebucket bigint,
       |  timestamp timeuuid,
       |  tag_pid_sequence_nr bigint,
       |  writer_uuid text,
       |  ser_id int,
       |  ser_manifest text,
       |  event_manifest text,
       |  event blob,
       |  meta_ser_id int,
       |  meta_ser_manifest text,
       |  meta blob,
       |  PRIMARY KEY ((tag_name, timebucket), timestamp, persistence_id, tag_pid_sequence_nr))
       |  WITH gc_grace_seconds =864000
       |  AND compaction = $compaction
    """.stripMargin.trim,
    s"""
       |CREATE TABLE IF NOT EXISTS $keyspace.tag_write_progress(
       |  persistence_id text,
       |  tag text,
       |  sequence_nr bigint,
       |  tag_pid_sequence_nr bigint,
       |  offset timeuuid,
       |  PRIMARY KEY (persistence_id, tag))
     """.stripMargin.trim,
    s"""
       |CREATE TABLE IF NOT EXISTS $keyspace.tag_scanning(
       |  persistence_id text,
       |  sequence_nr bigint,
       |  PRIMARY KEY (persistence_id))
     """.stripMargin.trim,
    s"""
       |CREATE TABLE IF NOT EXISTS $keyspace.metadata(
       |  persistence_id text PRIMARY KEY,
       |  deleted_to bigint,
       |  properties map<text,text>)
    """.stripMargin.trim,
    s"""
       |CREATE TABLE IF NOT EXISTS $keyspace.all_persistence_ids(
       |  persistence_id text PRIMARY KEY)
    """.stripMargin.trim,
    s"""
       |CREATE TABLE IF NOT EXISTS $snapshotKeyspace.snapshots (
       |  persistence_id text,
       |  sequence_nr bigint,
       |  timestamp bigint,
       |  ser_id int,
       |  ser_manifest text,
       |  snapshot_data blob,
       |  snapshot blob,
       |  meta_ser_id int,
       |  meta_ser_manifest text,
       |  meta blob,
       |  PRIMARY KEY (persistence_id, sequence_nr))
       |  WITH CLUSTERING ORDER BY (sequence_nr DESC) AND gc_grace_seconds =864000
       |  AND compaction = $compaction
    """.stripMargin.trim
  )

  private lazy val writeMessage = prepare(s"""
      INSERT INTO $keyspace.messages (persistence_id, partition_nr, sequence_nr, timestamp, timebucket, writer_uuid, ser_id, ser_manifest, event_manifest, event,
        tags)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?,  ?)
    """)

  private lazy val writeTags = prepare(s"""
       INSERT INTO $keyspace.tag_views(
        tag_name,
        timebucket,
        timestamp,
        tag_pid_sequence_nr,
        event,
        event_manifest,
        persistence_id,
        sequence_nr,
        ser_id,
        ser_manifest,
        writer_uuid
        ) VALUES (?,?,?,?,?,?,?,?,?,?,
        ?)
     """)

  private lazy val writeTagProgress = prepare(s"""
       INSERT INTO $keyspace.tag_write_progress(
        persistence_id,
        tag,
        sequence_nr,
        tag_pid_sequence_nr,
        offset) VALUES (?, ?, ?, ?, ?)
     """)

  private lazy val insertIntoAllPersistenceIds = prepare(s"""
      INSERT INTO $keyspace.all_persistence_ids (persistence_id)
      VALUES ( ? )
    """)

  private lazy val insertDeletedTo = prepare(s"""
      INSERT INTO $keyspace.metadata (persistence_id, deleted_to)
      VALUES ( ?, ? )
    """)

  private lazy val writeSnapshot = prepare(s"""
      INSERT INTO $snapshotKeyspace.snapshots (persistence_id, sequence_nr, timestamp, ser_manifest, ser_id, snapshot_data
      )
      VALUES (?, ?, ?, ?, ?, ? )
    """)

  /** One write of the journal. All rows are in the partition of the last sequence number. */
  def write(events: Seq[Event]): Unit = {
    if (events.head.sequenceNr == 1L) execute(insertIntoAllPersistenceIds.bind(events.head.pid))
    val partition = (events.last.sequenceNr - 1L) / targetPartitionSize
    val rows      = events.map { event =>
      writeMessage
        .bind()
        .setString("persistence_id", event.pid)
        .setLong("partition_nr", partition)
        .setLong("sequence_nr", event.sequenceNr)
        .setUuid("timestamp", event.time)
        .setString("timebucket", event.timeBucket.toString)
        .setString("writer_uuid", event.writer)
        .setInt("ser_id", StringSerializerId)
        .setString("ser_manifest", "")
        .setString("event_manifest", "")
        .setByteBuffer("event", event.bytes)
        .setSet("tags", event.tags.asJava, classOf[String])
    }
    ScyllaDb.session.execute(BatchStatement.newInstance(BatchType.UNLOGGED).addAll(rows.asJava))
  }

  /** Writes a tagged event for queries by tag. The plugin does this after it has written the event itself. */
  def writeTag(tag: String, tagPidSequenceNr: Long, event: Event): Unit = {
    execute(
      writeTags.bind(
        tag,
        Long.box(event.timeBucket),
        event.time,
        Long.box(tagPidSequenceNr),
        event.bytes,
        "",
        event.pid,
        Long.box(event.sequenceNr),
        Int.box(StringSerializerId),
        "",
        event.writer
      )
    )
    execute(
      writeTagProgress.bind(event.pid, tag, Long.box(event.sequenceNr), Long.box(tagPidSequenceNr), event.time)
    )
  }

  def writeDeletedTo(pid: String, sequenceNr: Long): Unit = execute(insertDeletedTo.bind(pid, Long.box(sequenceNr)))

  def writeSnapshot(pid: String, sequenceNr: Long, serId: Int, manifest: String, data: Array[Byte]): Unit =
    execute(
      writeSnapshot.bind(
        pid,
        Long.box(sequenceNr),
        Long.box(System.currentTimeMillis()),
        manifest,
        Int.box(serId),
        ByteBuffer.wrap(data)
      )
    )

  private def prepare(statement: String): PreparedStatement = ScyllaDb.session.prepare(statement)

  private def execute(statement: BoundStatement): Unit = ScyllaDb.session.execute(statement)
}

object CassandraPlugin {

  /** Of `org.apache.pekko.serialization.StringSerializer`, which has no manifest. */
  val StringSerializerId = 20

  /** A string event, with the time when the plugin got it. */
  final case class Event(
    pid: String,
    sequenceNr: Long,
    payload: String,
    tags: Set[String] = Set.empty,
    writer: String = "e6b1c1d0-5a0b-4b0e-9f0c-3d6f1f3c2a11",
    time: UUID = Uuids.timeBased()
  ) {
    def bytes: ByteBuffer = ByteBuffer.wrap(payload.getBytes(UTF_8))

    /** Start of the hour. */
    def timeBucket: Long = {
      val hour = 3600 * 1000L
      Uuids.unixTimestamp(time) / hour * hour
    }
  }
}
