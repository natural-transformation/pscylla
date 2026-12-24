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

import com.naturaltransformation.pekko.scylladb.PluginSettings
import com.naturaltransformation.pekko.scylladb.schema.JournalSchema

/** INTERNAL API: CQL to read and write the tables of the journal. */
private[scylladb] final class JournalStatements(settings: PluginSettings) {

  private val schema = new JournalSchema(settings)
  import schema._

  // Only read the columns that are used. Tables of Pekko Persistence Cassandra can have more of them.
  private val eventColumns =
    """persistence_id, sequence_nr, timestamp, writer_uuid, ser_id, ser_manifest, event_manifest, event,
      |  meta_ser_id, meta_ser_manifest, meta""".stripMargin

  // ---- messages ----

  // Leave the meta columns and the tags unset when an event has none. That writes nothing, not even a tombstone.
  def insertMessage: String =
    s"""INSERT INTO $messages (
       |  persistence_id, partition_nr, sequence_nr, timestamp, timebucket, writer_uuid, ser_id, ser_manifest,
       |  event_manifest, event, meta_ser_id, meta_ser_manifest, meta, tags)
       |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin

  // ScyllaDB needs both bounds for a range delete.
  def deleteMessages: String =
    s"""DELETE FROM $messages
       |WHERE persistence_id = ? AND partition_nr = ? AND sequence_nr >= 0 AND sequence_nr <= ?""".stripMargin

  def selectMessages: String =
    s"""SELECT $eventColumns, partition_nr, tags FROM $messages
       |WHERE persistence_id = ? AND partition_nr = ? AND sequence_nr >= ? AND sequence_nr <= ?""".stripMargin

  /** The time and the tags of all events in a partition, for the tools. */
  def selectTagsOfEvents: String =
    s"SELECT timestamp, tags FROM $messages WHERE persistence_id = ? AND partition_nr = ?"

  def selectHighestSequenceNr: String =
    s"""SELECT sequence_nr FROM $messages
       |WHERE persistence_id = ? AND partition_nr = ?
       |ORDER BY sequence_nr DESC LIMIT 1""".stripMargin

  /**
   * Same as `selectHighestSequenceNr` but restricted to sequence numbers above a known floor.
   *
   * `messages` is clustered by `sequence_nr` ascending, so a `DESC` query is a reverse read. The bound keeps it
   * off the part of the partition that is already known to be below the answer. That part may be full of tombstones.
   */
  def selectHighestSequenceNrGreaterThan: String =
    s"""SELECT sequence_nr FROM $messages
       |WHERE persistence_id = ? AND partition_nr = ? AND sequence_nr > ?
       |ORDER BY sequence_nr DESC LIMIT 1""".stripMargin

  /** Reads the whole table. BYPASS CACHE keeps that from pushing the rows of running entities out of the cache. */
  def selectDistinctPersistenceIds: String =
    s"SELECT DISTINCT persistence_id, partition_nr FROM $messages BYPASS CACHE"

  // ---- metadata ----

  /** `written` is the timestamp of the write, in microseconds. */
  def selectDeletedTo: String =
    s"SELECT deleted_to, WRITETIME(deleted_to) AS written FROM $metadata WHERE persistence_id = ?"

  def insertDeletedTo: String = s"INSERT INTO $metadata (persistence_id, deleted_to) VALUES (?, ?)"

  def deleteDeletedTo: String = s"DELETE FROM $metadata WHERE persistence_id = ?"

  // ---- all_persistence_ids ----

  def selectAllPersistenceIds: String = s"SELECT persistence_id FROM $allPersistenceIds"

  def insertIntoAllPersistenceIds: String = s"INSERT INTO $allPersistenceIds (persistence_id) VALUES (?)"

  def deleteFromAllPersistenceIds: String = s"DELETE FROM $allPersistenceIds WHERE persistence_id = ?"

  // ---- tag_views ----

  // Leave the meta columns unset when an event has none.
  def insertTagView: String =
    s"""INSERT INTO $tagViews (
       |  tag_name, timebucket, timestamp, tag_pid_sequence_nr, event, event_manifest, persistence_id, sequence_nr,
       |  ser_id, ser_manifest, writer_uuid, meta_ser_id, meta_ser_manifest, meta)
       |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin

  def deleteTagView: String =
    s"""DELETE FROM $tagViews
       |WHERE tag_name = ? AND timebucket = ? AND timestamp = ? AND persistence_id = ?""".stripMargin

  def selectEventsByTag: String =
    s"""SELECT $eventColumns, tag_pid_sequence_nr FROM $tagViews
       |WHERE tag_name = ? AND timebucket = ? AND timestamp > ? AND timestamp < ?
       |ORDER BY timestamp ASC""".stripMargin

  def selectTagSequenceNrs: String =
    s"""SELECT persistence_id, tag_pid_sequence_nr, timestamp FROM $tagViews
       |WHERE tag_name = ? AND timebucket = ? AND timestamp > ? AND timestamp <= ?""".stripMargin

  def truncateTagViews: String = s"TRUNCATE $tagViews"

  // ---- tag_write_progress ----

  def insertTagProgress: String =
    s"""INSERT INTO $tagWriteProgress (persistence_id, tag, sequence_nr, tag_pid_sequence_nr, offset)
       |VALUES (?, ?, ?, ?, ?)""".stripMargin

  /** `written` is the timestamp of the write, in microseconds. */
  def selectTagProgressForPersistenceId: String =
    s"""SELECT tag, sequence_nr, tag_pid_sequence_nr, WRITETIME(sequence_nr) AS written
       |FROM $tagWriteProgress WHERE persistence_id = ?""".stripMargin

  /** Reads the whole table, see `selectDistinctPersistenceIds`. */
  def selectAllTags: String = s"SELECT tag FROM $tagWriteProgress BYPASS CACHE"

  def deleteTagProgress: String = s"DELETE FROM $tagWriteProgress WHERE persistence_id = ? AND tag = ?"

  def truncateTagProgress: String = s"TRUNCATE $tagWriteProgress"

  // ---- tag_scanning ----

  def insertTagScanning: String = s"INSERT INTO $tagScanning (persistence_id, sequence_nr) VALUES (?, ?)"

  def selectTagScanningForPersistenceId: String = s"SELECT sequence_nr FROM $tagScanning WHERE persistence_id = ?"

  def deleteTagScanning: String = s"DELETE FROM $tagScanning WHERE persistence_id = ?"

  def truncateTagScanning: String = s"TRUNCATE $tagScanning"
}
