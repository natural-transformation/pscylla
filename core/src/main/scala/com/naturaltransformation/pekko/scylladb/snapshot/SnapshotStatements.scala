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

package com.naturaltransformation.pekko.scylladb.snapshot

import com.naturaltransformation.pekko.scylladb.schema.SnapshotSchema

/** INTERNAL API: CQL to read and write the snapshots table. */
private[scylladb] final class SnapshotStatements(settings: SnapshotSettings) {

  private val table = new SnapshotSchema(settings).snapshots

  def insertSnapshot: String =
    s"""INSERT INTO $table (
       |  persistence_id, sequence_nr, timestamp, ser_id, ser_manifest, snapshot_data,
       |  meta_ser_id, meta_ser_manifest, meta)
       |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin

  // Only read the columns that are used. Tables of Pekko Persistence Cassandra can have more of them.
  def selectSnapshot: String =
    s"""SELECT persistence_id, sequence_nr, ser_id, ser_manifest, snapshot_data, meta_ser_id, meta_ser_manifest, meta
       |FROM $table WHERE persistence_id = ? AND sequence_nr = ?""".stripMargin

  /** The rows are ordered by sequence number, the highest first. `written` is needed to delete them. */
  def selectMetadata: String =
    s"""SELECT persistence_id, sequence_nr, timestamp, WRITETIME(timestamp) AS written FROM $table
       |WHERE persistence_id = ? AND sequence_nr <= ? AND sequence_nr >= ?""".stripMargin

  def selectMetadataWithLimit: String = s"$selectMetadata LIMIT ?"

  def selectAllMetadata: String =
    s"""SELECT sequence_nr, timestamp FROM $table WHERE persistence_id = ?
       |ORDER BY sequence_nr DESC""".stripMargin

  def selectLatestMetadata: String = s"$selectAllMetadata LIMIT ?"

  def deleteSnapshot: String = s"DELETE FROM $table USING TIMESTAMP ? WHERE persistence_id = ? AND sequence_nr = ?"

  def deleteSnapshotsBetween: String =
    s"DELETE FROM $table WHERE persistence_id = ? AND sequence_nr >= ? AND sequence_nr <= ?"

  def deleteSnapshotsBefore: String = s"DELETE FROM $table WHERE persistence_id = ? AND sequence_nr < ?"
}
