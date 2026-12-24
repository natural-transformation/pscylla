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

package com.naturaltransformation.pekko.scylladb.schema

import com.naturaltransformation.pekko.scylladb.snapshot.SnapshotSettings

/** INTERNAL API: table of the snapshot store. */
private[scylladb] final class SnapshotSchema(settings: SnapshotSettings) {

  val snapshots: String = s"${settings.keyspace.name}.${settings.table}"

  def createKeyspace: String = settings.keyspace.createStatement

  // snapshot_data is the serialized snapshot payload
  def createSnapshots: String =
    s"""CREATE TABLE IF NOT EXISTS $snapshots (
       |  persistence_id text,
       |  sequence_nr bigint,
       |  timestamp bigint,
       |  ser_id int,
       |  ser_manifest text,
       |  snapshot_data blob,
       |  meta_ser_id int,
       |  meta_ser_manifest text,
       |  meta blob,
       |  PRIMARY KEY (persistence_id, sequence_nr))
       |  WITH CLUSTERING ORDER BY (sequence_nr DESC)
       |  AND ${settings.tableOptions.cql}""".stripMargin
}
