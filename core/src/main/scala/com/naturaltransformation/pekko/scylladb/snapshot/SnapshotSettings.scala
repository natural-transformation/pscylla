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

import com.typesafe.config.Config

import com.naturaltransformation.pekko.scylladb.schema.{Cql, KeyspaceSettings, TableOptions}

/** INTERNAL API */
private[scylladb] final class SnapshotSettings(config: Config) {

  private val snapshotConfig = config.getConfig("snapshot")

  val writeProfile: String = snapshotConfig.getString("write-profile")
  val readProfile: String  = snapshotConfig.getString("read-profile")

  val keyspace: KeyspaceSettings = KeyspaceSettings(snapshotConfig)
  val tablesAutoCreate: Boolean  = snapshotConfig.getBoolean("tables-autocreate")

  val table: String              = Cql.validIdentifier("table", snapshotConfig.getString("table"))
  val tableOptions: TableOptions = TableOptions(snapshotConfig, "table-compaction-strategy")

  val maxLoadAttempts: Int = snapshotConfig.getInt("max-load-attempts")
  require(maxLoadAttempts > 0, s"max-load-attempts must be greater than 0, but was $maxLoadAttempts")
}
