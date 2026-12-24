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

package com.naturaltransformation.pekko.scylladb.journal

import com.typesafe.config.Config

import com.naturaltransformation.pekko.scylladb.schema.{Cql, KeyspaceSettings, TableOptions}

import org.apache.pekko.actor.NoSerializationVerificationNeeded

/** INTERNAL API */
private[scylladb] final class JournalSettings(config: Config) extends NoSerializationVerificationNeeded {

  private val journalConfig = config.getConfig("journal")

  val writeProfile: String = config.getString("write-profile")
  val readProfile: String  = config.getString("read-profile")

  val keyspace: KeyspaceSettings = KeyspaceSettings(journalConfig)
  val tablesAutoCreate: Boolean  = journalConfig.getBoolean("tables-autocreate")

  val table: String                  = tableName("table")
  val metadataTable: String          = tableName("metadata-table")
  val allPersistenceIdsTable: String = tableName("all-persistence-ids-table")
  val tableOptions: TableOptions     = TableOptions(journalConfig, "table-compaction-strategy")

  val targetPartitionSize: Long = journalConfig.getLong("target-partition-size")
  require(targetPartitionSize > 0, s"target-partition-size must be greater than 0, but was $targetPartitionSize")

  val maxMessageBatchSize: Int = journalConfig.getInt("max-message-batch-size")
  require(maxMessageBatchSize > 0, s"max-message-batch-size must be greater than 0, but was $maxMessageBatchSize")

  val maxConcurrentDeletes: Int = journalConfig.getInt("max-concurrent-deletes")

  val supportDeletes: Boolean = journalConfig.getBoolean("support-deletes")

  val supportAllPersistenceIds: Boolean = journalConfig.getBoolean("support-all-persistence-ids")

  val coordinatedShutdownOnError: Boolean = config.getBoolean("coordinated-shutdown-on-error")

  private def tableName(path: String): String = Cql.validIdentifier("table", journalConfig.getString(path))
}
