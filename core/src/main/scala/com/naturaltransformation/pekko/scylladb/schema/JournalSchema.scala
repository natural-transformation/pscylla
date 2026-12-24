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

import com.naturaltransformation.pekko.scylladb.PluginSettings

/**
 * INTERNAL API
 *
 * Tables of the journal. The columns are the same as those of Pekko Persistence Cassandra, so that existing
 * tables can be used.
 */
private[scylladb] final class JournalSchema(settings: PluginSettings) {
  private val journal     = settings.journalSettings
  private val eventsByTag = settings.eventsByTagSettings

  private def qualified(table: String): String = s"${journal.keyspace.name}.$table"

  val messages: String          = qualified(journal.table)
  val metadata: String          = qualified(journal.metadataTable)
  val allPersistenceIds: String = qualified(journal.allPersistenceIdsTable)
  val tagViews: String          = qualified(eventsByTag.table)
  val tagWriteProgress: String  = qualified("tag_write_progress")
  val tagScanning: String       = qualified("tag_scanning")

  def createKeyspace: String = journal.keyspace.createStatement

  // The event's serialization manifest is stored in ser_manifest and the
  // PersistentRepr.manifest is stored in event_manifest (sorry for naming confusion).
  // PersistentRepr.manifest is used by the event adapters (in pekko-persistence).
  // ser_manifest together with ser_id is used for the serialization of the event (payload).
  def createMessages: String =
    s"""CREATE TABLE IF NOT EXISTS $messages (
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
       |  WITH ${journal.tableOptions.cql}""".stripMargin

  def createTagViews: String =
    s"""CREATE TABLE IF NOT EXISTS $tagViews (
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
       |  WITH ${eventsByTag.tableOptions.cql}""".stripMargin

  def createTagWriteProgress: String =
    s"""CREATE TABLE IF NOT EXISTS $tagWriteProgress (
       |  persistence_id text,
       |  tag text,
       |  sequence_nr bigint,
       |  tag_pid_sequence_nr bigint,
       |  offset timeuuid,
       |  PRIMARY KEY (persistence_id, tag))""".stripMargin

  def createTagScanning: String =
    s"""CREATE TABLE IF NOT EXISTS $tagScanning (
       |  persistence_id text,
       |  sequence_nr bigint,
       |  PRIMARY KEY (persistence_id))""".stripMargin

  def createMetadata: String =
    s"""CREATE TABLE IF NOT EXISTS $metadata (
       |  persistence_id text PRIMARY KEY,
       |  deleted_to bigint,
       |  properties map<text,text>)""".stripMargin

  def createAllPersistenceIds: String =
    s"""CREATE TABLE IF NOT EXISTS $allPersistenceIds (
       |  persistence_id text PRIMARY KEY)""".stripMargin

  /** Every table of the journal, also those of features that are switched off. */
  def createAllTables: List[String] =
    List(createMessages, createMetadata, createAllPersistenceIds) ::: createTagTables

  /** The tables of the features that are switched on. */
  def createEnabledTables: List[String] =
    List(createMessages, createMetadata) :::
      (if (journal.supportAllPersistenceIds) List(createAllPersistenceIds) else Nil) :::
      (if (eventsByTag.eventsByTagEnabled) createTagTables else Nil)

  private def createTagTables: List[String] = List(createTagViews, createTagWriteProgress, createTagScanning)
}
