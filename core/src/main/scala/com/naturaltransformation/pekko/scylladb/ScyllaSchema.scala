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

package com.naturaltransformation.pekko.scylladb

import java.util.{List => JList}

import scala.jdk.CollectionConverters._

import com.naturaltransformation.pekko.scylladb.schema.{JournalSchema, SnapshotSchema}

import org.apache.pekko.actor.ClassicActorSystemProvider

/**
 * The statements that create the configured keyspaces and tables.
 *
 * Use these in, for example, a startup script. They don't need the plugin to be running.
 */
final class ScyllaSchema(systemProvider: ClassicActorSystemProvider, configPath: String) {

  def this(systemProvider: ClassicActorSystemProvider) = this(systemProvider, PluginSettings.DefaultConfigPath)

  private val settings =
    PluginSettings(systemProvider.classicSystem, systemProvider.classicSystem.settings.config.getConfig(configPath))
  private val journal   = new JournalSchema(settings)
  private val snapshots = new SnapshotSchema(settings.snapshotSettings)

  def createJournalKeyspaceStatement: String = journal.createKeyspace

  /** Scala API */
  def createJournalTablesStatements: Seq[String] = journal.createAllTables

  /** Java API */
  def getCreateJournalTablesStatements: JList[String] = createJournalTablesStatements.asJava

  def createSnapshotKeyspaceStatement: String = snapshots.createKeyspace

  /** Scala API */
  def createSnapshotTablesStatements: Seq[String] = List(snapshots.createSnapshots)

  /** Java API */
  def getCreateSnapshotTablesStatements: JList[String] = createSnapshotTablesStatements.asJava
}
