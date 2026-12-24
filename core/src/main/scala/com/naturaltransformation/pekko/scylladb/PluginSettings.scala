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

package com.naturaltransformation.pekko.scylladb

import com.typesafe.config.Config

import com.naturaltransformation.pekko.scylladb.healthcheck.HealthCheckSettings
import com.naturaltransformation.pekko.scylladb.journal.JournalSettings
import com.naturaltransformation.pekko.scylladb.query.QuerySettings
import com.naturaltransformation.pekko.scylladb.snapshot.SnapshotSettings

import org.apache.pekko.actor.ActorSystem

/**
 * INTERNAL API: all settings of one plugin configuration.
 *
 * @param config the section that contains the `journal`, `query`, `events-by-tag` and `snapshot` sections
 */
private[scylladb] final class PluginSettings(system: ActorSystem, config: Config) {
  val journalSettings: JournalSettings         = new JournalSettings(config)
  val eventsByTagSettings: EventsByTagSettings = new EventsByTagSettings(system, config)
  val querySettings: QuerySettings             = new QuerySettings(config)
  val snapshotSettings: SnapshotSettings       = new SnapshotSettings(config)
  val healthCheckSettings: HealthCheckSettings = new HealthCheckSettings(config)
}

private[scylladb] object PluginSettings {

  val DefaultConfigPath = "pekko.persistence.scylladb"

  def apply(system: ActorSystem): PluginSettings =
    apply(system, system.settings.config.getConfig(DefaultConfigPath))

  def apply(system: ActorSystem, config: Config): PluginSettings =
    new PluginSettings(system, config)
}
