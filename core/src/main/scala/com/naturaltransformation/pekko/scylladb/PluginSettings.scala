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

import com.typesafe.config.{Config, ConfigValueFactory}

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

  /**
   * INTERNAL API: the configuration of a tool of the given plugin.
   *
   * The configuration of a second plugin is a copy of the first one, and the `plugin-location` in the copy is still that
   * of the first one. With that the tool would delete the events of the wrong plugin. So set the right one.
   *
   * @param tool name of the section
   */
  private[scylladb] def toolConfig(system: ActorSystem, configPath: String, tool: String): Config =
    system.settings.config
      .getConfig(s"$configPath.$tool")
      .withValue("plugin-location", ConfigValueFactory.fromAnyRef(configPath))
}
