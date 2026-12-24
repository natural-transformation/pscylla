/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file was part of the Apache Pekko project, which was derived from Akka.
 * It has been changed for ScyllaDB by the pscylla project, which is
 * not affiliated with the Apache Software Foundation.
 */

/*
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pscylla

import com.typesafe.config.{Config, ConfigValueFactory}

import com.naturaltransformation.pscylla.healthcheck.HealthCheckSettings
import com.naturaltransformation.pscylla.journal.JournalSettings
import com.naturaltransformation.pscylla.query.QuerySettings
import com.naturaltransformation.pscylla.snapshot.SnapshotSettings

import org.apache.pekko.actor.ActorSystem

/**
 * INTERNAL API: all settings of one plugin configuration.
 *
 * @param config the section that contains the `journal`, `query`, `events-by-tag` and `snapshot` sections
 */
private[pscylla] final class PluginSettings(system: ActorSystem, config: Config) {
  val journalSettings: JournalSettings         = new JournalSettings(config)
  val eventsByTagSettings: EventsByTagSettings = new EventsByTagSettings(system, config)
  val querySettings: QuerySettings             = new QuerySettings(config)
  val snapshotSettings: SnapshotSettings       = new SnapshotSettings(config)
  val healthCheckSettings: HealthCheckSettings = new HealthCheckSettings(config)
}

private[pscylla] object PluginSettings {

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
  private[pscylla] def toolConfig(system: ActorSystem, configPath: String, tool: String): Config =
    system.settings.config
      .getConfig(s"$configPath.$tool")
      .withValue("plugin-location", ConfigValueFactory.fromAnyRef(configPath))
}
