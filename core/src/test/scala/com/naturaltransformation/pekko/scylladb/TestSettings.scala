/*
 * Copyright 2026 Natural Transformation BV
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.naturaltransformation.pekko.scylladb

import com.typesafe.config.{Config, ConfigFactory}

import org.apache.pekko.actor.ActorSystem

/** Settings of the plugin for unit tests: those of `reference.conf` with some changes. */
object TestSettings {

  /** @param overrides HOCON with paths relative to the section of the plugin, e.g. `journal.table = "m"` */
  def config(overrides: String = ""): Config = {
    val reference = ConfigFactory.defaultReference()
    val config    =
      ConfigFactory.parseString(overrides).atPath(PluginSettings.DefaultConfigPath).withFallback(reference).resolve()
    // Every actor system does this. It doesn't start when a setting has another type than its default.
    config.checkValid(reference, "pekko")
    config.getConfig(PluginSettings.DefaultConfigPath)
  }

  def apply(overrides: String = "")(implicit system: ActorSystem): PluginSettings =
    PluginSettings(system, config(overrides))
}
