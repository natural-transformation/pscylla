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

import scala.concurrent.ExecutionContext

import com.naturaltransformation.pekko.scylladb.journal.JournalStatements
import com.naturaltransformation.pekko.scylladb.schema.SchemaCreation
import com.naturaltransformation.pekko.scylladb.session.{ScyllaSession, ScyllaSessionRegistry}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.event.Logging

/**
 * INTERNAL API: what all parts of one plugin configuration have in common.
 *
 * Always get the session from here. The first use of it creates the keyspaces and tables, if that is enabled, and it
 * doesn't matter which part comes first.
 *
 * @param configPath path of the plugin configuration, e.g. `pekko.persistence.scylladb`
 */
private[scylladb] final class PluginContext(system: ActorSystem, val configPath: String) {

  val settings: PluginSettings = PluginSettings(system, system.settings.config.getConfig(configPath))

  val statements: JournalStatements = new JournalStatements(settings)

  val session: ScyllaSession = {
    implicit val ec: ExecutionContext = ExecutionContext.parasitic
    val log                           = Logging(system, classOf[ScyllaSession])
    ScyllaSessionRegistry(system).sessionFor(configPath, SchemaCreation.createAll(settings, log))
  }
}
