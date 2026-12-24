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

package com.naturaltransformation.pekko.scylladb.journal

import java.util.concurrent.ConcurrentHashMap

import org.apache.pekko.actor.{ ExtendedActorSystem, Extension, ExtensionId }

/**
 * INTERNAL API: remembers which journals have stopped because of an unexpected error. They don't start again, so the
 * health check must fail even if the database is fine.
 */
private[scylladb] final class JournalStatus extends Extension {

  private val stopped = ConcurrentHashMap.newKeySet[String]()

  /** @param configPath path of the plugin configuration, e.g. `pekko.persistence.scylladb` */
  def markStopped(configPath: String): Unit = stopped.add(configPath)

  def hasStopped(configPath: String): Boolean = stopped.contains(configPath)
}

private[scylladb] object JournalStatus extends ExtensionId[JournalStatus] {
  override def createExtension(system: ExtendedActorSystem): JournalStatus = new JournalStatus
}
