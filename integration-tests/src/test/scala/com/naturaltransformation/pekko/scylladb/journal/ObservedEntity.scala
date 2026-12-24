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

import com.naturaltransformation.pekko.scylladb.{PluginSettings, TestEntity}

import org.apache.pekko.actor.{ActorRef, Props}
import org.apache.pekko.persistence.Recovery

/** A [[TestEntity]] that tells an observer when something fails. It can use another plugin configuration. */
object ObservedEntity {

  /** @param plugin path of the plugin configuration */
  def props(pid: String, observer: ActorRef, plugin: String = PluginSettings.DefaultConfigPath): Props =
    Props(new ObservedEntity(pid, observer, plugin))

  /** Lets the actor throw an exception. Its supervisor restarts it. */
  case object Crash

  // ---- what the observer gets ----

  final case class PersistFailed(sequenceNr: Long, cause: Throwable)
  final case class PersistRejected(sequenceNr: Long, cause: Throwable)
  final case class RecoveryFailed(cause: Throwable)
}

class ObservedEntity(pid: String, observer: ActorRef, plugin: String) extends TestEntity(pid, Recovery()) {
  import ObservedEntity._

  override def journalPluginId: String = s"$plugin.journal"

  override def snapshotPluginId: String = s"$plugin.snapshot"

  private val crash: Receive = { case Crash => throw new RuntimeException("Crashed because the test wants it") }

  override def receiveCommand: Receive = crash.orElse(super.receiveCommand)

  override protected def onPersistFailure(cause: Throwable, event: Any, seqNr: Long): Unit =
    observer ! PersistFailed(seqNr, cause)

  override protected def onPersistRejected(cause: Throwable, event: Any, seqNr: Long): Unit =
    observer ! PersistRejected(seqNr, cause)

  override protected def onRecoveryFailure(cause: Throwable, event: Option[Any]): Unit =
    observer ! RecoveryFailed(cause)
}
