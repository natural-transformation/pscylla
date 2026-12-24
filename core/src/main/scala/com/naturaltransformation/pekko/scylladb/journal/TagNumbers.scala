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

import com.naturaltransformation.pekko.scylladb.{PersistenceId, TagPidSequenceNr}

/**
 * INTERNAL API: numbers the events of each persistence id within one tag. Queries use the numbers to notice when an event
 * is missing.
 *
 * @param last the last event of each persistence id that uses the tag. A persistence id that is not in here starts with
 *             number 1. So don't keep those that don't use the tag, or else the tag writer would never be idle.
 */
private[journal] final case class TagNumbers(last: Map[PersistenceId, TagProgress] = Map.empty) {

  def isEmpty: Boolean = last.isEmpty

  /** Goes on from there. */
  def reset(progress: TagProgress): TagNumbers =
    if (progress.tagPidSequenceNr == 0) remove(progress.persistenceId)
    else TagNumbers(last.updated(progress.persistenceId, progress))

  def remove(persistenceId: PersistenceId): TagNumbers = TagNumbers(last - persistenceId)

  /**
   * Gives numbers to events of one persistence id.
   *
   * @return `None` if the events don't come after the last one. That happens when two persistent actors with the same
   *         persistence id are running.
   */
  def assign(events: Seq[Serialized]): Option[(TagNumbers, Seq[(Serialized, TagPidSequenceNr)])] = {
    val persistenceId = events.head.persistenceId
    val before        = last.getOrElse(persistenceId, TagProgress(persistenceId, 0, 0))
    val sequenceNrs   = before.sequenceNr +: events.map(_.sequenceNr)
    Option.when(sequenceNrs.zip(sequenceNrs.tail).forall { case (one, next) => one < next }) {
      val after = TagProgress(persistenceId, sequenceNrs.last, before.tagPidSequenceNr + events.size)
      TagNumbers(last.updated(persistenceId, after)) ->
        events.zipWithIndex.map { case (event, i) => event -> (before.tagPidSequenceNr + i + 1) }
    }
  }
}
