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

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.{PersistenceId, TagPidSequenceNr}

/**
 * INTERNAL API: an event with its number within a tag.
 *
 * @param written the timestamp of the progress when everything up to this event has been written, see [[TagNumbers]]
 */
private[scylladb] final case class NumberedEvent(event: Serialized, number: TagPidSequenceNr, written: Long = 0L)

/**
 * INTERNAL API: numbers the events of each persistence id within one tag. Queries use the numbers to notice when an event
 * is missing.
 *
 * It also decides about the timestamps of the progress. ScyllaDB keeps the row with the highest one, and that must be the
 * row of the last event. Otherwise numbers are used again. The time of the write is not good enough for that. When a
 * persistence id moves to another node, a write of the first node can still be on its way, and its clock can be ahead. So
 * the timestamp is the time of the event, or a microsecond more than that of the event before if this is later. Then all
 * nodes use the same timestamp for the same event, and a higher one for each event after it.
 *
 * @param last the last event of each persistence id that uses the tag. A persistence id that is not in here starts with
 *             number 1. So don't keep those that don't use the tag, or else the tag writer would never be idle.
 */
private[journal] final case class TagNumbers(last: Map[PersistenceId, TagProgress] = Map.empty) {

  def isEmpty: Boolean = last.isEmpty

  /** Goes on from there. Without a row there is nothing to go on from. */
  def reset(progress: TagProgress): TagNumbers =
    if (progress.written == 0 && progress.tagPidSequenceNr == 0) remove(progress.persistenceId)
    else TagNumbers(last.updated(progress.persistenceId, progress))

  def remove(persistenceId: PersistenceId): TagNumbers = TagNumbers(last - persistenceId)

  /**
   * Gives numbers to events of one persistence id.
   *
   * @return `None` if the events don't come after the last one. That happens when two persistent actors with the same
   *         persistence id are running.
   */
  def assign(events: Seq[Serialized]): Option[(TagNumbers, Seq[NumberedEvent])] = {
    val persistenceId = events.head.persistenceId
    val before        = last.getOrElse(persistenceId, TagProgress(persistenceId, 0, 0))
    val progress      = events.scanLeft(before)(progressAfter)
    Option.when(progress.zip(progress.tail).forall { case (one, next) => one.sequenceNr < next.sequenceNr }) {
      TagNumbers(last.updated(persistenceId, progress.last)) ->
        events.zip(progress.tail).map { case (event, after) =>
          NumberedEvent(event, after.tagPidSequenceNr, after.written)
        }
    }
  }

  private def progressAfter(before: TagProgress, event: Serialized): TagProgress =
    TagProgress(
      before.persistenceId,
      event.sequenceNr,
      before.tagPidSequenceNr + 1,
      written = math.max(Uuids.unixTimestamp(event.timeUuid) * 1000, before.written + 1)
    )
}
