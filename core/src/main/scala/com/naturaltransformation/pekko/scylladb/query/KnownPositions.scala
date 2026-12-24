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

package com.naturaltransformation.pekko.scylladb.query

import scala.concurrent.duration.FiniteDuration

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.PersistenceId

/**
 * INTERNAL API: the last event of each persistence id that a query of a tag has seen.
 *
 * @param entries the position of that event, and when it has been seen (as unix timestamp)
 * @param anyForgotten whether persistence ids have been forgotten. Then an unknown one may have had events before.
 */
private[query] final case class KnownPositions(
  entries: Map[PersistenceId, (TagPosition, Long)],
  anyForgotten: Boolean = false
) {

  def get(persistenceId: PersistenceId): Option[TagPosition] = entries.get(persistenceId).map(_._1)

  def updated(persistenceId: PersistenceId, position: TagPosition, now: Long): KnownPositions =
    copy(entries.updated(persistenceId, position -> now))

  def updated(positions: Map[PersistenceId, TagPosition], now: Long): KnownPositions =
    copy(entries ++ positions.map { case (pid, position) => pid -> (position -> now) })

  /** Those of the given positions that are after what is known. The events in between have not been seen. */
  def notSeen(positions: Map[PersistenceId, TagPosition]): Map[PersistenceId, TagPosition] =
    positions.filter { case (pid, position) => get(pid).forall(_.tagPidSequenceNr < position.tagPidSequenceNr) }

  /**
   * Forgets persistence ids that had no event for a while, to not use more and more memory.
   *
   * @param query where the query is (as unix timestamp). That is far behind when downstream has been busy for a long
   *              time. A back track finds the events before it, so they would be delivered again if they were forgotten.
   */
  def withoutOlderThan(age: FiniteDuration, now: Long, query: Long): KnownPositions = {
    val remaining = entries.filter { case (_, (position, seen)) =>
      now - seen <= age.toMillis || query - Uuids.unixTimestamp(position.offset) <= age.toMillis
    }
    copy(remaining, anyForgotten || remaining.size < entries.size)
  }
}

private[query] object KnownPositions {
  def apply(positions: Map[PersistenceId, TagPosition], now: Long): KnownPositions =
    KnownPositions(Map.empty[PersistenceId, (TagPosition, Long)]).updated(positions, now)
}
