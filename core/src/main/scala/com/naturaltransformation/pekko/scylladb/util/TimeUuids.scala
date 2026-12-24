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

package com.naturaltransformation.pekko.scylladb.util

import java.util.UUID

/** INTERNAL API */
private[scylladb] object TimeUuids {

  /**
   * The order of `timeuuid` columns in ScyllaDB: by time, and then by the other bytes as signed numbers.
   *
   * `UUID.compareTo` doesn't look at the time first, and other comparators treat the bytes as unsigned numbers.
   */
  implicit val ordering: Ordering[UUID] =
    Ordering.by(uuid => (uuid.timestamp(), signedBytes(uuid.getLeastSignificantBits)))

  def max(a: UUID, b: UUID): UUID = ordering.max(a, b)

  def min(a: UUID, b: UUID): UUID = ordering.min(a, b)

  // Flips the sign bit of every byte but the first. Then the result can be compared as one signed number.
  private def signedBytes(bits: Long): Long = bits ^ 0x0080808080808080L
}
