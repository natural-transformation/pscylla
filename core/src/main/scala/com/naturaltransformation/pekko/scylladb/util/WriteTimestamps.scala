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

import java.util.concurrent.atomic.AtomicLong

/**
 * INTERNAL API: timestamps for writes, in microseconds.
 *
 * ScyllaDB keeps the value with the highest timestamp when a row is written more than once. Each timestamp is higher
 * than the last one, also when the clock is set back.
 */
private[scylladb] final class WriteTimestamps(clock: () => Long = () => System.currentTimeMillis()) {
  private val last = new AtomicLong

  def next(): Long = last.updateAndGet(previous => math.max(previous + 1, clock() * 1000))

  /** All timestamps after this one are higher than the given one, which another node has used. */
  def atLeast(timestamp: Long): Unit = last.updateAndGet(previous => math.max(previous, timestamp))
}
