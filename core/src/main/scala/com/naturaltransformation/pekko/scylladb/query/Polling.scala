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

import java.util.concurrent.ThreadLocalRandom

import scala.concurrent.duration._

/** INTERNAL API */
private[query] object Polling {

  /** How long to wait before the first poll. It is random, to spread the polls of queries that start together. */
  def initialDelay(interval: FiniteDuration): FiniteDuration =
    if (interval >= 2.seconds) interval / 2 + ThreadLocalRandom.current().nextLong(interval.toMillis / 2).millis
    else interval
}
