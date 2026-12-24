/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file was part of the Apache Pekko project, which was derived from Akka.
 * It has been changed for ScyllaDB by the pekko-scylladb project, which is
 * not affiliated with the Apache Software Foundation.
 */

/*
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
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
