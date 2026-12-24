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

package com.naturaltransformation.pekko.scylladb

import scala.concurrent.duration._

/** INTERNAL API: how much time one partition of the tag_views table covers. */
private[scylladb] sealed abstract class BucketSize(duration: FiniteDuration) {
  val durationMillis: Long = duration.toMillis
}

private[scylladb] case object Day extends BucketSize(1.day)

private[scylladb] case object Hour extends BucketSize(1.hour)

private[scylladb] case object Minute extends BucketSize(1.minute)

/** Not to be used for real production apps. Just to make testing bucket transitions easier. */
private[scylladb] case object Second extends BucketSize(1.second)

private[scylladb] object BucketSize {
  def fromString(value: String): BucketSize =
    List(Day, Hour, Minute, Second)
      .find(_.toString.equalsIgnoreCase(value))
      .getOrElse(throw new IllegalArgumentException("Invalid value for bucket size: " + value))
}
