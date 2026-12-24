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

package com.naturaltransformation.pekko.scylladb.journal

import java.util.UUID

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.{formatUnixTime, BucketSize}

/**
 * INTERNAL API: a period of time. The events of a tag are in one partition of the tag_views table per bucket.
 *
 * @param key start of the period, as unix timestamp in milliseconds
 */
private[scylladb] final case class TimeBucket private (key: Long, bucketSize: BucketSize) {

  def inPast: Boolean = this < TimeBucket(System.currentTimeMillis(), bucketSize)

  def within(uuid: UUID): Boolean = {
    val when = Uuids.unixTimestamp(uuid)
    when >= key && when < key + bucketSize.durationMillis
  }

  def next(): TimeBucket = copy(key = key + bucketSize.durationMillis)

  def previous(steps: Int): TimeBucket = copy(key = key - steps * bucketSize.durationMillis)

  def >(other: TimeBucket): Boolean = key > other.key

  def <(other: TimeBucket): Boolean = key < other.key

  def <=(other: TimeBucket): Boolean = key <= other.key

  override def toString: String = s"TimeBucket($key, $bucketSize, time: ${formatUnixTime(key)})"
}

private[scylladb] object TimeBucket {

  def apply(timeuuid: UUID, bucketSize: BucketSize): TimeBucket = apply(Uuids.unixTimestamp(timeuuid), bucketSize)

  /** The bucket that contains the given time. */
  def apply(epochTimestamp: Long, bucketSize: BucketSize): TimeBucket =
    // round down to bucket size so the times are deterministic
    new TimeBucket(epochTimestamp / bucketSize.durationMillis * bucketSize.durationMillis, bucketSize)
}
