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

import scala.concurrent.duration.FiniteDuration

import com.naturaltransformation.pekko.scylladb.BackTrackSettings._

/**
 * INTERNAL API
 *
 * Stores and validates the back track configuration.
 *
 * Back tacking can not go further back than the persistence id clean up timeout as it would deliver
 * previously delivered events for which the metadata has been dropped.
 * This is validated at start up.
 *
 * Back tracking can not go further back than the start of the previous bucket as missing searches do not
 * go back any further than that. The duration to the start of the previous bucket is constantly changing
 * with time so it is passed into the period methods by the events by tag stage.
 *
 * @param metadataCleanupInterval How often metadata about persistence ids is cleanled up
 * @param interval How often to back track
 * @param period How far to back track
 * @param longInterval A less frequent back track and can be used to go back further
 * @param longPeriod How far to back track for the long interval
 */
private[scylladb] final case class BackTrackSettings(
  metadataCleanupInterval: Option[FiniteDuration],
  interval: Option[FiniteDuration],
  period: Period,
  longInterval: Option[FiniteDuration],
  longPeriod: Period
) {

  validatePeriod(period, "period")
  validatePeriod(longPeriod, "long-period")
  validateIntervals()

  private def validateIntervals(): Unit =
    (interval, longInterval) match {
      case (None, Some(_)) =>
        throw new IllegalArgumentException(
          "interval must be enabled to use long-interval. If you want a single interval just set interval, not long-interval"
        )
      case (Some(i), Some(li)) => require(i < li, "interval must be smaller than long-interval")
      case _                   =>
    }

  private def validatePeriod(period: Period, name: String): Unit =
    (metadataCleanupInterval, period) match {
      case (Some(cleanup), Fixed(p)) =>
        require((cleanup * 0.9) > p, s"$name has to be at least 10% lower than cleanup-old-persistence-ids")
      case _ =>
    }

  /** Where to start a back track, as unix timestamp. `from` is where the query is. */
  def periodMillis(from: Long, startOfPreviousBucket: Long): Long = startOf(period, from, startOfPreviousBucket)

  /** Same as `periodMillis`, for the less frequent back track. */
  def longPeriodMillis(from: Long, startOfPreviousBucket: Long): Long = startOf(longPeriod, from, startOfPreviousBucket)

  private def startOf(period: Period, from: Long, startOfPreviousBucket: Long): Long = {
    val duration = period match {
      case Max      => metadataCleanupInterval
      case Fixed(p) => Some(p)
    }
    duration.fold(startOfPreviousBucket)(d => math.max(from - d.toMillis, startOfPreviousBucket))
  }
}

private[scylladb] object BackTrackSettings {
  sealed trait Period
  case object Max                                  extends Period
  final case class Fixed(duration: FiniteDuration) extends Period
}
