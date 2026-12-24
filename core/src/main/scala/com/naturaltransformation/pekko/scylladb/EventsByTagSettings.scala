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

import java.time.format.DateTimeFormatter
import java.time.{LocalDateTime, ZoneOffset}
import java.util.Locale

import scala.concurrent.duration._

import com.typesafe.config.Config

import com.naturaltransformation.pekko.scylladb.EventsByTagSettings._
import com.naturaltransformation.pekko.scylladb.journal.{TagWriterSettings, TimeBucket}
import com.naturaltransformation.pekko.scylladb.schema.{Cql, TableOptions}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.event.Logging

/** INTERNAL API */
private[scylladb] object EventsByTagSettings {

  final case class RetrySettings(
    attempts: Int,
    minBackoff: FiniteDuration,
    maxBackoff: FiniteDuration,
    randomFactor: Double
  )

  private val FirstBucketFormat    = "yyyyMMdd'T'HH:mm"
  private val firstBucketFormatter = DateTimeFormatter.ofPattern(FirstBucketFormat).withZone(ZoneOffset.UTC)
}

/** INTERNAL API */
private[scylladb] final class EventsByTagSettings(system: ActorSystem, config: Config) {
  private val tagConfig = config.getConfig("events-by-tag")
  private val log       = Logging(system, classOf[EventsByTagSettings])

  val eventsByTagEnabled: Boolean = tagConfig.getBoolean("enabled")

  val bucketSize: BucketSize = BucketSize.fromString(tagConfig.getString("bucket-size"))
  if (bucketSize == Second)
    log.warning("Do not use Second bucket size in production. It is meant for testing purposes only.")

  val table: String              = Cql.validIdentifier("table", tagConfig.getString("table"))
  val tableOptions: TableOptions = TableOptions(tagConfig, "compaction-strategy")

  /** Not finite when it is switched off. */
  val pubsubNotification: Duration =
    lowerCase("pubsub-notification") match {
      case "on" | "true"   => 100.millis
      case "off" | "false" => Duration.Undefined
      case _               => duration("pubsub-notification")
    }

  val tagWriteTimeout: FiniteDuration = duration("tag-write-timeout")

  private val maxMessageBatchSize = tagConfig.getInt("max-message-batch-size")
  require(
    maxMessageBatchSize > 0,
    s"events-by-tag.max-message-batch-size must be greater than 0, but was $maxMessageBatchSize"
  )

  val tagWriterSettings: TagWriterSettings = TagWriterSettings(
    maxMessageBatchSize,
    // no limit can be spelled either as `0` or as `unlimited`/`off`
    lowerCase("max-buffer-size") match {
      case "unlimited" | "off" | "false" => 0
      case _                             => tagConfig.getInt("max-buffer-size")
    },
    duration("flush-interval"),
    duration("scanning-flush-interval"),
    duration("stop-tag-writer-when-idle"),
    pubsubNotification
  )

  val firstTimeBucket: TimeBucket = {
    val padded = (bucketSize, tagConfig.getString("first-time-bucket")) match {
      case (_, minute) if minute.length == 14 => minute
      case (Hour, hour) if hour.length == 11  => s"$hour:00"
      case (Day, day) if day.length == 8      => s"${day}T00:00"
      case _                                  =>
        throw new IllegalArgumentException("Invalid first-time-bucket format. Use: " + FirstBucketFormat)
    }
    TimeBucket(LocalDateTime.parse(padded, firstBucketFormatter).toInstant(ZoneOffset.UTC).toEpochMilli, bucketSize)
  }

  val eventsByTagGapTimeout: FiniteDuration = duration("gap-timeout")

  val verboseDebug: Boolean = tagConfig.getBoolean("verbose-debug-logging")

  val eventualConsistency: FiniteDuration = duration("eventual-consistency-delay")

  val newPersistenceIdScanTimeout: FiniteDuration = duration("new-persistence-id-scan-timeout")

  val offsetScanning: FiniteDuration = duration("offset-scanning-period")

  val cleanUpPersistenceIds: Option[FiniteDuration] =
    if (lowerCase("cleanup-old-persistence-ids") == "<default>") Some((bucketSize.durationMillis * 2).millis)
    else optionalDuration("cleanup-old-persistence-ids")

  if (cleanUpPersistenceIds.exists(_.toMillis < bucketSize.durationMillis * 2))
    log.warning(
      "cleanup-old-persistence-ids has been set to less than 2 x the bucket size. If a tagged event for a persistence id " +
        "is not received for the cleanup period but then received before 2 x the bucket size then old events could re-delivered."
    )

  val backtrack: BackTrackSettings = BackTrackSettings(
    cleanUpPersistenceIds,
    optionalDuration("back-track.interval"),
    period("back-track.period"),
    optionalDuration("back-track.long-interval"),
    period("back-track.long-period")
  )

  val retrySettings: RetrySettings = RetrySettings(
    tagConfig.getInt("retries.attempts"),
    duration("retries.min-backoff"),
    duration("retries.max-backoff"),
    tagConfig.getDouble("retries.random-factor")
  )

  val maxMissingToSearch: Long = tagConfig.getLong("max-missing-to-search")

  private def lowerCase(path: String): String = tagConfig.getString(path).toLowerCase(Locale.ROOT)

  private def duration(path: String): FiniteDuration = tagConfig.getDuration(path, MILLISECONDS).millis

  private def optionalDuration(path: String): Option[FiniteDuration] =
    lowerCase(path) match {
      case "off" | "false" => None
      case _               => Some(duration(path))
    }

  private def period(path: String): BackTrackSettings.Period =
    if (lowerCase(path) == "max") BackTrackSettings.Max
    else BackTrackSettings.Fixed(duration(path))
}
