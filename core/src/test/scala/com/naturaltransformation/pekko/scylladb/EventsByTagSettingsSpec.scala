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

package com.naturaltransformation.pekko.scylladb

import java.time.{Instant, LocalDateTime, ZoneOffset}

import scala.concurrent.duration._

import com.typesafe.config.{ConfigException, ConfigFactory}

import com.naturaltransformation.pekko.scylladb.BackTrackSettings.{Fixed, Max}
import com.naturaltransformation.pekko.scylladb.EventsByTagSettings.RetrySettings
import com.naturaltransformation.pekko.scylladb.journal.{TagWriterSettings, TimeBucket}
import com.naturaltransformation.pekko.scylladb.schema.TableOptions

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.{EventFilter, TestKit}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks._
import org.scalatest.wordspec.AnyWordSpecLike

class EventsByTagSettingsSpec
    extends TestKit(
      ActorSystem(
        "EventsByTagSettingsSpec",
        ConfigFactory
          .parseString("""pekko.loggers = ["org.apache.pekko.testkit.TestEventListener"]""")
          .withFallback(ConfigFactory.load())
      )
    )
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {

  override protected def afterAll(): Unit = shutdown(system)

  private def settings(overrides: String): EventsByTagSettings =
    TestSettings(s"events-by-tag { $overrides }").eventsByTagSettings

  private def failure(overrides: String): String =
    (the[IllegalArgumentException] thrownBy settings(overrides)).getMessage

  /** A bucket that starts at this time (UTC). */
  private def bucket(start: String, size: BucketSize): TimeBucket =
    TimeBucket(LocalDateTime.parse(start).toInstant(ZoneOffset.UTC).toEpochMilli, size)

  "The default settings" must {
    "be those of the documentation" in {
      val defaults = settings("")
      import defaults._
      eventsByTagEnabled shouldBe true
      bucketSize shouldBe Hour
      table shouldBe "tag_views"
      tableOptions shouldBe TableOptions(Map("class" -> "IncrementalCompactionStrategy"), 864000, None, None)
      pubsubNotification.isFinite shouldBe false
      tagWriteTimeout shouldBe 4.seconds
      tagWriterSettings.copy(pubsubNotification = Duration.Inf) shouldBe
        TagWriterSettings(150, maxBufferSize = 0, Duration.Zero, 30.seconds, 10.seconds, Duration.Inf)
      firstTimeBucket shouldBe bucket("2015-11-20T00:00", Hour)
      eventsByTagGapTimeout shouldBe 10.seconds
      verboseDebug shouldBe false
      eventualConsistency shouldBe 5.seconds
      newPersistenceIdScanTimeout shouldBe Duration.Zero
      offsetScanning shouldBe 200.millis
      cleanUpPersistenceIds shouldBe Some(2.hours)
      backtrack shouldBe BackTrackSettings(Some(2.hours), Some(1.second), Fixed(5.seconds), Some(120.seconds), Max)
      retrySettings shouldBe RetrySettings(100, 1.second, 30.seconds, 0.1)
      maxMissingToSearch shouldBe 5000
    }
  }

  "The maximum batch size" must {
    "be rejected when it is 0, because nothing could be written" in {
      an[IllegalArgumentException] should be thrownBy settings("max-message-batch-size = 0")
    }
  }

  "The bucket size" must {

    "be a day, an hour or a minute, in lower or upper case" in {
      forAll(
        Table(
          "setting" -> "size",
          "Day"     -> Day,
          "day"     -> Day,
          "Hour"    -> Hour,
          "HOUR"    -> Hour,
          "Minute"  -> Minute
        )
      )((setting, size) => settings(s"bucket-size = $setting").bucketSize shouldBe size)
      List(Day, Hour, Minute, Second).map(_.durationMillis) shouldBe List(86400000L, 3600000L, 60000L, 1000L)
    }

    "be a second only with a warning, because it is for tests" in {
      EventFilter.warning(start = "Do not use Second bucket size in production", occurrences = 1).intercept {
        settings("bucket-size = Second, back-track.period = max").bucketSize shouldBe Second
      }
    }

    "be rejected otherwise" in {
      failure("bucket-size = Week") shouldBe "Invalid value for bucket size: Week"
    }
  }

  "The first time bucket" must {

    "be a time in UTC, rounded down to the start of its bucket" in {
      forAll(
        Table(
          ("size", "setting", "start"),
          (Day, "20151120", "2015-11-20T00:00"),
          (Day, "20151120T12:20", "2015-11-20T00:00"),
          (Hour, "20151120T13", "2015-11-20T13:00"),
          (Hour, "20151120T13:59", "2015-11-20T13:00"),
          (Minute, "20151120T13:59", "2015-11-20T13:59"),
          (Second, "20151120T13:59", "2015-11-20T13:59")
        )
      ) { (size, setting, start) =>
        settings(
          s"""bucket-size = $size, back-track.period = max, first-time-bucket = "$setting""""
        ).firstTimeBucket shouldBe
          bucket(start, size)
      }
    }

    "be rejected when it is not precise enough for the bucket size, or has another format" in {
      forAll(
        Table(
          ("size", "setting"),
          (Hour, "20151120"),
          (Minute, "20151120"),
          (Minute, "20151120T13"),
          (Day, "20151120T13"),
          (Hour, "cats"),
          (Hour, "2015-11-20T13:59"),
          (Hour, "")
        )
      ) { (size, setting) =>
        failure(s"""bucket-size = $size, first-time-bucket = "$setting"""") shouldBe
          "Invalid first-time-bucket format. Use: yyyyMMdd'T'HH:mm"
      }
      a[java.time.DateTimeException] should be thrownBy settings("""first-time-bucket = "20151350T00:00"""")
    }
  }

  "The maximum buffer size" must {
    "be a number, or have no limit" in {
      forAll(
        Table(
          "setting"   -> "size",
          "100000"    -> 100000,
          "0"         -> 0,
          "unlimited" -> 0,
          "UNLIMITED" -> 0,
          "off"       -> 0,
          "false"     -> 0
        )
      )((setting, size) => settings(s"max-buffer-size = $setting").tagWriterSettings.maxBufferSize shouldBe size)
      a[ConfigException] should be thrownBy settings("max-buffer-size = many")
    }
  }

  "Notifications about new events" must {

    "be sent at most every 100 milliseconds, or as often as configured" in {
      forAll(
        Table(
          "setting" -> "interval",
          "on"      -> 100.millis,
          "true"    -> 100.millis,
          "ON"      -> 100.millis,
          "300ms"   -> 300.millis
        )
      ) { (setting, interval) =>
        settings(s"pubsub-notification = $setting").pubsubNotification shouldBe interval
        settings(s"pubsub-notification = $setting").tagWriterSettings.pubsubNotification shouldBe interval
      }
    }

    "be switched off" in {
      forAll(Table("setting", "off", "false", "Off")) { setting =>
        settings(s"pubsub-notification = $setting").pubsubNotification.isFinite shouldBe false
      }
    }
  }

  "The cleanup of old persistence ids" must {

    "be done after two time buckets by default" in {
      forAll(Table("size" -> "period", Day -> 2.days, Hour -> 2.hours, Minute -> 2.minutes)) { (size, period) =>
        settings(s"bucket-size = $size, first-time-bucket = \"20151120T00:00\"").cleanUpPersistenceIds shouldBe Some(
          period
        )
      }
    }

    "be switched off" in {
      settings("cleanup-old-persistence-ids = off").cleanUpPersistenceIds shouldBe None
    }

    "be done after another period, with a warning when that is too short" in {
      settings("cleanup-old-persistence-ids = 3h").cleanUpPersistenceIds shouldBe Some(3.hours)
      EventFilter
        .warning(start = "cleanup-old-persistence-ids has been set to less than 2 x", occurrences = 1)
        .intercept {
          settings("cleanup-old-persistence-ids = 119 minutes").cleanUpPersistenceIds shouldBe Some(119.minutes)
        }
    }
  }

  "Back tracking" must {

    "be switched off, or go back as far as possible" in {
      val backtrack =
        settings("back-track { interval = off, long-interval = off, period = max, long-period = 1h }").backtrack
      backtrack shouldBe BackTrackSettings(Some(2.hours), None, Max, None, Fixed(1.hour))
    }

    "not go further back than the cleanup of old persistence ids" in {
      failure("back-track.period = 2h") should include("period has to be at least 10% lower")
      settings("back-track.period = 2h, cleanup-old-persistence-ids = off").backtrack.period shouldBe Fixed(2.hours)
    }
  }

  "The other settings" must {
    "be read from their own paths" in {
      val changed = settings("""
        enabled = off, table = t, tag-write-timeout = 1s, max-message-batch-size = 2, flush-interval = 3s
        scanning-flush-interval = 4s, stop-tag-writer-when-idle = 5s, gap-timeout = 6s, verbose-debug-logging = on
        eventual-consistency-delay = 7s, new-persistence-id-scan-timeout = 8s, offset-scanning-period = 9s
        retries { attempts = -1, min-backoff = 10s, max-backoff = 11s, random-factor = 0.5 }
        max-missing-to-search = 12, time-to-live = 13s
      """)
      changed.eventsByTagEnabled shouldBe false
      changed.table shouldBe "t"
      changed.tagWriteTimeout shouldBe 1.second
      changed.tagWriterSettings.copy(pubsubNotification = Duration.Inf) shouldBe
        TagWriterSettings(2, 0, 3.seconds, 4.seconds, 5.seconds, Duration.Inf)
      changed.eventsByTagGapTimeout shouldBe 6.seconds
      changed.verboseDebug shouldBe true
      changed.eventualConsistency shouldBe 7.seconds
      changed.newPersistenceIdScanTimeout shouldBe 8.seconds
      changed.offsetScanning shouldBe 9.seconds
      changed.retrySettings shouldBe RetrySettings(-1, 10.seconds, 11.seconds, 0.5)
      changed.maxMissingToSearch shouldBe 12
      changed.tableOptions.timeToLiveSeconds shouldBe Some(13)
    }
  }
}
