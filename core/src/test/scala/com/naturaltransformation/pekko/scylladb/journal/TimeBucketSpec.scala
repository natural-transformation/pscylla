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

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.{BucketSize, Day, Hour, Minute, Second}

import org.scalacheck.Gen
import org.scalatest.Assertion
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

class TimeBucketSpec extends AnyWordSpec with Matchers with ScalaCheckPropertyChecks {

  "TimeBucket sizes" must {
    "support day" in {
      val epochTime = 1409545135047L
      val day       = TimeBucket(epochTime, Day)
      day.key should equal(1409529600000L)
      day.inPast should equal(true)
      day.next().key should equal(1409616000000L)
      day.next() > day should equal(true)
      day < day.next() should equal(true)
    }

    "support hour" in {
      val epochTime = 1409545135047L
      val hour      = TimeBucket(epochTime, Hour)
      hour.key should equal(1409544000000L)
      hour.inPast should equal(true)
      hour.next().key should equal(1409547600000L)
      hour.next() > hour should equal(true)
      hour < hour.next() should equal(true)
    }

    "support minute" in {
      val epochTime = 1409545135047L
      val minute    = TimeBucket(epochTime, Minute)
      minute.key should equal(1409545080000L)
      minute.inPast should equal(true)
      minute.next().key should equal(1409545140000L)
      minute.next() > minute should equal(true)
      minute < minute.next() should equal(true)
    }
  }

  "A time bucket" must {

    val times: Gen[Long] = Gen.choose(0L, 4102444800000L) // until 2100

    def forAllSizes(test: BucketSize => Assertion): Unit =
      List(Day, Hour, Minute, Second).foreach(size => withClue(s"$size ")(test(size)))

    "contain exactly the times from its start until the next one" in {
      forAll(times) { time =>
        forAllSizes { size =>
          val bucket = TimeBucket(time, size)
          bucket.within(Uuids.startOf(time)) shouldBe true
          bucket.within(Uuids.startOf(bucket.key)) shouldBe true
          bucket.within(Uuids.endOf(bucket.next().key - 1)) shouldBe true
          bucket.within(Uuids.startOf(bucket.next().key)) shouldBe false
          bucket.within(Uuids.endOf(bucket.key - 1)) shouldBe false
        }
      }
    }

    "be the same for every time and every uuid in it" in {
      forAll(times, Gen.choose(0.0, 1.0)) { (time, position) =>
        forAllSizes { size =>
          val bucket = TimeBucket(time, size)
          val other  = bucket.key + ((size.durationMillis - 1) * position).toLong
          TimeBucket(other, size) shouldBe bucket
          TimeBucket(Uuids.startOf(other), size) shouldBe bucket
        }
      }
    }

    "be found by going forward and back" in {
      forAll(times, Gen.choose(0, 50)) { (time, steps) =>
        forAllSizes { size =>
          val bucket = TimeBucket(time, size)
          val later  = Iterator.iterate(bucket)(_.next()).drop(steps).next()
          later.previous(steps) shouldBe bucket
          later.key - bucket.key shouldBe steps * size.durationMillis
          (bucket < later) shouldBe steps > 0
          (later > bucket) shouldBe steps > 0
          bucket <= later shouldBe true
        }
      }
    }

    "not be in the past while events can still be added to it" in {
      // Not the current hour, because it could end during the test.
      val now = System.currentTimeMillis()
      TimeBucket(now + Hour.durationMillis, Hour).inPast shouldBe false
      TimeBucket(now, Hour).previous(1).inPast shouldBe true
    }
  }
}
