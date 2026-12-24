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

import java.nio.ByteBuffer
import java.util.UUID

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.util.TimeUuids.ordering

import org.scalacheck.Gen
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

class TimeUuidsSpec extends AnyWordSpec with Matchers with ScalaCheckPropertyChecks {

  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 2000)

  // The time of a timeuuid counts steps of 100 nanoseconds.
  private val ticksPerMillisecond = 10000

  /** @param time in steps of 100 nanoseconds since 1582, as in `UUID.timestamp` */
  private def timeUuid(time: Long, lastBytes: Long): UUID = {
    val timeLow    = time & 0xffffffffL
    val timeMid    = (time >>> 32) & 0xffffL
    val versionOne = 0x1000L
    val timeHigh   = (time >>> 48) & 0x0fffL
    new UUID(timeLow << 32 | timeMid << 16 | versionOne | timeHigh, lastBytes)
  }

  private val unixTimes: Gen[Long] = Gen.choose(0L, 4102444800000L) // until 2100

  /** The last 8 bytes. Every byte matters, also its sign. Small differences are the interesting ones. */
  private val lastBytes: Gen[Long] = {
    val byte = Gen.oneOf(Gen.oneOf(0x00L, 0x01L, 0x7fL, 0x80L, 0x81L, 0xffL), Gen.choose(0x00L, 0xffL))
    Gen.oneOf(Gen.long, Gen.listOfN(8, byte).map(_.foldLeft(0L)((bits, next) => bits << 8 | next)))
  }

  private def inMillisecond(unixTime: Long): Gen[UUID] =
    for {
      tick  <- Gen.choose(0, ticksPerMillisecond - 1)
      bytes <- lastBytes
    } yield timeUuid(Uuids.startOf(unixTime).timestamp() + tick, bytes)

  // There are only few different times, so that many of them are equal.
  private val timeUuids: Gen[UUID] = for {
    time  <- Gen.oneOf(Gen.choose(0L, 3L), Gen.oneOf(0xffffffffL, 0x100000000L, 0x1000000000000L, 0x0fffffffffffffffL))
    bytes <- lastBytes
  } yield timeUuid(time, bytes)

  /** The order that is documented for `timeuuid` columns, in the most obvious way: the time, and then signed bytes. */
  private def documentedOrder(a: UUID, b: UUID): Int = {
    def bytes(uuid: UUID): List[Byte] =
      ByteBuffer.allocate(8).putLong(uuid.getLeastSignificantBits).array().toList
    val byTime  = java.lang.Long.compare(a.timestamp(), b.timestamp())
    val byBytes = bytes(a).zip(bytes(b)).map { case (x, y) => java.lang.Byte.compare(x, y) }
    (byTime :: byBytes).find(_ != 0).getOrElse(0).sign
  }

  "The order of timeuuids" must {

    "be the one of ScyllaDB" in {
      forAll(timeUuids, timeUuids) { (a, b) =>
        ordering.compare(a, b).sign shouldBe documentedOrder(a, b)
      }
    }

    "look at the time first, unlike the order of java.util.UUID" in {
      val earlier = timeUuid(time = 0x7fffffffL, lastBytes = 5)
      val later   = timeUuid(time = 0x100000000L, lastBytes = 5)
      ordering.lt(earlier, later) shouldBe true
      earlier.compareTo(later) should be > 0 // or else the example is a bad one
    }

    "compare all other bytes as signed ones" in {
      // For every byte: 0x80 is -128, which is the lowest, and 0x7f is 127, which is the highest.
      (0 until 8).foreach { position =>
        def withByte(value: Long): UUID = timeUuid(time = 1, lastBytes = value << (8 * position))
        List(0x80L, 0xffL, 0x00L, 0x01L, 0x7fL).map(withByte).permutations.foreach { shuffled =>
          shuffled.sorted shouldBe List(0x80L, 0xffL, 0x00L, 0x01L, 0x7fL).map(withByte)
        }
      }
    }

    "be a total order" in {
      forAll(timeUuids, timeUuids, timeUuids) { (a, b, c) =>
        ordering.compare(a, b).sign shouldBe -ordering.compare(b, a).sign
        (ordering.compare(a, b) == 0) shouldBe (a == b)
        if (ordering.lteq(a, b) && ordering.lteq(b, c)) ordering.lteq(a, c) shouldBe true
      }
    }

    "put all uuids of a millisecond between startOf and endOf" in {
      // Queries use these two as bounds.
      forAll(unixTimes.flatMap(time => inMillisecond(time).map(time -> _))) { case (time, uuid) =>
        Uuids.unixTimestamp(uuid) shouldBe time
        ordering.lteq(Uuids.startOf(time), uuid) shouldBe true
        ordering.lteq(uuid, Uuids.endOf(time)) shouldBe true
        ordering.lt(uuid, Uuids.startOf(time + 1)) shouldBe true
        ordering.gt(uuid, Uuids.endOf(time - 1)) shouldBe true
      }
    }

    "be the order in which one node creates them" in {
      val created = List.fill(5000)(Uuids.timeBased())
      created.sorted shouldBe created
    }
  }

  "The maximum and the minimum" must {
    "be the last and the first one" in {
      forAll(timeUuids, timeUuids) { (a, b) =>
        List(TimeUuids.min(a, b), TimeUuids.max(a, b)) shouldBe List(a, b).sorted
      }
    }
  }
}
