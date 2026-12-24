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

package com.naturaltransformation.pekko.scylladb.schema

import com.naturaltransformation.pekko.scylladb.TestSettings

import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks._
import org.scalatest.wordspec.AnyWordSpec

class TableOptionsSpec extends AnyWordSpec with Matchers {

  /** The options of the messages table. */
  private def options(overrides: String): TableOptions =
    TableOptions(TestSettings.config(s"journal { $overrides }").getConfig("journal"), "table-compaction-strategy")

  private def compaction(strategy: String): String = {
    val cql = options(s"table-compaction-strategy { $strategy }").cql
    cql.drop(cql.indexOf("compaction = ")).stripPrefix("compaction = ")
  }

  private def failure(overrides: String): String =
    (the[IllegalArgumentException] thrownBy options(overrides)).getMessage

  "The options of a table" must {

    "leave the tombstones to the server by default, and keep rows forever" in {
      options("").cql shouldBe
        """gc_grace_seconds = 864000
          |  AND compaction = {'class': 'IncrementalCompactionStrategy'}""".stripMargin
    }

    "have everything that is configured" in {
      options("""
        gc-grace-seconds = 3600
        tombstone-gc-mode = timeout
        time-to-live = 2d
        table-compaction-strategy { class = "TimeWindowCompactionStrategy", compaction_window_size = 1 }
      """).cql shouldBe
        """gc_grace_seconds = 3600
          |  AND tombstone_gc = {'mode': 'timeout'}
          |  AND default_time_to_live = 172800
          |  AND compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '1'}""".stripMargin
    }
  }

  "The compaction options" must {

    "be passed on as they are, also when they are unknown, with the class first" in {
      compaction("""
        bucket_high = 1.5
        class = "SomeNewCompactionStrategy"
        min_threshold = 4
        enabled = true
        another-option = "a value"
        "dotted.option" = on
      """) shouldBe
        "{'class': 'SomeNewCompactionStrategy', 'another-option': 'a value', 'bucket_high': '1.5', " +
        "'dotted.option': 'on', 'enabled': 'true', 'min_threshold': '4'}"
    }

    "be escaped" in {
      compaction("""class = "A", "it's" = "o'clock"""") shouldBe "{'class': 'A', 'it''s': 'o''clock'}"
    }

    "not have an option that is null, which is how a configuration removes an inherited option" in {
      compaction("""class = "A", min_threshold = 4, min_threshold = null""") shouldBe "{'class': 'A'}"
    }

    "be rejected without a class" in {
      failure(
        "table-compaction-strategy.class = null"
      ) shouldBe "requirement failed: table-compaction-strategy must have a class"
    }
  }

  "The garbage collection of tombstones" must {

    "have one of the modes of ScyllaDB, or be left to the server" in {
      forAll(
        Table(
          "setting"   -> "mode",
          "default"   -> None,
          "DEFAULT"   -> None,
          "timeout"   -> Some("timeout"),
          "Repair"    -> Some("repair"),
          "immediate" -> Some("immediate"),
          "disabled"  -> Some("disabled")
        )
      )((setting, expected) => options(s"tombstone-gc-mode = $setting").tombstoneGcMode shouldBe expected)
    }

    "be rejected otherwise" in {
      failure("tombstone-gc-mode = never") shouldBe
        "tombstone-gc-mode must be default or one of disabled, immediate, repair, timeout, but was [never]"
    }
  }

  "The time to live" must {
    "be a duration" in {
      options("time-to-live = 90 minutes").timeToLiveSeconds shouldBe Some(5400)
      options("time-to-live = null").timeToLiveSeconds shouldBe None
    }
  }
}
