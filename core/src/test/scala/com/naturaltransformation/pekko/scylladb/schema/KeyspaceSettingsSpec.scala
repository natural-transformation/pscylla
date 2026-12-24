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

import com.typesafe.config.{ConfigException, ConfigFactory}

import com.naturaltransformation.pekko.scylladb.TestSettings

import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks._
import org.scalatest.wordspec.AnyWordSpec

class KeyspaceSettingsSpec extends AnyWordSpec with Matchers {

  /** The settings of the journal's keyspace. */
  private def keyspace(overrides: String): KeyspaceSettings =
    KeyspaceSettings(TestSettings.config(s"journal { $overrides }").getConfig("journal"))

  /** The replication option in the statement. */
  private def replication(overrides: String): String = keyspace(overrides).replication.cql

  private def failure(overrides: String): String =
    (the[IllegalArgumentException] thrownBy keyspace(overrides)).getMessage

  "The statement that creates a keyspace" must {

    "leave tablets to the server by default" in {
      keyspace("").createStatement shouldBe
        """CREATE KEYSPACE IF NOT EXISTS pekko
          |  WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}""".stripMargin
    }

    "have everything that is configured" in {
      keyspace("keyspace = my_journal, replication-factor = 3, tablets = off").createStatement shouldBe
        """CREATE KEYSPACE IF NOT EXISTS my_journal
          |  WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}
          |  AND tablets = {'enabled': false}""".stripMargin
    }
  }

  "NetworkTopologyStrategy" must {

    "have a number of replicas for each data center, if they are configured" in {
      val expected = "{'class': 'NetworkTopologyStrategy', 'dc1': 3, 'dc2': 2}"
      forAll(
        Table(
          "setting",
          """data-center-replication-factors = ["dc1:3", "dc2:2"]""",
          """data-center-replication-factors = [" dc1 : 3 ", "dc2:2"]""",
          // This is how lists look in system properties: -Dpekko...data-center-replication-factors.0=dc1:3
          """data-center-replication-factors.0 = "dc1:3", data-center-replication-factors.1 = "dc2:2""""
        )
      )(setting => replication(s"replication-factor = 5, $setting") shouldBe expected)
    }

    // The setting has a list as default. So an actor system refuses a string for `pekko.persistence.scylladb`.
    "read those numbers from a string only in a plugin configuration that is outside of `pekko`" in {
      val setting = """data-center-replication-factors = "dc1:3, dc2:2,""""
      a[ConfigException.ValidationFailed] should be thrownBy keyspace(setting)
      val config = ConfigFactory.parseString(setting).withFallback(TestSettings.config().getConfig("journal"))
      Replication(config).cql shouldBe "{'class': 'NetworkTopologyStrategy', 'dc1': 3, 'dc2': 2}"
    }

    "use the same number everywhere if no data center is configured" in {
      replication("replication-factor = 3, data-center-replication-factors = []") shouldBe
        "{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"
    }

    "escape the name of a data center" in {
      replication("""data-center-replication-factors = ["o'hare:3"]""") shouldBe
        "{'class': 'NetworkTopologyStrategy', 'o''hare': 3}"
    }

    "reject replication factors that it can't read" in {
      forAll(Table("factor", "dc1", "dc1:", ":3", "dc1:x", "dc1:3:4", "dc1=3", "dc1:1.5", "", ":")) { factor =>
        failure(s"""data-center-replication-factors = ["dc2:2", "$factor"]""") should include(s"but was [$factor]")
      }
    }
  }

  "SimpleStrategy" must {

    // ScyllaDB rejects it for a keyspace with tablets, and those are the default.
    "always switch tablets off" in {
      forAll(Table("tablets", "default", "off")) { tablets =>
        val settings = keyspace(s"replication-strategy = SimpleStrategy, replication-factor = 2, tablets = $tablets")
        settings.createStatement shouldBe
          """CREATE KEYSPACE IF NOT EXISTS pekko
            |  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}
            |  AND tablets = {'enabled': false}""".stripMargin
      }
    }

    "be rejected when tablets are switched on" in {
      failure("replication-strategy = SimpleStrategy, tablets = on") should include("doesn't support tablets")
    }

    "not use the numbers of the data centers" in {
      val settings = """replication-strategy = SimpleStrategy, data-center-replication-factors = ["dc1:3"]"""
      replication(settings) shouldBe "{'class': 'SimpleStrategy', 'replication_factor': 1}"
    }
  }

  "The replication strategy" must {

    "be found in lower and upper case" in {
      replication("replication-strategy = simplestrategy") should include("'SimpleStrategy'")
      replication("replication-strategy = NETWORKTOPOLOGYSTRATEGY") should include("'NetworkTopologyStrategy'")
    }

    "be rejected when it is unknown" in {
      failure("replication-strategy = EverywhereStrategy") should include("[everywherestrategy]")
    }
  }

  "Tablets" must {

    "be on, off or left to the server" in {
      forAll(
        Table(
          "setting" -> "tablets",
          "default" -> None,
          "Default" -> None,
          "on"      -> Some(true),
          "true"    -> Some(true),
          "off"     -> Some(false),
          "OFF"     -> Some(false),
          "false"   -> Some(false)
        )
      )((setting, expected) => keyspace(s"tablets = $setting").tablets shouldBe expected)
    }

    "be rejected otherwise" in {
      failure("tablets = maybe") should include("[maybe]")
    }
  }

  "The name of the keyspace" must {
    "be checked" in {
      failure("""keyspace = "a; DROP KEYSPACE b"""") should include("Invalid keyspace name")
    }
  }

  "The snapshot store" must {
    "have a keyspace of its own" in {
      val config = TestSettings.config("""
        journal.replication-factor = 3
        snapshot { keyspace = snaps, keyspace-autocreate = on, replication-strategy = SimpleStrategy }
      """)
      KeyspaceSettings(config.getConfig("snapshot")) shouldBe
        KeyspaceSettings("snaps", autoCreate = true, Replication.Simple(1), tablets = Some(false))
    }
  }
}
