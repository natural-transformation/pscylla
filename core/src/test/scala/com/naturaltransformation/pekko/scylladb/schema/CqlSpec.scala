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

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

class CqlSpec extends AnyWordSpec with Matchers with ScalaCheckPropertyChecks {

  "The name of a keyspace or table" must {

    val longest = "a" * 192

    // These are the rules of ScyllaDB 2026.1 and 2026.4.
    "be accepted if it has only letters, digits and underscores, and starts with a letter or is in quotes" in {
      val names  = List("a", "Z", "test", "test_1", "a_", "a1", longest)
      val quoted = (names ++ List("_", "_test", "1", "1a")).map(name => s"\"$name\"")
      (names ++ quoted).foreach { name =>
        Cql.validIdentifier("table", name) shouldBe name
      }
    }

    "be rejected otherwise, because it ends up in statements as it is" in {
      val names     = List("", "test-space", "my table", "'test'", "asdf!", "é", "a.b", s"${longest}b")
      val quoted    = names.map(name => s"\"$name\"")
      val unquoted  = List("_", "_test", "1", "1a")
      val badQuotes = List("\"", "\"open", "open\"", "\"a\"b\"", "\"a\"\"b\"")
      val attacks   = List("a; DROP KEYSPACE b", "a\nb", "a (id int PRIMARY KEY) --", "a\n")
      (names ++ quoted ++ unquoted ++ badQuotes ++ attacks).foreach { name =>
        withClue(s"[$name] ") {
          val failure = the[IllegalArgumentException] thrownBy Cql.validIdentifier("table", name)
          failure.getMessage should include(s"Invalid table name [$name]")
        }
      }
    }
  }

  "A string literal" must {

    "be in single quotes, with a quote written twice" in {
      Cql.literal("dc1") shouldBe "'dc1'"
      Cql.literal("it's") shouldBe "'it''s'"
      Cql.literal("'") shouldBe "''''"
      Cql.literal("") shouldBe "''"
      Cql.literal("\"double\"") shouldBe "'\"double\"'"
    }

    "never end before its last quote" in {
      forAll { (text: String) =>
        val literal = Cql.literal(text)
        val inside  = literal.drop(1).dropRight(1)
        literal shouldBe s"'$inside'"
        inside.replace("''", "") should not include "'"
        inside.replace("''", "'") shouldBe text
      }
    }
  }

  "A map literal" must {
    "have quoted keys, and the values as they are" in {
      Cql.map(Nil) shouldBe "{}"
      Cql.map(List("b" -> "1", "a" -> "'x'")) shouldBe "{'b': 1, 'a': 'x'}"
      Cql.map(List("o'clock" -> "true")) shouldBe "{'o''clock': true}"
    }
  }
}
