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

import org.scalactic.source.Position
import org.scalatest.exceptions.{GeneratorDrivenPropertyCheckFailedException, StackDepthException, TestFailedException}
import org.scalatest.{Failed, Outcome, TestSuite, TestSuiteMixin}
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

/**
 * Property tests that a forked JVM can report when they fail.
 *
 * The exception of a failed property has parts of ScalaCheck that can't be serialized. So the forked JVM can't send it to
 * sbt. After three of those ScalaTest ends the whole test run, without a summary. An exception with only the text and the
 * cause doesn't have that problem.
 */
trait PropertyChecks extends TestSuiteMixin with ScalaCheckPropertyChecks { this: TestSuite =>

  abstract override protected def withFixture(test: NoArgTest): Outcome =
    super.withFixture(test) match {
      case Failed(e: GeneratorDrivenPropertyCheckFailedException) => Failed(withoutScalaCheck(e))
      case other                                                  => other
    }

  private def withoutScalaCheck(e: GeneratorDrivenPropertyCheckFailedException): TestFailedException = {
    val message = Option(e.getMessage)
    new TestFailedException(
      (_: StackDepthException) => message,
      Option(e.getCause),
      e.position.getOrElse(Position.here)
    )
  }
}
