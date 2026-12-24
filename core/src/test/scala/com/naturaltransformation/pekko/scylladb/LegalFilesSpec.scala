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

import scala.io.Source
import scala.jdk.CollectionConverters._

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

/** The Apache License, Version 2.0 wants a copy of the licence and the notices in everything that is distributed (4a, 4d). */
class LegalFilesSpec extends AnyWordSpec with Matchers {

  /** The content of the file in every jar on the classpath. sbt runs the tests with the jar of the library. */
  private def inJars(name: String): List[String] =
    classOf[ScyllaSchema].getClassLoader.getResources(s"META-INF/$name").asScala.toList.map { url =>
      val source = Source.fromURL(url, "UTF-8")
      try source.mkString
      finally source.close()
    }

  "The jar of the library" must {
    "contain the licence and the notices" in {
      inJars("NOTICE").filter(_.startsWith("pekko-scylladb")) should have size 1
      classOf[ScyllaSchema].getProtectionDomain.getCodeSource.getLocation.toString should endWith(".jar")
      val jar = new java.util.jar.JarFile(
        new java.io.File(classOf[ScyllaSchema].getProtectionDomain.getCodeSource.getLocation.toURI)
      )
      try jar.getEntry("META-INF/LICENSE") should not be null
      finally jar.close()
    }
  }
}
