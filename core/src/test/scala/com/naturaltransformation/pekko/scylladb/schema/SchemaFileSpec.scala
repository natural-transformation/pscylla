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

import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._

import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.ScyllaSchema

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.TestKit

import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

/**
 * Compares docs/schema.cql with the statements of the default configuration. Run this suite with the environment
 * variable `UPDATE_DOCS=1` to write the file.
 */
class SchemaFileSpec
    extends TestKit(
      ActorSystem(
        "SchemaFileSpec",
        ConfigFactory
          .parseString("""
          other-plugin = ${pekko.persistence.scylladb}
          other-plugin.journal { keyspace = other_journal, table = events }
          other-plugin.snapshot { keyspace = other_snapshots, table = states }
        """)
          .withFallback(ConfigFactory.defaultReferenceUnresolved())
          .resolve()
      )
    )
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {

  override protected def afterAll(): Unit = shutdown(system)

  private val schema = new ScyllaSchema(system)

  // The tests run in the directory of the module, or in the root of the build. That depends on who runs them.
  private val file: Path =
    Iterator
      .iterate(Paths.get("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .find(directory => Files.exists(directory.resolve("build.sbt")))
      .getOrElse(fail("The root of the build was not found."))
      .resolve("docs/schema.cql")

  private def statements(all: String*): String = all.map(_ + ";\n").mkString("\n")

  private val expected: String =
    s"""-- The keyspaces and tables of pekko-scylladb with its default configuration.
       |-- The tables are those of Apache Pekko Persistence Cassandra, with options for ScyllaDB. See NOTICE.
       |--
       |-- This file has the statements of ScyllaSchema. Use that class to get them for your own configuration.
       |-- SchemaFileSpec compares the two. To update this file, run it with the environment variable UPDATE_DOCS=1 and sbt --server.
       |
       |-- ---- Keyspace of the journal ----
       |
       |-- One replica is only good for development. Use at least 3 in production.
       |${statements(schema.createJournalKeyspaceStatement)}
       |-- ---- Tables of the journal ----
       |
       |${statements(schema.createJournalTablesStatements: _*)}
       |-- ---- Keyspace of the snapshot store ----
       |
       |-- One replica is only good for development. Use at least 3 in production.
       |${statements(schema.createSnapshotKeyspaceStatement)}
       |-- ---- Tables of the snapshot store ----
       |
       |${statements(schema.createSnapshotTablesStatements: _*)}""".stripMargin

  "The file docs/schema.cql" must {
    "have the statements of the default configuration" in {
      if (sys.env.get("UPDATE_DOCS").contains("1")) {
        Files.createDirectories(file.getParent)
        Files.writeString(file, expected)
      }
      withClue(s"Run this suite with UPDATE_DOCS=1 to update $file. ")(Files.readString(file) shouldBe expected)
    }
  }

  "ScyllaSchema" must {

    "have the statements for another configuration of the plugin" in {
      val other = new ScyllaSchema(system, "other-plugin")
      other.createJournalKeyspaceStatement should startWith("CREATE KEYSPACE IF NOT EXISTS other_journal\n")
      other.createSnapshotKeyspaceStatement should startWith("CREATE KEYSPACE IF NOT EXISTS other_snapshots\n")
      (other.createJournalTablesStatements ++ other.createSnapshotTablesStatements).map(_.linesIterator.next()) shouldBe
        List(
          "CREATE TABLE IF NOT EXISTS other_journal.events (",
          "CREATE TABLE IF NOT EXISTS other_journal.metadata (",
          "CREATE TABLE IF NOT EXISTS other_journal.all_persistence_ids (",
          "CREATE TABLE IF NOT EXISTS other_journal.tag_views (",
          "CREATE TABLE IF NOT EXISTS other_journal.tag_write_progress (",
          "CREATE TABLE IF NOT EXISTS other_journal.tag_scanning (",
          "CREATE TABLE IF NOT EXISTS other_snapshots.states ("
        )
    }

    "give Java the same statements" in {
      schema.getCreateJournalTablesStatements.asScala shouldBe schema.createJournalTablesStatements
      schema.getCreateSnapshotTablesStatements.asScala shouldBe schema.createSnapshotTablesStatements
    }
  }
}
