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

package com.naturaltransformation.pekko.scylladb.journal

import java.nio.file.{Files, Path, Paths}

import com.naturaltransformation.pekko.scylladb.TagFixtures
import com.naturaltransformation.pekko.scylladb.journal.CassandraPlugin.Event

import org.apache.pekko.persistence.journal.Tagged

/**
 * Follows docs/migration.md with tables of Pekko Persistence Cassandra, whose last tagged events are not in tag_views.
 *
 * That plugin saves the position in tag_scanning when it gives events to the tag writer, and not when they have been
 * written. When the persistent actor stops in between, the position is ahead. That is no problem for its own recovery,
 * unless there is a newer snapshot, because it compares every event that it replays with the progress of the tags. This
 * plugin only looks at the events from the saved position on.
 */
class MigrationSpec
    extends JournalSuite("""
      pekko.persistence.scylladb {
        journal { keyspace-autocreate = off, tables-autocreate = off, target-partition-size = 5 }
        snapshot { keyspace-autocreate = off, tables-autocreate = off }
      }
    """)
    with TagFixtures {

  private val cassandra = new CassandraPlugin(keyspace, targetPartitionSize = 5)

  // The tests run in the directory of the module, or in the root of the build. That depends on who runs them.
  private val guide: Path =
    Iterator
      .iterate(Paths.get("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .find(directory => Files.exists(directory.resolve("build.sbt")))
      .getOrElse(fail("The root of the build was not found."))
      .resolve("docs/migration.md")

  override protected def beforeAll(): Unit = {
    (cassandra.createKeyspaces ::: List(cassandra.createMessages) ::: cassandra.createOtherTables).foreach(cql(_))
    super.beforeAll()
  }

  /** Executes the statements that the guide has for the time between the two plugins, in the keyspace of this suite. */
  private def followTheGuide(): Unit =
    Files.readString(guide).linesIterator.map(_.trim).filter(_.matches("(TRUNCATE|DELETE|UPDATE) .*;")).foreach {
      statement =>
        cql(statement.stripSuffix(";").replace("pekko.", s"$keyspace."))
    }

  /** The old plugin has stored five events. It has written the tags of the first three, and saved the position 5. */
  private def leftByOldPlugin(tag: String, tagsOfLast: Set[String]): String = {
    val pid  = newPid()
    val five = (1 to 5).map(nr => Event(pid, nr.toLong, event(nr.toLong), if (nr == 5) tagsOfLast else Set(tag)))
    cassandra.write(five)
    five.take(3).foreach(e => cassandra.writeTag(tag, e.sequenceNr, e))
    cql(s"INSERT INTO $keyspace.tag_scanning (persistence_id, sequence_nr) VALUES (?, ?)", pid, 5L)
    pid
  }

  private def startAndPersist(pid: String, tag: String): Unit = {
    val entity = start(pid)
    persist(entity, Tagged(event(6), Set(tag)))
    stop(entity)
  }

  "After a migration as it is described in docs/migration.md, a query by tag" must {

    "find the events that the old plugin had not written yet" in {
      val tag = newTag()
      val pid = leftByOldPlugin(tag, tagsOfLast = Set(tag))
      followTheGuide()
      startAndPersist(pid, tag)
      tagNumbers(tag, pid) shouldBe numbered(1L to 6L)
      eventually(currentEventsOfTag(tag) shouldBe events(1 to 6))
    }

    // This is what is left with the default settings of the old plugin, when an actor stops during a write.
    "find an event that the old plugin had not written yet, when a later one has no tag" in {
      val tag = newTag()
      val pid = leftByOldPlugin(tag, tagsOfLast = Set.empty)
      followTheGuide()
      startAndPersist(pid, tag)
      tagNumbers(tag, pid) shouldBe numbered(List(1L, 2L, 3L, 4L, 6L))
    }
  }
}
