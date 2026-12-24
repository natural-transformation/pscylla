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

package com.naturaltransformation.pekko.scylladb.javadsl

import java.util.Optional

import scala.jdk.CollectionConverters._

import com.naturaltransformation.pekko.scylladb.query.javadsl
import com.naturaltransformation.pekko.scylladb.snapshot.SnapshotRows
import com.naturaltransformation.pekko.scylladb.{ScyllaSchema, ScyllaSpec, StoredRows}

import org.apache.pekko.persistence.SnapshotMetadata
import org.apache.pekko.persistence.query.PersistenceQuery

/** Runs the code in src/test/java. It shows that the Java API can be used in Java, and that it does the same. */
class JavaDslSpec
    extends ScyllaSpec("pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 1h")
    with StoredRows
    with SnapshotRows {

  /** 3 events with a tag, and a snapshot after each of the first two. */
  private def newEntity(tag: String): String = {
    val pid = newPid()
    withEntity(pid) { entity =>
      persist(entity, tagged(1, 1, tag): _*)
      takeSnapshot(entity)
      persist(entity, tagged(2, 2, tag): _*)
      takeSnapshot(entity)
      persist(entity, tagged(3, 3, tag): _*)
    }
    awaitTagProgress(pid, tag, 3)
    pid
  }

  private def newEntities(tag: String): List[String] = List.fill(2)(newEntity(tag))

  "The queries" must {
    lazy val queriesInJava = new ReadJournalInJava(system)

    "be initialized" in queriesInJava.initialize()

    "find events by persistence id" in queriesInJava.eventsByPersistenceId(newEntity(newTag()))

    "find events by tag" in {
      val tag = newTag()
      newEntity(tag)
      queriesInJava.eventsByTag(tag)
    }

    "find persistence ids" in queriesInJava.persistenceIds(newEntity(newTag()))
  }

  "The cleanup tool" must {
    lazy val cleanup = new CleanupInJava(system)
    val future       = System.currentTimeMillis() + 3600000

    "be a dry run by default" in {
      val pid    = newEntity(newTag())
      val before = stored(pid)
      cleanup.dryRun(pid)
      stored(pid) shouldBe before
    }

    "delete snapshots, and return the oldest one that is left" in {
      val pid = newEntity(newTag())
      cleanup.deleteBeforeSnapshot(pid, 2, future).get.sequenceNr shouldBe 1
      cleanup.deleteBeforeSnapshot(pid, 1, 0).get.sequenceNr shouldBe 1
      cleanup.deleteBeforeSnapshot(pid, 1).get.sequenceNr shouldBe 2
      snapshotsOf(pid).keySet shouldBe Set(2)
      cleanup.deleteBeforeSnapshot(newPid(), 1) shouldBe Optional.empty[SnapshotMetadata]()

      cleanup.deleteAllSnapshots(pid)
      snapshotsOf(pid) shouldBe empty

      val pids = newEntities(newTag())
      cleanup.deleteAllSnapshots(pids.asJava)
      pids.foreach(snapshotsOf(_) shouldBe empty)
    }

    "delete events" in {
      val pid = newEntity(newTag())
      cleanup.deleteEventsTo(pid, 2)
      storedSequenceNrs(pid) shouldBe List(3)
      cleanup.deleteAllEvents(pid, false)
      storedSequenceNrs(pid) shouldBe Nil
      deletedTo(pid) shouldBe Some(3)
      cleanup.deleteAllEvents(pid, true)
      deletedTo(pid) shouldBe None

      val pids = newEntities(newTag())
      cleanup.deleteAllEvents(pids.asJava, false)
      pids.foreach(deletedTo(_) shouldBe Some(3))
      cleanup.deleteAllEvents(pids.asJava, true)
      pids.foreach(deletedTo(_) shouldBe None)
    }

    "delete tagged events" in {
      val tag         = newTag()
      val pid :: pids = List.fill(3)(newEntity(tag)): @unchecked
      cleanup.deleteAllTaggedEvents(pid)
      taggedEvents(pid, tag) shouldBe Nil
      pids.foreach(taggedEvents(_, tag) should have size 3)
      cleanup.deleteAllTaggedEvents(pids.asJava)
      pids.foreach(taggedEvents(_, tag) shouldBe Nil)
    }

    "delete snapshots and the events before them" in {
      val pid = newEntity(newTag())
      cleanup.cleanupBeforeSnapshot(pid, 1, 0)
      storedSequenceNrs(pid) shouldBe List(2, 3)
      cleanup.cleanupBeforeSnapshot(pid, 1)
      storedSequenceNrs(pid) shouldBe List(3)

      val pids = newEntities(newTag())
      cleanup.cleanupBeforeSnapshot(pids.asJava, 1, 0)
      pids.foreach(storedSequenceNrs(_) shouldBe List(2, 3))
      cleanup.cleanupBeforeSnapshot(pids.asJava, 1)
      pids.foreach(storedSequenceNrs(_) shouldBe List(3))
    }

    "delete everything" in {
      val pid :: pids = List.fill(3)(newEntity(newTag())): @unchecked
      cleanup.deleteAll(pid, false)
      // The numbers within the tag go on after this, so that running queries deliver the next event.
      stored(pid).keySet shouldBe Set("metadata", "all_persistence_ids", "tag_write_progress")
      cleanup.deleteAll(pids.asJava, true)
      pids.foreach(stored(_) shouldBe Map.empty)
    }
  }

  "The reconciliation tool" must {
    lazy val reconciliation = new ReconciliationInJava(system)

    "delete and rebuild tags" in {
      val tag  = newTag()
      val pids = newEntities(tag)
      reconciliation.tagsOf(pids.head) shouldBe Set(tag).asJava
      reconciliation.allTags().asScala should contain(tag)

      reconciliation.deleteTagView(pids.toSet.asJava, tag)
      pids.foreach(taggedEvents(_, tag) shouldBe Nil)
      pids.foreach(reconciliation.rebuildTagView)
      pids.foreach(taggedEvents(_, tag) should have size 3)
    }

    "work on whole tables" in {
      val tag = newTag()
      val pid = newEntity(tag)
      reconciliation.truncateTagView()
      taggedEvents(pid, tag) shouldBe Nil

      deleteAllPersistenceIds()
      reconciliation.rebuildAllPersistenceIds()
      stored(pid).keySet should contain("all_persistence_ids")
    }
  }

  "The session" must {

    "be usable for other tables" in {
      val session = PersistenceQuery(system)
        .getReadJournalFor(classOf[javadsl.ScyllaReadJournal], javadsl.ScyllaReadJournal.Identifier)
        .session
      SessionInJava.useTable(system, session, s"$keyspace.from_java")
    }

    "be opened by a provider in Java" in {
      val other = newReadySystem(
        s"""pekko.persistence.scylladb.session-provider = "${classOf[SessionProviderInJava].getName}""""
      )
      try {
        persist(start(newPid(), in = other), "a")
        val session = PersistenceQuery(other)
          .getReadJournalFor(classOf[javadsl.ScyllaReadJournal], javadsl.ScyllaReadJournal.Identifier)
          .session
        session.underlying().toCompletableFuture.join().getName shouldBe SessionProviderInJava.SESSION_NAME
      } finally shutdown(other)
    }
  }

  "The schema" must {
    "be the same as in Scala" in {
      val schema = new ScyllaSchema(system)
      SchemaInJava.allStatements(system).asScala shouldBe
        ((schema.createJournalKeyspaceStatement +: schema.createJournalTablesStatements) ++
          (schema.createSnapshotKeyspaceStatement +: schema.createSnapshotTablesStatements))
    }
  }
}
