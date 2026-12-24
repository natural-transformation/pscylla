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

package com.naturaltransformation.pekko.scylladb.cleanup

import java.util.concurrent.TimeoutException

import com.naturaltransformation.pekko.scylladb.snapshot.SnapshotRows
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, SilentSessionProvider, StoredRows}

import org.apache.pekko.testkit.EventFilter

/** What the cleanup tool does when something goes wrong. */
class CleanupFailureSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 1h
      # The configuration of logback hides messages of this level.
      pekko.loglevel = INFO
      pekko.use-slf4j = off
    """)
    with StoredRows
    with SnapshotRows {

  private def newSnapshot(): String = {
    val pid = newPid()
    writeSnapshot(pid, sequenceNr = 1, timestamp = 1000)
    pid
  }

  "Cleanup" must {

    "stop at the first persistence id that fails, and tell how far it is" in {
      val (first, last) = (newSnapshot(), newSnapshot())
      // ScyllaDB refuses an empty partition key.
      val pids    = List(first, "", last)
      val message = "Cleanup deleteAllSnapshots failed for [], after [1] of [3] persistenceId."
      EventFilter.error(message = message, occurrences = 1).intercept {
        val failure = newCleanup().deleteAllSnapshots(pids).failed.futureValue
        failure.getMessage should include("Key may not be empty")
      }
      snapshotsOf(first) shouldBe empty
      snapshotsOf(last) should have size 1
    }

    "fail when a single operation takes longer than the operation-timeout" in {
      val silent = newSystem(SilentSessionProvider.config)
      try {
        val cleanup = newCleanup("operation-timeout = 100ms", in = silent)
        cleanup.deleteEventsTo("a", 1).failed.futureValue shouldBe a[TimeoutException]
        cleanup.deleteAllEvents("a", neverUsePersistenceIdAgain = false).failed.futureValue shouldBe a[TimeoutException]
        cleanup.deleteAllSnapshots("a").failed.futureValue shouldBe a[TimeoutException]
        cleanup.deleteAllSnapshots(List("a", "b")).failed.futureValue shouldBe a[TimeoutException]
        cleanup.deleteAll("a", neverUsePersistenceIdAgain = true).failed.futureValue shouldBe a[TimeoutException]
      } finally shutdown(silent)
    }

    "not use the database at all for an empty list" in {
      val silent = newSystem(SilentSessionProvider.config)
      try newCleanup(in = silent).deleteAll(Nil, neverUsePersistenceIdAgain = true).futureValue
      finally shutdown(silent)
    }

    "refuse to delete events when the journal doesn't support deletes" in {
      val pid = newPid()
      withEntity(pid)(persist(_, "a", "b"))
      val before = stored(pid)

      val withoutDeletes = newSystem("pekko.persistence.scylladb.journal.support-deletes = off")
      try {
        val cleanup = newCleanup(in = withoutDeletes)
        cleanup.deleteEventsTo(pid, 1).failed.futureValue shouldBe an[IllegalArgumentException]
        cleanup.deleteAll(pid, neverUsePersistenceIdAgain = true).failed.futureValue shouldBe
          an[IllegalArgumentException]
      } finally shutdown(withoutDeletes)
      stored(pid) shouldBe before
    }

    "log how far it is" in {
      val pids = List.fill(5)(newSnapshot())
      EventFilter.info(pattern = """Cleanup deleteAllSnapshots \[[24]\] of \[5\]\.""", occurrences = 2).intercept {
        newCleanup("log-progress-every = 2").deleteAllSnapshots(pids).futureValue
      }
    }
  }
}

/** Without the tables of optional features, because these are switched off. */
class CleanupMinimalTablesSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb {
        events-by-tag.enabled = off
        journal.support-all-persistence-ids = off
      }
    """)
    with StoredRows {

  "Cleanup without the tables of optional features" must {

    "delete everything for all persistence ids" in {
      val pids = List.fill(2)(newPid())
      pids.foreach { pid =>
        withEntity(pid) { entity =>
          persist(entity, "a", "b")
          takeSnapshot(entity)
        }
        stored(pid).keySet shouldBe Set("messages", "snapshots")
      }
      newCleanup().deleteAll(pids, neverUsePersistenceIdAgain = true).futureValue
      pids.foreach(pid => stored(pid) shouldBe Map.empty)
    }

    "find no tagged events to delete" in {
      newCleanup().deleteAllTaggedEvents(newPid()).futureValue
    }
  }
}
