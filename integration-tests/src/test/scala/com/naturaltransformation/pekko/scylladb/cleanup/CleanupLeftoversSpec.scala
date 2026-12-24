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

import java.util.UUID

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, StoredRows, TagFixtures}

/** Everything that belongs to a persistence id must be gone after `deleteAll`, wherever it is. */
class CleanupLeftoversSpec
    extends ScyllaSpec(
      TagFixtures.startingFrom(hoursAgo = 2) + "pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 1h"
    )
    with StoredRows
    with TagFixtures {

  private def offset(hoursAgo: Long): UUID = offsetAt(System.currentTimeMillis() - hoursAgo * 3600000)

  "deleteAll" must {

    "find tagged events that are older than first-time-bucket" in {
      val (pid, tag) = (newPid(), newTag())
      val events     = List(newEvent(pid, 1, Set(tag), offset(30)), newEvent(pid, 2, Set(tag), offset(29)))
      writeMessages(events)
      events.zipWithIndex.foreach { case (event, i) => writeTagView(tag, i + 1L, event) }
      loseTagWrites(tag, pid, after = 2) // It only saves the progress here.
      withEntity(pid)(persist(_, tagged(3, 3, tag): _*))
      awaitTagProgress(pid, tag, 3)
      tagNumbers(tag, pid) shouldBe numbered(1L to 3L)

      newCleanup().deleteAll(pid, neverUsePersistenceIdAgain = true).futureValue
      stored(pid) shouldBe Map.empty
    }

    "find the tags of a node that has stopped before it could save the progress" in {
      val (pid, tag) = (newPid(), newTag())
      withEntity(pid)(persist(_, tagged(1, 1, tag): _*))
      awaitTagProgress(pid, tag, 1)
      loseTagProgress(tag, pid)

      newCleanup().deleteAll(pid, neverUsePersistenceIdAgain = true).futureValue
      stored(pid) shouldBe Map.empty
    }
  }
}

/** An application that only has a journal. The snapshot store is not configured, which is the default of Pekko. */
class CleanupWithoutSnapshotStoreSpec
    extends ScyllaSpec("""
      pekko.persistence.snapshot-store.plugin = ""
      pekko.persistence.scylladb {
        snapshot { keyspace-autocreate = off, tables-autocreate = off }
        events-by-tag.scanning-flush-interval = 1h
      }
    """)
    with StoredRows {

  "deleteAll" must {
    "delete everything that there is, for all persistence ids" in {
      val pids = List.fill(2)(newPid())
      pids.foreach { pid =>
        withEntity(pid)(persist(_, tagged(1, 3, "tag"): _*))
        awaitTagProgress(pid, "tag", 3)
      }
      newCleanup().deleteAll(pids, neverUsePersistenceIdAgain = true).futureValue
      pids.foreach(stored(_) shouldBe Map.empty)
    }
  }
}
