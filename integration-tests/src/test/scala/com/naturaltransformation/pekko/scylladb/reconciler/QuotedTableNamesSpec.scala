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

package com.naturaltransformation.pekko.scylladb.reconciler

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, StoredRows}

/** Names in quotes can have capitals. All tools must use them as they are configured. */
class QuotedTableNamesSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb {
        journal { table = "\"Events\"", metadata-table = "\"Meta\"", all-persistence-ids-table = "\"Ids\"" }
        events-by-tag { table = "\"byTag\"", scanning-flush-interval = 1h }
        snapshot.table = "\"States\""
      }
    """)
    with StoredRows {

  "The tools" must {
    "work with table names in quotes" in {
      val (pid, tag) = (newPid(), newTag())
      withEntity(pid) { entity =>
        persist(entity, tagged(1, 5, tag): _*)
        takeSnapshot(entity)
      }
      awaitTagProgress(pid, tag, 5)

      val reconciliation = new Reconciliation(system)
      reconciliation.deleteTagViewForPersistenceIds(Set(pid), tag).futureValue
      currentEventsOfTag(tag) shouldBe Nil
      reconciliation.rebuildTagViewForPersistenceIds(pid).futureValue
      currentEventsOfTag(tag) should have size 5
      reconciliation.rebuildAllPersistenceIds().futureValue
      awaitTagProgress(pid, tag, 5)

      newCleanup().deleteAll(pid, neverUsePersistenceIdAgain = true).futureValue
      currentEventsOfTag(tag) shouldBe Nil
      currentEvents(pid) shouldBe Nil
    }
  }
}
