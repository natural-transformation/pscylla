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

import java.util.concurrent.atomic.AtomicInteger

import com.naturaltransformation.pekko.scylladb.ControlledRequests.noAnswer
import com.naturaltransformation.pekko.scylladb.{ControlledRequests, ScyllaSpec, StoredRows, TagFixtures}

/** The database doesn't answer in time while the tool deletes the events of a tag. */
class ReconciliationFailureSpec
    extends ScyllaSpec(
      ControlledRequests.config + "pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 1h"
    )
    with StoredRows
    with TagFixtures
    with ControlledRequests {

  "deleteTagViewForPersistenceIds" must {
    // No recovery repairs a part of the events, because the progress says that all have been written.
    "try again, and not leave a part of the events behind" in {
      val (pid, tag) = (newPid(), newTag())
      withEntity(pid)(persist(_, tagged(1, 5, tag): _*))
      awaitTagProgress(pid, tag, 5)

      val deletes = new AtomicInteger
      withRule {
        case (cql, _)
            if cql.startsWith("DELETE FROM") && cql.contains(".tag_views") && deletes.incrementAndGet() == 3 =>
          noAnswer
      } {
        new Reconciliation(system).deleteTagViewForPersistenceIds(Set(pid), tag).futureValue
      }
      deletes.get shouldBe 6
      tagNumbers(tag, pid) shouldBe empty

      withEntity(pid)(persist(_, tagged(6, 6, tag): _*))
      tagNumbers(tag, pid) shouldBe numbered(1L to 6L)
    }
  }
}
