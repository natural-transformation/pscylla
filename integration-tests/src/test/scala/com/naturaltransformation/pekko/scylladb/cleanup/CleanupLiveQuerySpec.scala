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

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, StoredRows, TagFixtures}

import org.apache.pekko.persistence.query.NoOffset

/** A persistence id is used again after its events have been deleted, and queries of its tag are still running. */
class CleanupLiveQuerySpec
    extends ScyllaSpec(TagFixtures.Patient + "pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 200ms")
    with StoredRows
    with TagFixtures {

  "A live query" must {
    // It drops events with numbers that it has seen before. So the numbers must not start with 1 again.
    "deliver the new events" in {
      val (pid, tag) = (newPid(), newTag())
      withEntity(pid)(persist(_, tagged(1, 3, tag): _*))
      awaitTagProgress(pid, tag, 3)
      eventually(scannedTo(pid) shouldBe Some(3))
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(100).expectNext("e-1", "e-2", "e-3")

        newCleanup().deleteAll(pid, neverUsePersistenceIdAgain = false).futureValue
        withEntity(pid)(persist(_, tagged(4, 8, tag): _*))
        probe.expectNextN(List("e-4", "e-5", "e-6", "e-7", "e-8"))
      }
      // A new query sees only these.
      currentEventsOfTag(tag) shouldBe (4 to 8).map(nr => s"e-$nr")
    }
  }
}
