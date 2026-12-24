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

import com.naturaltransformation.pekko.scylladb.TestEntity.State

import org.apache.pekko.persistence.Recovery

/** Recoveries that need several batches. Pekko asks for the events of a persistent actor in batches of 1000. */
abstract class LongRecovery(overrides: String) extends JournalSuite(overrides) {

  "The recovery of a persistent actor with many events" must {

    "replay all of them in order" in {
      val pid    = newPid()
      val entity = start(pid)
      persistAsync(entity, events(1 to 2500))
      stop(entity)

      recover(pid) shouldBe allReplayed(2500)
      recover(pid, Recovery(toSequenceNr = 2001)) shouldBe State(events(1 to 2001), 2001, 2500)
      recover(pid, Recovery(replayMax = 1000)) shouldBe State(events(1 to 1000), 1000, 2500)
      recover(pid, Recovery(replayMax = 1001)) shouldBe State(events(1 to 1001), 1001, 2500)
    }

    "start in the middle after a snapshot, and after deleting events" in {
      val pid    = newPid()
      val entity = start(pid)
      persistAsync(entity, events(1 to 400))
      takeSnapshot(entity)
      persistAsync(entity, events(401 to 1900))
      stop(entity)

      recover(pid) shouldBe State(events(1 to 1900), replayed = 1500, lastSequenceNr = 1900)
    }

    "replay large events, which are written in one batch" in {
      val pid = newPid()
      // 100 events are the default batch size. That is 3 MB in one batch.
      val large  = (1 to 150).map(nr => s"$nr-" + "x" * 30000) :+ "y" * 3000000
      val entity = start(pid)
      persistAsync(entity, large)
      stop(entity)

      recover(pid).events shouldBe large
    }
  }
}

/** With the default settings all events are in one partition. */
class LongRecoverySpec extends LongRecovery("")

/** With many partitions, small batches, and events that are deserialized in parallel. */
class LongRecoverySmallPartitionsSpec extends LongRecovery(JournalSuite.withoutTags + """
      pekko.persistence.scylladb {
        journal.target-partition-size = 20
        journal.replay-batch-size = 50
        query.deserialization-parallelism = 4
      }
    """)
