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

import scala.concurrent.Future

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, StoredRows, TestEntity}

import org.apache.pekko.persistence.DeleteMessagesSuccess
import org.apache.pekko.testkit.EventFilter

/** A dry run only logs what it would delete. */
class CleanupDryRunSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb.events-by-tag.scanning-flush-interval = 1h
      # The configuration of logback hides messages of this level.
      pekko.loglevel = INFO
      pekko.use-slf4j = off
    """)
    with StoredRows {

  /** @param logs how many deletes it logs in a dry run */
  private case class Operation(name: String, logs: Int)(val run: (Cleanup, String) => Future[Any])

  private val later = System.currentTimeMillis() + 3600000

  /** Every method that deletes something. */
  private val operations = List(
    Operation("deleteBeforeSnapshot", 1)(_.deleteBeforeSnapshot(_, 1)),
    Operation("deleteBeforeSnapshot with a time", 1)(_.deleteBeforeSnapshot(_, 1, later)),
    Operation("deleteAllSnapshots", 1)(_.deleteAllSnapshots(_)),
    Operation("deleteAllSnapshots of a list", 1)((cleanup, pid) => cleanup.deleteAllSnapshots(List(pid))),
    Operation("deleteEventsTo", 1)(_.deleteEventsTo(_, 3)),
    Operation("deleteAllEvents", 1)(_.deleteAllEvents(_, neverUsePersistenceIdAgain = false)),
    Operation("deleteAllEvents forever", 1)(_.deleteAllEvents(_, neverUsePersistenceIdAgain = true)),
    Operation("deleteAllEvents of a list", 1)((cleanup, pid) => cleanup.deleteAllEvents(List(pid), true)),
    Operation("deleteAllTaggedEvents", 2)(_.deleteAllTaggedEvents(_)),
    Operation("deleteAllTaggedEvents of a list", 2)((cleanup, pid) => cleanup.deleteAllTaggedEvents(List(pid))),
    Operation("cleanupBeforeSnapshot", 2)(_.cleanupBeforeSnapshot(_, 1)),
    Operation("cleanupBeforeSnapshot with a time", 2)(_.cleanupBeforeSnapshot(_, 1, later)),
    Operation("cleanupBeforeSnapshot of a list", 2)((cleanup, pid) => cleanup.cleanupBeforeSnapshot(List(pid), 1)),
    Operation("cleanupBeforeSnapshot of a list with a time", 2) { (cleanup, pid) =>
      cleanup.cleanupBeforeSnapshot(List(pid), 1, later)
    },
    Operation("deleteAll", 4)(_.deleteAll(_, neverUsePersistenceIdAgain = true)),
    Operation("deleteAll of a list", 4)((cleanup, pid) => cleanup.deleteAll(List(pid), true))
  )

  /** An entity that has rows in every table. */
  private def newEntity(): String = {
    val pid = newPid()
    withEntity(pid) { entity =>
      persist(entity, tagged(1, 3, "tag-a", "tag-b"): _*)
      takeSnapshot(entity)
      persist(entity, tagged(4, 5, "tag-b"): _*)
      takeSnapshot(entity)
      entity ! TestEntity.DeleteTo(1)
      expectMsgType[DeleteMessagesSuccess]
    }
    cql(s"INSERT INTO $keyspace.tag_scanning (persistence_id, sequence_nr) VALUES (?, ?)", pid, 5L)
    awaitTagProgress(pid, "tag-a", 3)
    awaitTagProgress(pid, "tag-b", 5)
    stored(pid).keySet shouldBe Set(
      "messages",
      "metadata",
      "all_persistence_ids",
      "tag_views",
      "tag_write_progress",
      "tag_scanning",
      "snapshots"
    )
    pid
  }

  "A dry run" must {

    operations.foreach { operation =>
      s"change nothing with ${operation.name}" in {
        val pid    = newEntity()
        val before = stored(pid)
        EventFilter.info(start = "dry run: ", occurrences = operation.logs).intercept {
          operation.run(newCleanup("dry-run = on"), pid).futureValue
        }
        stored(pid) shouldBe before

        // Otherwise it is no surprise that nothing has changed.
        operation.run(newCleanup(), pid).futureValue
        stored(pid) should not be before
      }
    }

    "be the default" in {
      val pid    = newEntity()
      val before = stored(pid)
      new Cleanup(system).deleteAll(pid, neverUsePersistenceIdAgain = true).futureValue
      stored(pid) shouldBe before
    }

    "return which snapshot would be the oldest one" in {
      val pid = newEntity()
      newCleanup("dry-run = on").deleteBeforeSnapshot(pid, 1).futureValue.map(_.sequenceNr) shouldBe Some(5)
    }
  }
}
