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

import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.TestEntity.PersistAll
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.journal.Tagged

/**
 * The tag_scanning table saves for each persistence id where the next recovery starts to look for missing tag writes. It
 * must never be after an event that has not been written for its tags. Nobody would find that event again.
 */
class TagScanningSpec
    extends ScyllaSpec(TagFixtures.Patient + """
      pekko.persistence.scylladb.events-by-tag {
        scanning-flush-interval = 200ms
        # The tag writers keep events for a while. This is what they also do when the database is slow.
        flush-interval = 2s
      }
    """)
    with TagFixtures {

  private def storedMessages(pid: String): Int =
    cql(s"SELECT sequence_nr FROM $keyspace.messages WHERE persistence_id = ? AND partition_nr = 0", pid).size

  /** Persists three events, and stops the actor before they are in the tag_views table. */
  private def stopBeforeTagWrite(pid: String, tag: String): Unit = {
    val entity = start(pid)
    entity ! PersistAll(List("1", "2", "3").map(Tagged(_, Set(tag))))
    eventually(storedMessages(pid) shouldBe 3)
    expectNoMessage(200.millis) // The tag writer gets the events right after that, and keeps them.
    stop(entity)
  }

  "The tag_scanning table" must {

    "get the last sequence number of every persistent actor, also when the last event has no tags" in {
      val tag      = newTag()
      val entities = List.fill(30)(newPid()).map(pid => pid -> start(pid))
      entities.foreach { case (_, entity) => entity ! PersistAll(List(Tagged("1", Set(tag)), "2")) }
      receiveN(entities.size, 60.seconds)

      entities.foreach { case (pid, _) => eventually(scannedTo(pid) shouldBe Some(2)) }
    }

    "not skip events that were not written because their actor stopped" in {
      val (pid, other, tag) = (newPid(), newPid(), newTag())
      stopBeforeTagWrite(pid, tag)

      // Positions of that time are saved before this one.
      persist(start(other), "untagged")
      eventually(scannedTo(other) shouldBe Some(1))

      persistTagged(start(pid), Set(tag), "4")
      tagNumbers(tag, pid) shouldBe numbered(1L to 4L)
      currentEventsOfTag(tag) shouldBe List("1", "2", "3", "4")
    }
  }

  "The next recovery" must {

    "not wait for tag writes that were dropped because the actor stopped" in {
      val (pid, tag) = (newPid(), newTag())
      stopBeforeTagWrite(pid, tag)

      val before = System.nanoTime()
      start(pid)
      // Nobody answers a dropped write. Then it takes 10 seconds until the wait is given up.
      (System.nanoTime() - before).nanos should be < 9.seconds
      tagNumbers(tag, pid) shouldBe numbered(1L to 3L)
    }
  }
}
