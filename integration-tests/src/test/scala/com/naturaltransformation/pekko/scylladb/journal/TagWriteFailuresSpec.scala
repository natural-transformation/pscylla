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

import com.naturaltransformation.pekko.scylladb.TestEntity.{Persist, PersistAll, Persisted}
import com.naturaltransformation.pekko.scylladb.schema.JournalSchema
import com.naturaltransformation.pekko.scylladb.{PluginSettings, ScyllaSpec, TagFixtures}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.event.Logging
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.NoOffset
import org.apache.pekko.testkit.{EventFilter, TestProbe}

/** What happens when the tables for tags can't be used for a while, although the messages table can. */
class TagWriteFailuresSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb.journal {
        circuit-breaker.call-timeout = 120s
        # Otherwise the journal answers in the order of the requests. Then one slow write holds back the answers for all.
        write-response-global-order = off
      }
      pekko.persistence.scylladb.events-by-tag {
        # It can take long to create a table when the server is busy.
        tag-write-timeout = 100s
        scanning-flush-interval = 200ms
        flush-interval = 50ms
        retries.min-backoff = 100ms
      }
    """)
    with TagFixtures {

  private lazy val schema = new JournalSchema(PluginSettings(system))

  /** The database refuses to use a table that doesn't exist. The table is empty when it is back. */
  private def without(table: String, create: String)(test: => Unit): Unit = {
    cql(s"DROP TABLE $keyspace.$table")
    try test
    finally cql(create)
  }

  /** Waits for a warning. It can come several times, and an EventFilter without `occurrences` doesn't wait at all. */
  private def expectWarning(start: String)(cause: => Unit): Unit = {
    val probe = TestProbe()
    system.eventStream.subscribe(probe.ref, classOf[Logging.Warning])
    cause
    probe.fishForMessage(60.seconds) { case Logging.Warning(_, _, message) => message.toString.startsWith(start) }
    system.eventStream.unsubscribe(probe.ref)
  }

  private def withNode(overrides: String)(test: ActorSystem => Unit): Unit = {
    val node = anotherNode(s"pekko.persistence.scylladb.events-by-tag { $overrides }")
    try test(node)
    finally shutdown(node, duration = 30.seconds)
  }

  /** Positions of the tag_scanning table are saved some time after the tag writes. This waits until that is done. */
  private def waitForSavedPositions(in: ActorSystem = system): Unit = {
    val other = newPid()
    persist(start(other, in = in), "untagged")
    eventually(scannedTo(other) shouldBe Some(1))
  }

  "An event whose tags can't be written" must {

    "stop its actor, and get its tags in the next recovery" in {
      val (pid, tag) = (newPid(), newTag())
      withNode("tag-write-timeout = 3s") { node =>
        val entity = start(pid, in = node)
        val other  = start(newPid(), in = node)
        without("tag_views", schema.createTagViews) {
          watch(entity)
          entity ! Persist(List(Tagged("1", Set(tag)), Tagged("never persisted", Set(tag))))
          // Events without tags are not affected.
          val probe = TestProbe()
          other.tell(Persist(List("untagged")), probe.ref)
          probe.expectMsg(60.seconds, Persisted)
          expectTerminated(entity, 60.seconds)
        }
      }
      currentEvents(pid) shouldBe List("1")

      persistTagged(start(pid), Set(tag), "2")
      tagNumbers(tag, pid) shouldBe numbered(1L to 2L)
      currentEventsOfTag(tag) shouldBe List("1", "2")
    }

    "get its tags without a restart, when that is possible again in time" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      without("tag_views", schema.createTagViews) {
        expectWarning("Writing tags has failed") {
          entity ! Persist(List(Tagged("1", Set(tag)), Tagged("2", Set(tag))))
        }
      }
      expectMsg(60.seconds, Persisted)
      tagNumbers(tag, pid) shouldBe numbered(1L to 2L)
    }
  }

  "A tag write that fails" must {
    "not be tried again without a pause" in {
      // With an interval of 0 tags are written as soon as possible. That is the default.
      withNode("flush-interval = 0ms, tag-write-timeout = 3s") { node =>
        val entity   = start(newPid(), in = node)
        val warnings = TestProbe()(node)
        node.eventStream.subscribe(warnings.ref, classOf[Logging.Warning])
        without("tag_views", schema.createTagViews) {
          watch(entity)
          entity ! Persist(List(Tagged("1", Set(newTag()))))
          expectTerminated(entity, 60.seconds)
        }
        val attempts = warnings.receiveWhile(max = 1.second, idle = 200.millis) { case Logging.Warning(_, _, message) =>
          message.toString
        }
        // It is tried again for three seconds, with 100 ms in between.
        attempts.count(_.startsWith("Writing tags has failed")) should (be > 1 and be < 50)
      }
    }
  }

  "An event that is refused because the buffer of the tag writer is full" must {

    "stop its actor, and get its tags in the next recovery" in {
      val (pid, tag) = (newPid(), newTag())
      // This tag writer waits for more events, and never writes.
      withNode("max-buffer-size = 5, flush-interval = 1h") { node =>
        val busy   = newPid()
        val entity = start(pid, in = node)
        start(busy, in = node) ! PersistAll((1 to 5).map(Tagged(_, Set(tag))))
        eventually(storedMessages(busy) shouldBe 5)
        expectNoMessage(200.millis) // The tag writer gets the events right after that.

        watch(entity)
        entity ! PersistAll(List("1", "2", "3").map(Tagged(_, Set(tag))))
        expectTerminated(entity, 60.seconds)
        waitForSavedPositions(in = node)
      }
      persistTagged(start(pid), Set(tag), "4")
      tagNumbers(tag, pid) shouldBe numbered(1L to 4L)
      currentEventsOfTag(tag) shouldBe List("1", "2", "3", "4")
    }
  }

  "A tag whose progress could not be saved" must {

    "still get the right numbers after the next recovery" in {
      val (pid, a, b) = (newPid(), newTag(), newTag())
      val entity      = start(pid)
      without("tag_write_progress", schema.createTagWriteProgress) {
        // The event is in the tag_views table, so the actor goes on.
        EventFilter.warning(pattern = "Tag progress write has failed.*", occurrences = 1).intercept {
          persistTagged(entity, Set(a), "1")
        }
      }
      // The progress of this tag is saved.
      persistTagged(entity, Set(b), "2")
      waitForSavedPositions()
      stop(entity)

      persistTagged(start(pid), Set(a, b), "3")
      tagNumbers(a, pid) shouldBe numbered(List(1, 3))
      tagNumbers(b, pid) shouldBe numbered(List(2, 3))
      currentEventsOfTag(a) shouldBe List("1", "3")
    }
  }

  "A live query by tag" must {

    "go on after the database has refused its queries" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(10)
        persistTagged(entity, Set(tag), "1")
        probe.expectNext("1")
        without("tag_views", schema.createTagViews) {
          expectWarning(s"Query of tag [$tag] failed")(())
        }
        persistTagged(entity, Set(tag), "2")
        probe.expectNext("2")
      }
    }
  }
}
