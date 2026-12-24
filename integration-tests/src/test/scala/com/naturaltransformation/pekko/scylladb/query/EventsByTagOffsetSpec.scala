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

package com.naturaltransformation.pekko.scylladb.query

import scala.concurrent.Future
import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.TestEntity.PersistAll
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.{EventEnvelope, NoOffset, Offset, Sequence}
import org.apache.pekko.stream.scaladsl.{Sink, Source}

/** An application saves the offset of the last event that it has processed, and goes on from there after a restart. */
class EventsByTagOffsetSpec extends ScyllaSpec(TagFixtures.Patient) with TagFixtures {

  /** Three persistence ids with two events per write. Many of the events have almost the same time. */
  private def persistMany(tag: String): Seq[EventEnvelope] = {
    val entities = List.fill(3)(start(newPid()))
    (1 to 4).foreach { round =>
      entities.foreach(_ ! PersistAll(List(s"$round-a", s"$round-b").map(Tagged(_, Set(tag)))))
      receiveN(entities.size, 60.seconds)
    }
    val all = currentEnvelopes(tag)
    all should have size 24
    all
  }

  /** Runs one query for each offset, all at the same time. */
  private def resume(
    offsets: Seq[Offset]
  )(query: (Offset, Int) => Source[EventEnvelope, Any]): Seq[Seq[EventEnvelope]] =
    Future
      .traverse(offsets.zipWithIndex) { case (offset, i) => query(offset, i).runWith(Sink.seq) }(
        implicitly,
        system.dispatcher
      )
      .futureValue

  "The offset of an event" must {

    "let a query go on right after that event" in {
      val tag       = newTag()
      val all       = persistMany(tag)
      val remaining = all.indices.map(i => all.drop(i + 1))

      resume(all.map(_.offset))((offset, _) => queries.currentEventsByTag(tag, offset)) shouldBe remaining
      resume(all.map(_.offset)) { (offset, i) =>
        queries.eventsByTag(tag, offset).take(remaining(i).size.toLong)
      } shouldBe remaining
    }

    "let a live query start after the last event" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persistTagged(entity, Set(tag), "1", "2")
      val last = currentEnvelopes(tag).last.offset

      withProbe(queries.eventsByTag(tag, last).map(_.event)) { probe =>
        probe.request(10).expectNoMessage(300.millis)
        persistTagged(entity, Set(tag), "3")
        persistTagged(start(newPid()), Set(tag), "of another persistence id")
        probe.expectNext("3", "of another persistence id")
      }
    }
  }

  "A time" must {

    "work as offset, and include the events of that millisecond" in {
      val tag   = newTag()
      val all   = persistMany(tag)
      val times = all.map(_.timestamp).distinct
      resume(times.map(queries.timeBasedUUIDFrom)) { (offset, _) =>
        queries.currentEventsByTag(tag, offset)
      } shouldBe times.map(time => all.dropWhile(_.timestamp < time))
    }

    "work as offset when it is long before the first event" in {
      val tag     = newTag()
      val all     = persistMany(tag)
      val first   = all.head.timestamp
      val offsets = List(1.milli, 1.hour, 2.days).map(age => queries.timeBasedUUIDFrom(first - age.toMillis))
      resume(offsets)((offset, _) => queries.currentEventsByTag(tag, offset)) shouldBe offsets.map(_ => all)
      resume(offsets)((offset, _) => queries.eventsByTag(tag, offset).take(24)) shouldBe offsets.map(_ => all)
    }

    "mean the first event when it is 0" in {
      queries.timeBasedUUIDFrom(0) shouldBe NoOffset
    }

    "work as offset when it is in the future, as with the clock of another node" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      val offset     = System.currentTimeMillis() + 2000
      persistTagged(entity, Set(tag), "too early")
      queries.currentEventsByTag(tag, queries.timeBasedUUIDFrom(offset)).runWith(Sink.seq).futureValue shouldBe empty

      withProbe(queries.eventsByTag(tag, queries.timeBasedUUIDFrom(offset)).map(_.event)) { probe =>
        probe.request(10)
        eventually(System.currentTimeMillis() should be > offset)
        persistTagged(entity, Set(tag), "after the offset")
        probe.expectNext("after the offset")
      }
    }
  }

  "An offset of another journal" must {
    "be refused" in {
      List(queries.currentEventsByTag(newTag(), Sequence(1)), queries.eventsByTag(newTag(), Sequence(1))).foreach {
        withProbe(_) { probe =>
          probe.request(1)
          val failure = probe.expectError()
          failure shouldBe an[IllegalArgumentException]
          failure.getMessage should include("does not support org.apache.pekko.persistence.query.Sequence offsets")
        }
      }
    }
  }
}
