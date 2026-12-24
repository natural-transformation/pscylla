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
import scala.concurrent.{blocking, ExecutionContext, Future}
import scala.util.control.NoStackTrace

import com.naturaltransformation.pekko.scylladb.TestEntity.{Persist, PersistAsync, Persisted}
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures, TestEntity}

import org.apache.pekko.actor.{ActorRef, PoisonPill, Props}
import org.apache.pekko.persistence.Recovery
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.NoOffset
import org.apache.pekko.testkit.TestProbe

object TagWritesOfStoppedActorsSpec {
  private case object Crash

  private class CrashingEntity(pid: String) extends TestEntity(pid, Recovery()) {
    override def receiveCommand: Receive = super.receiveCommand.orElse { case Crash =>
      throw new IllegalStateException("Crash of a test") with NoStackTrace
    }
  }
}

/**
 * A persistent actor can stop at any moment, also when the journal is still writing its events and tags. The next one
 * with the same persistence id must go on with the right numbers.
 */
class TagWritesOfStoppedActorsSpec extends ScyllaSpec(TagFixtures.Patient) with TagFixtures {
  import TagWritesOfStoppedActorsSpec._

  private val eventsPerRound = 5

  private def eventsOf(round: Int): Seq[String] = (1 to eventsPerRound).map(n => s"$round-$n")

  /**
   * Persists one event, and more events without waiting for them. Then it stops the actor. That happens at different
   * moments: before the events are stored, before their tags are written, or later.
   */
  private def stopDuringWrite(pid: String, tag: String, round: Int): Unit = {
    val probe  = TestProbe()
    val entity = probe.watch(system.actorOf(TestEntity.props(pid)))
    entity.tell(Persist(List(Tagged(eventsOf(round).head, Set(tag)))), probe.ref)
    probe.expectMsg(60.seconds, Persisted)
    entity.tell(PersistAsync(eventsOf(round).tail.map(Tagged(_, Set(tag)))), ActorRef.noSender)
    probe.expectNoMessage((round % 5).millis)
    entity ! PoisonPill
    // The journal has got all events by then.
    probe.expectTerminated(entity, 30.seconds)
  }

  "Tagged events" must {

    "have numbers without gaps when their actor stops during writes, and starts again at once" in {
      val (pid, tag) = (newPid(), newTag())
      val rounds     = 1 to 25
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        probe.request(1000)
        rounds.foreach(stopDuringWrite(pid, tag, _))

        val expected = rounds.flatMap(eventsOf)
        stateOf(start(pid)).events shouldBe expected
        tagNumbers(tag, pid) shouldBe numbered(1L to expected.size.toLong)
        probe.expectNextN(expected.size) shouldBe expected
        probe.expectNoMessage(300.millis)
      }
    }

    "not be mixed up when many actors with the same tag stop during writes" in {
      val (pids, tag) = (List.fill(8)(newPid()), newTag())
      val rounds      = 1 to 8
      Future
        .traverse(pids)(pid => Future(blocking(rounds.foreach(stopDuringWrite(pid, tag, _))))(ExecutionContext.global))(
          implicitly,
          ExecutionContext.global
        )
        .futureValue

      val expected = rounds.flatMap(eventsOf)
      pids.foreach { pid =>
        stateOf(start(pid)).events shouldBe expected
        tagNumbers(tag, pid) shouldBe numbered(1L to expected.size.toLong)
      }
      val delivered = currentEnvelopes(tag).groupMap(_.persistenceId)(_.event)
      delivered.keySet shouldBe pids.toSet
      delivered.values.foreach(_ shouldBe expected)
    }

    "have numbers without gaps when their actor crashes during writes" in {
      val (pid, tag) = (newPid(), newTag())
      val rounds     = 1 to 15
      val entity     = system.actorOf(Props(new CrashingEntity(pid)))
      rounds.foreach { round =>
        persistTagged(entity, Set(tag), eventsOf(round).head)
        entity.tell(PersistAsync(eventsOf(round).tail.map(Tagged(_, Set(tag)))), ActorRef.noSender)
        entity ! Crash
      }

      val expected = rounds.flatMap(eventsOf)
      stateOf(entity).events shouldBe expected
      tagNumbers(tag, pid) shouldBe numbered(1L to expected.size.toLong)
      currentEventsOfTag(tag) shouldBe expected
    }
  }
}
