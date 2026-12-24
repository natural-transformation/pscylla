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

import com.naturaltransformation.pekko.scylladb.TestEntity
import com.naturaltransformation.pekko.scylladb.TestEntity.State

import org.apache.pekko.actor.ActorRef
import org.apache.pekko.persistence.DeleteMessagesSuccess

import org.scalacheck.{Gen, Shrink}
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

object JournalHistorySpec {

  sealed trait Step

  /** One atomic write with this many events, or fewer when it would span three partitions. */
  final case class Atomic(size: Int) extends Step

  /** Many events at once, which the journal may split. */
  final case class Async(size: Int) extends Step

  /** Deletes all events but the last ones. */
  final case class DeleteAllBut(count: Int) extends Step
  case object DeleteEverything              extends Step
  case object TakeSnapshot                  extends Step
  case object Restart                       extends Step

  /**
   * What a persistent actor and its journal should look like. Events are named after their sequence numbers.
   *
   * @param known the events that the running actor knows
   * @param replayed how many of them came from the journal when the actor started
   * @param snapshot sequence number and content of the last snapshot
   */
  final case class Model(
    last: Int = 0,
    deletedTo: Int = 0,
    known: Vector[Int] = Vector.empty,
    replayed: Int = 0,
    snapshot: (Int, Vector[Int]) = (0, Vector.empty)
  ) {
    def persisted(count: Int): Model = copy(last = last + count, known = known ++ (last + 1 to last + count))
    def deleted(to: Int): Model      = copy(deletedTo = math.max(deletedTo, to))
    def saved: Model                 = copy(snapshot = (last, known))
    def restarted: Model             = {
      val fromJournal = math.max(deletedTo, snapshot._1) + 1 to last
      copy(known = snapshot._2 ++ fromJournal, replayed = fromJournal.size)
    }
  }

  private val step: Gen[Step] = Gen.frequency(
    4 -> Gen.choose(1, 8).map(Atomic(_)),
    2 -> Gen.choose(1, 20).map(Async(_)),
    2 -> Gen.choose(0, 12).map(DeleteAllBut(_)),
    1 -> Gen.const(DeleteEverything),
    2 -> Gen.const(TakeSnapshot),
    4 -> Gen.const(Restart)
  )

  val history: Gen[List[Step]] = Gen.choose(3, 15).flatMap(Gen.listOfN(_, step))
}

/** Compares the journal with a simple model, for random histories of a persistent actor. */
abstract class JournalHistory(partitionSize: Int, overrides: String = "")
    extends JournalSuite(s"""
      $overrides
      pekko.persistence.scylladb.journal {
        target-partition-size = $partitionSize
        max-message-batch-size = 4
        replay-batch-size = 3
      }
      datastax-java-driver.basic.request.page-size = 2
    """)
    with ScalaCheckPropertyChecks {
  import JournalHistorySpec._

  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 30)

  // Don't look for a shorter history after a failure. That takes long with a real database.
  private implicit val noShrink: Shrink[List[Step]] = Shrink.shrinkAny

  /** The largest atomic write that is possible now. It ends with the partition after the one where it starts. */
  private def maxSize(model: Model): Int = (model.last / partitionSize + 2) * partitionSize - model.last

  private def check(entity: ActorRef, pid: String, model: Model): Unit = {
    stateOf(entity) shouldBe State(events(model.known), model.replayed, model.last.toLong)
    currentEvents(pid) shouldBe events(model.deletedTo + 1 to model.last)
  }

  private def deleteTo(entity: ActorRef, sequenceNr: Long): Unit = {
    entity ! TestEntity.DeleteTo(sequenceNr)
    expectMsg(DeleteMessagesSuccess(sequenceNr))
  }

  /** Does the same with the actor and with the model. */
  private def run(pid: String)(running: (ActorRef, Model), step: Step): (ActorRef, Model) = {
    val (entity, model) = running
    step match {
      case Atomic(wanted) =>
        val size = math.min(wanted, maxSize(model))
        persistAll(entity, events(model.last + 1 to model.last + size))
        (entity, model.persisted(size))
      case Async(size) =>
        persistAsync(entity, events(model.last + 1 to model.last + size))
        (entity, model.persisted(size))
      case DeleteAllBut(count) =>
        val to = math.max(0, model.last - count)
        deleteTo(entity, to.toLong)
        (entity, model.deleted(to))
      case DeleteEverything =>
        deleteTo(entity, Long.MaxValue)
        (entity, model.deleted(model.last))
      case TakeSnapshot =>
        takeSnapshot(entity)
        (entity, model.saved)
      case Restart =>
        stop(entity)
        val next = start(pid)
        check(next, pid, model.restarted)
        (next, model.restarted)
    }
  }

  "The journal" must {
    s"recover the right state after any history, with $partitionSize events per partition" in {
      forAll(history) { steps =>
        val pid         = newPid()
        val (entity, _) = (steps :+ Restart).foldLeft((start(pid), Model()))(run(pid))
        stop(entity)
      }
    }
  }
}

class JournalHistorySpec extends JournalHistory(partitionSize = 4)

/** Every event has a partition of its own, unless it is part of an atomic write with two events. */
class JournalHistorySinglePartitionsSpec extends JournalHistory(partitionSize = 1, JournalSuite.withoutTags)
