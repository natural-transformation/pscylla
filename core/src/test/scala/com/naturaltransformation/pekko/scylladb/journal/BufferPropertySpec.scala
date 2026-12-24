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

import com.naturaltransformation.pekko.scylladb.journal.FakeTagStorage.eventAt
import com.naturaltransformation.pekko.scylladb.{PersistenceId, Second, TagPidSequenceNr}

import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.testkit.{TestKit, TestProbe}

import org.scalacheck.Gen
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

object BufferPropertySpec {
  type Numbered = (PersistenceId, TagPidSequenceNr)

  sealed trait Step

  /** Events of a persistence id arrive. The gaps are the milliseconds between them. */
  final case class Write(pid: PersistenceId, gaps: List[Int]) extends Step

  /** The flush interval is over. */
  case object Flush extends Step

  case object WriteSucceeds extends Step
  case object WriteFails    extends Step

  /** The persistent actor has stopped, so its events are dropped. */
  final case class Drop(pid: PersistenceId) extends Step
}

/** Uses buffers in the same way as [[TagWriter]], with random events, failures and restarts of persistent actors. */
class BufferPropertySpec extends AnyWordSpec with Matchers with ScalaCheckPropertyChecks with BeforeAndAfterAll {
  import BufferPropertySpec._

  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 2000)

  implicit val system: ActorSystem = ActorSystem("BufferPropertySpec")

  override protected def afterAll(): Unit = TestKit.shutdownActorSystem(system)

  private val maxSteps   = 60
  private val allSenders = List.fill(maxSteps)(TestProbe().ref)

  /**
   * A tag writer without an actor.
   *
   * @param clocks number and time of the last event of each persistence id
   * @param unwritten the events that have been added, and have not been written or dropped
   * @param written the events that have been written, in that order
   * @param batch the events of the write that is in progress
   * @param senders one for each write that follows
   * @param writes the events that each sender wants to be told about
   */
  private final case class Writer(
    buffer: Buffer,
    clocks: Map[PersistenceId, (TagPidSequenceNr, Long)],
    unwritten: Set[Numbered] = Set.empty,
    written: Vector[Numbered] = Vector.empty,
    batch: Option[Vector[Numbered]] = None,
    senders: List[ActorRef] = allSenders,
    writes: Map[ActorRef, Vector[Numbered]] = Map.empty,
    told: Vector[ActorRef] = Vector.empty
  ) {

    def run(step: Step): Writer = {
      val next = (step, batch) match {
        case (Write(pid, gaps), _)       => add(pid, gaps)
        case (Flush, None)               => if (buffer.nonEmpty) startWrite else this
        case (WriteSucceeds, Some(done)) => succeeded(done)
        case (WriteFails, Some(_))       => copy(buffer = buffer.writeFailed(), batch = None)
        case (Drop(pid), None)           => copy(buffer = buffer.remove(pid)).forget(pid)
        case (Drop(pid), Some(_))        => copy(buffer = buffer.removeDuringWrite(pid)).forget(pid)
        case _                           => this
      }
      next.check()
      next
    }

    private def add(pid: PersistenceId, gaps: List[Int]): Writer = {
      val events = gaps.scanLeft(clocks(pid)) { case ((number, time), gap) => (number + 1, time + gap) }.tail
      val sender = senders.head
      val write  =
        AwaitingWrite(events.map { case (number, time) => eventAt(time, pid, number, Second) -> number }, Some(sender))
      val added = copy(
        clocks = clocks.updated(pid, events.last),
        unwritten = unwritten ++ numbersOf(Vector(write)),
        senders = senders.tail,
        writes = writes.updated(sender, numbersOf(Vector(write)))
      )
      if (batch.isDefined) added.copy(buffer = buffer.addPending(write))
      else added.copy(buffer = buffer.add(write)).writeIfRequired
    }

    private def writeIfRequired: Writer = if (buffer.shouldWrite()) startWrite else this

    private def startWrite: Writer = {
      TagWriter.summarize(buffer.nextBatch) // fails if the events are not in order
      copy(batch = Some(numbersOf(buffer.nextBatch)))
    }

    private def succeeded(done: Vector[Numbered]): Writer = {
      val answered = buffer.nextBatch.flatMap(_.ack)
      // nobody is told before all events of the write are there
      answered.foreach(sender => (written ++ done) should contain allElementsOf writes(sender))
      copy(
        buffer = buffer.writeComplete(),
        unwritten = unwritten -- done,
        written = written ++ done,
        batch = None,
        told = told ++ answered
      ).writeIfRequired
    }

    private def forget(pid: PersistenceId): Writer =
      copy(unwritten = unwritten.filterNot(_._1 == pid), writes = writes.filterNot(_._2.head._1 == pid))

    private def check(): Unit = {
      val held = numbersOf(buffer.nextBatch ++ buffer.pending)
      withClue("no event is lost or duplicated: ")(held should contain theSameElementsAs unwritten)
      buffer.size shouldBe held.size
      inOrder(held)
      withClue("size of the next batch: ")(numbersOf(buffer.nextBatch).size should be <= buffer.batchSize)
      withClue("time buckets of the next batch: ")(
        buffer.nextBatch.flatMap(_.events).map(_._1.timeBucket).distinct.size should be <= 1
      )
      if (batch.isEmpty && buffer.pending.nonEmpty) buffer.nextBatch should not be empty
    }

    /** Lets all writes succeed until nothing is left. */
    def finished: Writer = {
      val last = (1 to maxSteps * 10).foldLeft(this)((writer, _) => writer.run(Flush).run(WriteSucceeds))
      last.buffer shouldBe Buffer.empty(buffer.batchSize)
      last.unwritten shouldBe empty
      inOrder(last.written)
      last.told.distinct shouldBe last.told
      last.told should contain allElementsOf last.writes.keys
      last
    }
  }

  private def numbersOf(writes: Vector[AwaitingWrite]): Vector[Numbered] =
    writes.flatMap(write => write.events.map { case (_, number) => write.persistenceId -> number })

  private def inOrder(events: Vector[Numbered]): Unit =
    events.groupMap(_._1)(_._2).foreach { case (pid, numbers) =>
      withClue(s"order of the events of $pid: ")(numbers shouldBe numbers.distinct.sorted)
    }

  // ---- generators ----

  private val pids = List("p1", "p2", "p3")

  private def steps(gap: Gen[Int]): Gen[List[Step]] = {
    val step: Gen[Step] = Gen.frequency(
      8 -> Gen.zip(Gen.oneOf(pids), Gen.choose(1, 6).flatMap(Gen.listOfN(_, gap))).map(Write.apply),
      2 -> Gen.const(Flush),
      5 -> Gen.const(WriteSucceeds),
      2 -> Gen.const(WriteFails),
      1 -> Gen.oneOf(pids).map(Drop(_))
    )
    Gen.choose(0, maxSteps).flatMap(Gen.listOfN(_, step))
  }

  /** The tag writer gets the writes of different persistence ids in any order, so each one has a clock of its own. */
  private val clocks: Gen[Map[PersistenceId, (TagPidSequenceNr, Long)]] =
    Gen
      .listOfN(pids.size, Gen.choose(0L, 2000L))
      .map(times => pids.zip(times.map(1700000000000L + _).map(0L -> _)).toMap)

  "A buffer" must {

    "write every event once and in order, in batches that are not too large and for one time bucket" in {
      val gaps = Gen.oneOf(Gen.choose(1, 5), Gen.choose(1, 600))
      forAll(Gen.choose(1, 8), clocks, steps(gaps)) { (batchSize, clocks, steps) =>
        steps.foldLeft(Writer(Buffer.empty(batchSize), clocks))(_ run _).finished
      }
    }

    "do the same for events that were written by nodes with different clocks" in {
      // A persistence id can move to a node with a clock that is behind. Then its next event has an earlier time.
      forAll(Gen.choose(1, 8), clocks, steps(gap = Gen.choose(-600, 600))) { (batchSize, clocks, steps) =>
        steps.foldLeft(Writer(Buffer.empty(batchSize), clocks))(_ run _).finished
      }
    }
  }
}
