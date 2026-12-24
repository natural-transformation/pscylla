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

import scala.concurrent.{ExecutionContext, Future, Promise}

import com.naturaltransformation.pekko.scylladb.PropertyChecks

import org.scalacheck.Gen
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class DeleteQueueSpec extends AnyWordSpec with Matchers with PropertyChecks {

  // Everything runs on the thread of the test, so there is no need to wait for anything.
  private implicit val ec: ExecutionContext = ExecutionContext.parasitic

  /** A queue with deletes that run until the test completes them. */
  private class Deletes {
    private var running               = Map.empty[(String, Long), Promise[Unit]]
    var started: List[(String, Long)] = Nil
    private var limits                = Map.empty[String, () => Long]

    /** Whether two deletes of the same persistence id have been running at the same time. */
    var overlapped: Boolean = false

    // Does what the journal does: it tells the queue when a delete has ended.
    private val queue: DeleteQueue = new DeleteQueue(run, finished(_))

    private def finished(persistenceId: String): Unit = queue.finished(persistenceId)

    private def run(persistenceId: String, toSequenceNr: Long, limit: () => Long): Future[Unit] = {
      overlapped ||= isRunning(persistenceId)
      started :+= persistenceId -> toSequenceNr
      limits = limits.updated(persistenceId, limit)
      val promise = Promise[Unit]()
      running = running.updated(persistenceId -> toSequenceNr, promise)
      promise.future
    }

    def isRunning(persistenceId: String): Boolean = running.keys.exists(_._1 == persistenceId)

    def enqueue(persistenceId: String, toSequenceNr: Long): Future[Unit] = queue.enqueue(persistenceId, toSequenceNr)

    /** The last sequence number that the running delete may include now. */
    def limitOf(persistenceId: String): Long = limits(persistenceId)()

    def beforeWrite(persistenceId: String, sequenceNr: Long): Unit = queue.beforeWrite(persistenceId, sequenceNr)

    def finishedAfter(persistenceId: String, sequenceNr: Long): Boolean =
      queue.finishedAfter(persistenceId, sequenceNr).isCompleted

    def succeed(persistenceId: String, toSequenceNr: Long): Unit = take(persistenceId, toSequenceNr).success(())

    def fail(persistenceId: String, toSequenceNr: Long, failure: Throwable): Unit =
      take(persistenceId, toSequenceNr).failure(failure)

    private def take(persistenceId: String, toSequenceNr: Long): Promise[Unit] = {
      val promise = running(persistenceId -> toSequenceNr)
      running = running.removed(persistenceId -> toSequenceNr)
      promise
    }
  }

  private val failure = new RuntimeException("write timeout")

  "The deletes of a persistence id" must {

    "run one after the other" in {
      val deletes = new Deletes
      val results = List(1L, 2L).map(deletes.enqueue("a", _))
      deletes.started shouldBe List("a" -> 1L)
      deletes.succeed("a", 1)
      deletes.started shouldBe List("a" -> 1L, "a" -> 2L)
      results.map(_.isCompleted) shouldBe List(true, false)
      deletes.succeed("a", 2)
      results.map(_.value.get.isSuccess) shouldBe List(true, true)

      // Nothing is left, so the next one can run right away.
      deletes.enqueue("a", 3)
      deletes.started.last shouldBe "a" -> 3L
    }

    "not wait for those of another persistence id" in {
      val deletes = new Deletes
      deletes.enqueue("a", 1)
      deletes.enqueue("b", 5)
      deletes.started shouldBe List("a" -> 1L, "b" -> 5L)
    }

    "be merged while they wait, because the highest sequence number includes the others" in {
      val deletes = new Deletes
      val first   = deletes.enqueue("a", 1)
      val waiting = List(3L, 7L, 5L).map(deletes.enqueue("a", _))
      deletes.succeed("a", 1)
      first.value.get.isSuccess shouldBe true
      deletes.started shouldBe List("a" -> 1L, "a" -> 7L)
      waiting.map(_.isCompleted) shouldBe List(false, false, false)

      // These come too late for that one.
      val later = List(8L, Long.MaxValue, 9L).map(deletes.enqueue("a", _))
      deletes.succeed("a", 7)
      waiting.map(_.value.get.isSuccess) shouldBe List(true, true, true)
      deletes.started.last shouldBe "a" -> Long.MaxValue
      deletes.succeed("a", Long.MaxValue)
      later.map(_.value.get.isSuccess) shouldBe List(true, true, true)
    }

    "fail together when they have been merged" in {
      val deletes = new Deletes
      deletes.enqueue("a", 1)
      val waiting = List(2L, 3L).map(deletes.enqueue("a", _))
      deletes.succeed("a", 1)
      deletes.fail("a", 3, failure)
      waiting.map(_.failed.value.get.get) shouldBe List(failure, failure)
    }

    "continue after a failure, which only the failed one reports" in {
      val deletes = new Deletes
      val first   = deletes.enqueue("a", 1)
      val second  = deletes.enqueue("a", 2)
      deletes.fail("a", 1, failure)
      first.failed.value.get.get shouldBe failure
      deletes.started shouldBe List("a" -> 1L, "a" -> 2L)
      deletes.succeed("a", 2)
      second.value.get.isSuccess shouldBe true
    }

    "continue after a delete that throws" in {
      var ended = List.empty[String]
      val queue = new DeleteQueue(
        (_, toSequenceNr, _) => if (toSequenceNr == 1) throw failure else Future.unit,
        persistenceId => ended :+= persistenceId
      )
      queue.enqueue("a", 1).failed.value.get.get shouldBe failure
      val second = queue.enqueue("a", 2)
      second.isCompleted shouldBe false
      ended shouldBe List("a")
      queue.finished("a")
      second.value.get.isSuccess shouldBe true
    }
  }

  "Deleting all events" must {

    "not include events that are written after the request" in {
      val deletes = new Deletes
      deletes.beforeWrite("a", 1) // nothing is running
      deletes.enqueue("a", Long.MaxValue)
      deletes.limitOf("a") shouldBe Long.MaxValue
      deletes.beforeWrite("a", 6)
      deletes.beforeWrite("a", 7)
      deletes.beforeWrite("b", 2)
      deletes.limitOf("a") shouldBe 5
    }

    "not include events that are written while it waits" in {
      val deletes = new Deletes
      deletes.enqueue("a", 3)
      deletes.enqueue("a", Long.MaxValue)
      deletes.beforeWrite("a", 6)
      deletes.succeed("a", 3)
      deletes.started.last shouldBe "a" -> 5L
    }

    "include events of a later request that it is merged with" in {
      val deletes = new Deletes
      deletes.enqueue("a", 3)
      deletes.enqueue("a", Long.MaxValue)
      deletes.beforeWrite("a", 6)
      deletes.enqueue("a", 7)
      deletes.succeed("a", 3)
      deletes.started.last shouldBe "a" -> 7L
    }
  }

  "A persistent actor that starts" must {
    "wait for the deletes of events that it is going to replay" in {
      val deletes = new Deletes
      deletes.finishedAfter("a", 0) shouldBe true
      deletes.enqueue("a", 5)
      deletes.enqueue("a", 9)
      List(0L, 4L, 5L, 8L, 9L).map(deletes.finishedAfter("a", _)) shouldBe List(false, false, false, false, true)
      deletes.fail("a", 5, failure)
      deletes.finishedAfter("a", 5) shouldBe false
      deletes.succeed("a", 9)
      deletes.finishedAfter("a", 0) shouldBe true
    }
  }

  "Any mix of deletes" must {
    "be done, and never two of the same persistence id together" in {
      // A number adds a delete, and None finishes a running one. Deletes to an even number fail.
      val steps = Gen.listOf(Gen.zip(Gen.oneOf("a", "b", "c"), Gen.option(Gen.choose(1L, 20L))))
      forAll(steps) { steps =>
        val deletes = new Deletes
        // the results, and which deletes had been started when they were requested
        var added = List.empty[(String, Long, Int, Future[Unit])]

        def finish(pid: String): Unit = {
          val (_, last) = deletes.started.filter(_._1 == pid).last
          if (last % 2 == 0) deletes.fail(pid, last, failure) else deletes.succeed(pid, last)
        }

        steps.foreach {
          case (pid, Some(to)) =>
            val before = deletes.started.size
            added :+= (pid, to, before, deletes.enqueue(pid, to))
          case (pid, None) => if (deletes.isRunning(pid)) finish(pid)
        }
        List("a", "b", "c").foreach(pid => while (deletes.isRunning(pid)) finish(pid))

        deletes.overlapped shouldBe false
        added.foreach { case (pid, to, before, result) =>
          // One that started after the request has deleted the events, if it was successful.
          val candidates = deletes.started.drop(before).filter { case (p, upTo) => p == pid && upTo >= to }
          candidates should not be empty
          result.value.get.isSuccess shouldBe candidates.head._2 % 2 != 0
        }
      }
    }
  }
}
