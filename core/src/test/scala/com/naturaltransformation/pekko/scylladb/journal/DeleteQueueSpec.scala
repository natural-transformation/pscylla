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

import org.scalacheck.Gen
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

class DeleteQueueSpec extends AnyWordSpec with Matchers with ScalaCheckPropertyChecks {

  // Everything runs on the thread of the test, so there is no need to wait for anything.
  private implicit val ec: ExecutionContext = ExecutionContext.parasitic

  /** A queue with deletes that run until the test completes them. */
  private class Deletes(maxWaiting: Int) {
    private var running               = Map.empty[(String, Long), Promise[Unit]]
    var started: List[(String, Long)] = Nil

    /** Whether two deletes of the same persistence id have been running at the same time. */
    var overlapped: Boolean = false

    private val queue = new DeleteQueue(
      maxWaiting,
      (persistenceId, toSequenceNr) => {
        overlapped ||= isRunning(persistenceId)
        started :+= persistenceId -> toSequenceNr
        val promise = Promise[Unit]()
        running = running.updated(persistenceId -> toSequenceNr, promise)
        promise.future
      }
    )

    def isRunning(persistenceId: String): Boolean = running.keys.exists(_._1 == persistenceId)

    /** Does what the journal does: it tells the queue when a delete has finished. */
    def enqueue(persistenceId: String, toSequenceNr: Long): Either[Throwable, Future[Unit]] =
      queue.enqueue(persistenceId, toSequenceNr).map { result =>
        result.onComplete(_ => queue.finished(persistenceId))
        result
      }

    def succeed(persistenceId: String, toSequenceNr: Long): Unit = take(persistenceId, toSequenceNr).success(())

    def fail(persistenceId: String, toSequenceNr: Long, failure: Throwable): Unit =
      take(persistenceId, toSequenceNr).failure(failure)

    private def take(persistenceId: String, toSequenceNr: Long): Promise[Unit] = {
      val promise = running(persistenceId -> toSequenceNr)
      running = running.removed(persistenceId -> toSequenceNr)
      promise
    }
  }

  "The deletes of a persistence id" must {

    "run one after the other, in order" in {
      val deletes = new Deletes(maxWaiting = 10)
      val results = List(1L, 2L, 3L).map(deletes.enqueue("a", _).toOption.get)
      deletes.started shouldBe List("a" -> 1L)
      deletes.succeed("a", 1)
      deletes.started shouldBe List("a" -> 1L, "a" -> 2L)
      results.map(_.isCompleted) shouldBe List(true, false, false)
      deletes.succeed("a", 2)
      deletes.succeed("a", 3)
      deletes.started shouldBe List("a" -> 1L, "a" -> 2L, "a" -> 3L)
      results.map(_.value.get.isSuccess) shouldBe List(true, true, true)
    }

    "not wait for those of another persistence id" in {
      val deletes = new Deletes(maxWaiting = 10)
      deletes.enqueue("a", 1)
      deletes.enqueue("b", 5)
      deletes.started shouldBe List("a" -> 1L, "b" -> 5L)
    }

    "continue after a failure, which only the failed one reports" in {
      val deletes = new Deletes(maxWaiting = 10)
      val first   = deletes.enqueue("a", 1).toOption.get
      val second  = deletes.enqueue("a", 2).toOption.get
      val failure = new RuntimeException("write timeout")
      deletes.fail("a", 1, failure)
      first.failed.value.get.get shouldBe failure
      deletes.started shouldBe List("a" -> 1L, "a" -> 2L)
      deletes.succeed("a", 2)
      second.value.get.isSuccess shouldBe true
    }

    "continue after a delete that throws" in {
      val failure = new RuntimeException("session is closed")
      val queue   = new DeleteQueue(10, (_, toSequenceNr) => if (toSequenceNr == 1) throw failure else Future.unit)
      queue.enqueue("a", 1).toOption.get.failed.value.get.get shouldBe failure
      queue.enqueue("a", 2).toOption.get.value.get.isSuccess shouldBe true
    }

    "be refused when too many of them wait, until one has finished" in {
      val deletes = new Deletes(maxWaiting = 2)
      // one runs and two wait
      List(1L, 2L, 3L).foreach(deletes.enqueue("a", _).isRight shouldBe true)
      deletes.enqueue("a", 4).left.toOption.get.getMessage shouldBe "Over 2 outstanding deletes for persistenceId a"
      deletes.enqueue("b", 4).isRight shouldBe true

      deletes.succeed("a", 1)
      deletes.enqueue("a", 5).isRight shouldBe true
      deletes.enqueue("a", 6).isRight shouldBe false
      deletes.succeed("a", 2)
      deletes.succeed("a", 3)
      deletes.succeed("a", 5)
      // the refused ones have never been started
      deletes.started.filter(_._1 == "a").map(_._2) shouldBe List(1, 2, 3, 5)
    }

    "run directly when nothing is allowed to wait, and nothing else runs" in {
      val deletes = new Deletes(maxWaiting = 0)
      deletes.enqueue("a", 1).isRight shouldBe true
      deletes.enqueue("a", 2).isRight shouldBe false
      deletes.succeed("a", 1)
      deletes.enqueue("a", 3).isRight shouldBe true
      deletes.started.map(_._2) shouldBe List(1, 3)
    }
  }

  "Any mix of deletes" must {
    "all run, in the order of their persistence id, and never two of the same one together" in {
      // true adds a delete, and false finishes a running one. Every second delete fails.
      val steps = Gen.listOf(Gen.zip(Gen.oneOf(true, false), Gen.oneOf("a", "b", "c")))
      forAll(steps) { steps =>
        val deletes = new Deletes(maxWaiting = Int.MaxValue - 1)
        var added   = List.empty[(String, Long)]

        def finish(pid: String): Unit = {
          val (_, last) = deletes.started.filter(_._1 == pid).last
          if (last % 2 == 0) deletes.fail(pid, last, new RuntimeException("write timeout"))
          else deletes.succeed(pid, last)
        }

        steps.foreach {
          case (true, pid) =>
            added :+= pid -> (added.size + 1L)
            deletes.enqueue(pid, added.size.toLong)
          case (false, pid) => if (deletes.isRunning(pid)) finish(pid)
        }
        List("a", "b", "c").foreach(pid => while (deletes.isRunning(pid)) finish(pid))
        deletes.started.groupBy(_._1) shouldBe added.groupBy(_._1)
        deletes.overlapped shouldBe false
      }
    }
  }
}
