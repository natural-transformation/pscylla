/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file was part of the Apache Pekko project, which was derived from Akka.
 * It has been changed for ScyllaDB by the pekko-scylladb project, which is
 * not affiliated with the Apache Software Foundation.
 */

package com.naturaltransformation.pekko.scylladb.util

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, ExecutionContext, Future, Promise}

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

class RetryableFutureEvalSpec extends AnyWordSpecLike with Matchers {
  private val timeout = 30.seconds

  "RetryableFutureEval" should {
    "eval only once when there is just 1 thread" in {
      val lazyEval = RetryableFutureEval(() => Future.successful(UUID.randomUUID()))
      val uuid1    = Await.result(lazyEval.futureResult(), timeout)
      uuid1 should not be null
      Await.result(lazyEval.futureResult(), timeout) shouldEqual uuid1
    }

    "share an in-flight evaluation and cache the successful retry" in {
      val workers   = ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(2))
      val entered   = new CountDownLatch(1)
      val release   = new CountDownLatch(1)
      val calls     = new AtomicInteger()
      val attempt   = Promise[String]()
      val failure   = new IllegalStateException("preparation failed")
      val evaluator = RetryableFutureEval(() =>
        if (calls.incrementAndGet() == 1) {
          entered.countDown()
          assert(release.await(timeout.toMillis, TimeUnit.MILLISECONDS))
          attempt.future
        } else Future.successful("prepared")
      )

      try {
        val first = Future(evaluator.futureResult())(workers)
        entered.await(timeout.toMillis, TimeUnit.MILLISECONDS) shouldBe true
        val joined = Await.result(Future(evaluator.futureResult())(workers), timeout)
        calls.get() shouldBe 1
        joined.isCompleted shouldBe false

        release.countDown()
        (Await.result(first, timeout) should be).theSameInstanceAs(joined)
        attempt.failure(failure)
        (Await.result(joined.failed, timeout) should be).theSameInstanceAs(failure)

        val retry = evaluator.futureResult()
        Await.result(retry, timeout) shouldBe "prepared"
        (evaluator.futureResult() should be).theSameInstanceAs(retry)
        calls.get() shouldBe 2
      } finally {
        release.countDown()
        workers.shutdownNow()
      }
    }

    "let a caller that observes failure retry immediately" in {
      val firstAttempt  = Promise[String]()
      val secondAttempt = Promise[String]()
      val failure       = new IllegalStateException("prepare failed")
      var calls         = 0
      val evaluator     = RetryableFutureEval { () =>
        calls += 1
        if (calls == 1) firstAttempt.future else secondAttempt.future
      }
      val first = evaluator.futureResult()
      val retry = first.recoverWith { case `failure` => evaluator.futureResult() }(ExecutionContext.parasitic)

      firstAttempt.failure(failure)
      calls shouldBe 2
      retry.isCompleted shouldBe false
      val joinedRetry = evaluator.futureResult()
      secondAttempt.success("prepared")

      Await.result(retry, timeout) shouldBe "prepared"
      (evaluator.futureResult() eq joinedRetry) shouldBe true
      calls shouldBe 2
    }

    "let a second caller join before evaluation returns, and release both callers if it throws" in {
      val workers  = ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(2))
      val entered  = new CountDownLatch(1)
      val release  = new CountDownLatch(1)
      val calls    = new AtomicInteger()
      val failure  = new IllegalStateException("evaluation throws before returning a future")
      val lazyEval = RetryableFutureEval { () =>
        if (calls.incrementAndGet() == 1) {
          entered.countDown()
          release.await()
          throw failure
        }
        Future.successful("prepared")
      }

      try {
        val first = Future(lazyEval.futureResult())(workers)
        entered.await(timeout.toMillis, TimeUnit.MILLISECONDS) shouldBe true

        // The second invocation must return the reservation while the first evaluation is still blocked.
        val joined = Await.result(Future(lazyEval.futureResult())(workers), timeout)
        first.isCompleted shouldBe false
        joined.isCompleted shouldBe false
        calls.get() shouldBe 1

        release.countDown()
        Await.result(first.flatten.failed, timeout) shouldBe failure
        Await.result(joined.failed, timeout) shouldBe failure

        val retry = lazyEval.futureResult()
        Await.result(retry, timeout) shouldBe "prepared"
        (lazyEval.futureResult() eq retry) shouldBe true
        calls.get() shouldBe 2
      } finally {
        release.countDown()
        workers.shutdown()
      }
    }

    "tell whether there is an attempt, without starting one" in {
      val attempt   = Promise[String]()
      val evaluator = RetryableFutureEval(() => attempt.future)
      evaluator.current shouldBe None

      val running = evaluator.futureResult()
      evaluator.current shouldBe Some(running)

      // A failure is forgotten, so there is nothing that could be closed, for example.
      attempt.failure(new IllegalStateException("no connection"))
      running.isCompleted shouldBe true
      evaluator.current shouldBe None
    }
  }
}
