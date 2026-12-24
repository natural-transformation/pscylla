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

import java.util.concurrent.atomic.AtomicReference

import scala.annotation.tailrec
import scala.concurrent.{ ExecutionContext, Future, Promise }
import scala.util.control.NonFatal

/**
 * INTERNAL API
 *
 * Evaluates a future on first use, and keeps the result when it succeeds. After a failure the next call tries again.
 *
 * Concurrent callers share the same attempt. A caller that observes a failure can retry immediately.
 */
private[scylladb] final class RetryableFutureEval[T](evaluate: () => Future[T]) {

  private val attempt = new AtomicReference[Option[Future[T]]](None)

  /** The running or successful attempt, if any. Does not start one. */
  def current: Option[Future[T]] = attempt.get()

  @tailrec
  def futureResult(): Future[T] =
    attempt.get() match {
      case Some(running) => running
      case None          =>
        // Reserve the shared future before evaluating, so that concurrent callers find it.
        val promise = Promise[T]()
        val reserved = Some(promise.future)
        if (attempt.compareAndSet(None, reserved)) {
          evaluateSafely().onComplete { outcome =>
            // Forget a failure first. An observer may retry from a callback on this promise.
            if (outcome.isFailure) attempt.compareAndSet(reserved, None)
            promise.complete(outcome)
          }(ExecutionContext.parasitic)
          promise.future
        } else futureResult()
    }

  // Don't leave callers waiting when evaluation throws instead of returning a failed Future.
  private def evaluateSafely(): Future[T] =
    try evaluate()
    catch { case NonFatal(e) => Future.failed(e) }
}

private[scylladb] object RetryableFutureEval {
  def apply[T](evaluate: () => Future[T]): RetryableFutureEval[T] = new RetryableFutureEval[T](evaluate)
}
