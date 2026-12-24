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

/*
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pekko.scylladb

import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

import com.naturaltransformation.pekko.scylladb.EventsByTagSettings.RetrySettings

import org.apache.pekko.actor.Scheduler
import org.apache.pekko.pattern.{after, RetrySupport}

/** INTERNAL API */
private[scylladb] object Retries {

  /**
   * Tries until an attempt succeeds, or until there are no attempts left.
   *
   * @param settings `attempts` is -1 for no limit
   * @param onFailure is told the number of the failed attempt, the reason, and how long it takes until the next one
   */
  def retry[T](settings: RetrySettings, onFailure: (Int, Throwable, FiniteDuration) => Unit)(
    attempt: () => Future[T]
  )(implicit ec: ExecutionContext, scheduler: Scheduler): Future[T] = {
    import settings._
    require(attempts == -1 || attempts > 0, s"Attempts must be -1 or greater than 0. Got $attempts")

    def tryAttempt(number: Int): Future[T] = {
      // the attempt function may also throw
      val result = Future.delegate(attempt())
      if (number == attempts) result
      else
        result.recoverWith { case NonFatal(e) =>
          val delay = RetrySupport.calculateDelay(number - 1, minBackoff, maxBackoff, randomFactor)
          onFailure(number, e, delay)
          after(delay, scheduler)(tryAttempt(number + 1))
        }
    }
    tryAttempt(1)
  }
}
