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

package com.naturaltransformation.pekko.scylladb.journal

import scala.concurrent.{ ExecutionContext, Future }

import com.naturaltransformation.pekko.scylladb.FutureUnit

/**
 * INTERNAL API: runs the deletes of a persistence id one after the other. Those of different ones run concurrently.
 *
 * Not thread safe. The journal actor must be the only one to call it.
 *
 * @param maxWaiting how many deletes of a persistence id may wait for the running one
 */
private[scylladb] final class DeleteQueue(maxWaiting: Int, delete: (String, Long) => Future[Unit])(
    implicit ec: ExecutionContext) {

  /** The last delete of a persistence id, and how many of its deletes have not finished. */
  private case class Pending(last: Future[Unit], count: Int)

  private var pending = Map.empty[String, Pending]

  /** Call `finished` when the returned `Future` is completed, unless the delete was refused. */
  def enqueue(persistenceId: String, toSequenceNr: Long): Either[Throwable, Future[Unit]] = {
    val Pending(previous, count) = pending.getOrElse(persistenceId, Pending(FutureUnit, 0))
    if (count > maxWaiting)
      Left(new RuntimeException(s"Over $maxWaiting outstanding deletes for persistenceId $persistenceId"))
    else {
      // Also continue after a failure. The next delete may very well succeed.
      val result = previous.recover { case _ => () }.flatMap(_ => delete(persistenceId, toSequenceNr))
      pending = pending.updated(persistenceId, Pending(result, count + 1))
      Right(result)
    }
  }

  def finished(persistenceId: String): Unit =
    pending = pending.updatedWith(persistenceId) {
      case Some(Pending(last, count)) if count > 1 => Some(Pending(last, count - 1))
      case _                                       => None
    }
}
