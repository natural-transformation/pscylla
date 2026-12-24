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

import scala.concurrent.{ExecutionContext, Future, Promise}

import com.naturaltransformation.pekko.scylladb.FutureUnit

/**
 * INTERNAL API: runs the deletes of a persistence id one after the other. Those of different ones run concurrently.
 *
 * Deletes that wait for the running one are merged, because the one with the highest sequence number includes the
 * others. So a persistent actor can't keep the database busy with more than one delete, and none has to be refused.
 * That is important, because the circuit breaker of the journal counts refused deletes as failures. When it opens, no
 * persistent actor can write any more.
 *
 * Not thread safe. The journal actor must be the only one to call it.
 *
 * @param tellFinished called when a delete ends, from any thread. The journal must then call `finished`.
 */
private[scylladb] final class DeleteQueue(delete: (String, Long) => Future[Unit], tellFinished: String => Unit)(implicit
  ec: ExecutionContext
) {

  /** All deletes that wait for the running one. */
  private case class Waiting(toSequenceNr: Long, result: Promise[Unit])

  /** The persistence ids with a running delete, and what to do after that. */
  private var running = Map.empty[String, Option[Waiting]]

  def enqueue(persistenceId: String, toSequenceNr: Long): Future[Unit] =
    running.get(persistenceId) match {
      case None          => start(persistenceId, toSequenceNr)
      case Some(waiting) =>
        val merged = waiting.fold(Waiting(toSequenceNr, Promise[Unit]())) { others =>
          others.copy(toSequenceNr = math.max(toSequenceNr, others.toSequenceNr))
        }
        running = running.updated(persistenceId, Some(merged))
        merged.result.future
    }

  /** Starts the next delete, also when the last one has failed. The next one may very well succeed. */
  def finished(persistenceId: String): Unit =
    running.get(persistenceId).flatten match {
      case Some(Waiting(toSequenceNr, result)) => result.completeWith(start(persistenceId, toSequenceNr))
      case None                                => running -= persistenceId
    }

  private def start(persistenceId: String, toSequenceNr: Long): Future[Unit] = {
    running = running.updated(persistenceId, None)
    val result = FutureUnit.flatMap(_ => delete(persistenceId, toSequenceNr))
    result.onComplete(_ => tellFinished(persistenceId))
    result
  }
}
