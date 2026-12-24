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

package com.naturaltransformation.pekko.scylladb.journal

import java.util.concurrent.atomic.AtomicLong

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.control.NonFatal

import com.naturaltransformation.pekko.scylladb.FutureUnit

/**
 * INTERNAL API: runs the deletes of a persistence id one after the other. Those of different ones run concurrently.
 *
 * Deletes that wait for the running one are merged, because the one with the highest sequence number includes the
 * others. So a persistent actor can't keep the database busy with more than one delete, and none has to be refused.
 * That is important, because the circuit breaker of the journal counts refused deletes as failures. When it opens, no
 * persistent actor can write any more.
 *
 * A delete never includes events that are written after it was requested. With `Long.MaxValue` it doesn't know the last
 * event before the request, so `beforeWrite` tells it.
 *
 * Not thread safe. The journal actor must be the only one to call it.
 *
 * @param delete deletes the events up to a sequence number, but not more than what the last argument gives at any time
 * @param tellFinished called when a delete ends, from any thread. The journal must then call `finished`.
 */
private[scylladb] final class DeleteQueue(
  delete: (String, Long, () => Long) => Future[Unit],
  tellFinished: String => Unit
)(implicit ec: ExecutionContext) {

  /** All deletes that wait for the running one. */
  private case class Waiting(toSequenceNr: Long, result: Promise[Unit])

  /**
   * A running delete, and what to do after that.
   *
   * @param limit the last sequence number that it may delete. It is read by other threads.
   */
  private case class Running(limit: AtomicLong, result: Future[Unit], waiting: Option[Waiting])

  private var running = Map.empty[String, Running]

  def enqueue(persistenceId: String, toSequenceNr: Long): Future[Unit] =
    running.get(persistenceId) match {
      case None         => start(persistenceId, toSequenceNr)
      case Some(delete) =>
        val merged = delete.waiting.fold(Waiting(toSequenceNr, Promise[Unit]())) { others =>
          others.copy(toSequenceNr = math.max(toSequenceNr, others.toSequenceNr))
        }
        running = running.updated(persistenceId, delete.copy(waiting = Some(merged)))
        merged.result.future
    }

  /** Must be called before events are written, with the first sequence number. The deletes until now don't include them. */
  def beforeWrite(persistenceId: String, sequenceNr: Long): Unit =
    running.get(persistenceId).foreach { delete =>
      val last = sequenceNr - 1
      delete.limit.updateAndGet(math.min(_, last))
      val waiting = delete.waiting.map(others => others.copy(toSequenceNr = math.min(others.toSequenceNr, last)))
      running = running.updated(persistenceId, delete.copy(waiting = waiting))
    }

  /** Completes when no delete of events after this sequence number is running or waiting any more. */
  def finishedAfter(persistenceId: String, sequenceNr: Long): Future[Unit] =
    running.get(persistenceId).fold(FutureUnit) { delete =>
      val results = delete.waiting.filter(_.toSequenceNr > sequenceNr).map(_.result.future).toList :::
        Option.when(delete.limit.get > sequenceNr)(delete.result).toList
      results.foldLeft(FutureUnit)((previous, result) => previous.flatMap(_ => result.recover { case _ => () }))
    }

  /** Starts the next delete, also when the last one has failed. The next one may very well succeed. */
  def finished(persistenceId: String): Unit =
    running.get(persistenceId).flatMap(_.waiting) match {
      case Some(Waiting(toSequenceNr, result)) => result.completeWith(start(persistenceId, toSequenceNr))
      case None                                => running -= persistenceId
    }

  private def start(persistenceId: String, toSequenceNr: Long): Future[Unit] = {
    val limit  = new AtomicLong(toSequenceNr)
    val result =
      try delete(persistenceId, toSequenceNr, () => limit.get)
      catch { case NonFatal(e) => Future.failed(e) }
    running = running.updated(persistenceId, Running(limit, result, waiting = None))
    result.onComplete(_ => tellFinished(persistenceId))
    result
  }
}
