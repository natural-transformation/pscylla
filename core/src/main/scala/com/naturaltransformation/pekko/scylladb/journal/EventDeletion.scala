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

import java.lang.{Long => JLong}

import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.cql.Statement

import com.naturaltransformation.pekko.scylladb.journal.Partitions.partitionNr
import com.naturaltransformation.pekko.scylladb.session.{MissingTable, ScyllaSession}
import com.naturaltransformation.pekko.scylladb.util.WriteTimestamps
import com.naturaltransformation.pekko.scylladb.{FutureDone, FutureUnit}

import org.apache.pekko.Done
import org.apache.pekko.event.LoggingAdapter

/** INTERNAL API: deletes events from the messages table. */
private[scylladb] final class EventDeletion(
  session: ScyllaSession,
  statements: JournalStatements,
  settings: JournalSettings,
  sequenceNrs: SequenceNrs,
  log: LoggingAdapter
)(implicit ec: ExecutionContext) {

  private val deleteMessages  = session.prepareOnce(statements.deleteMessages)
  private val insertDeletedTo = session.prepareOnce(statements.insertDeletedTo)

  private val timestamps = new WriteTimestamps

  // Don't flood the database when a persistence id has many partitions.
  private val partitionsAtATime = 10

  /** Prepares the statements, to be ready for the first delete. */
  def initialize(): Unit =
    if (settings.supportDeletes) {
      deleteMessages.futureResult()
      insertDeletedTo.futureResult()
    }

  /**
   * Deletes the events up to and including `toSequenceNr`.
   *
   * It must not be higher than the highest sequence number that has been used, because that is where the persistent
   * actor continues. `Long.MaxValue` is an exception. It deletes all events.
   *
   * @param limit the last sequence number that may be deleted. It gets lower when new events are about to be written.
   */
  def deleteTo(persistenceId: String, toSequenceNr: Long, limit: () => Long = () => Long.MaxValue): Future[Unit] =
    if (toSequenceNr == Long.MaxValue) deleteExisting(persistenceId, toSequenceNr, limit)
    else ifSupported(sequenceNrs.deletionMark(persistenceId).flatMap(delete(persistenceId, _, toSequenceNr)))

  /** Same as `deleteTo`, but `toSequenceNr` may be higher than what has been used. This needs more queries. */
  def deleteExisting(persistenceId: String, toSequenceNr: Long, limit: () => Long = () => Long.MaxValue): Future[Unit] =
    ifSupported {
      for {
        last    <- sequenceNrs.deletionMark(persistenceId)
        highest <- sequenceNrs.highest(persistenceId, last.sequenceNr)
        // Read the limit after the search. If that has found a new event, the limit was lowered before it was written.
        _ <- delete(persistenceId, last, List(toSequenceNr, highest, limit()).min)
      } yield ()
    }

  /**
   * Deletes all events, also the rows of events that are already marked as deleted. An earlier attempt might have failed
   * after it had marked them.
   */
  def deleteAll(persistenceId: String): Future[Unit] =
    ifSupported {
      for {
        last    <- sequenceNrs.deletionMark(persistenceId)
        highest <- sequenceNrs.highest(persistenceId, last.sequenceNr)
        _       <- markDeleted(persistenceId, last, highest)
        _       <- deleteRows(persistenceId, deletedTo = 0L, highest)
      } yield ()
    }

  /** Removes what is left of a persistence id after its events have been deleted. It must not be used again. */
  def forget(persistenceId: String): Future[Done] = {
    def delete(statement: String): Future[Done] =
      session.prepare(statement).flatMap(ps => execute(ps.bind(persistenceId)))

    for {
      _ <- delete(statements.deleteDeletedTo)
      _ <- delete(statements.deleteFromAllPersistenceIds).recover {
             case MissingTable() if !settings.supportAllPersistenceIds => Done
           }
      // The journal writes this for all events, also for those without tags.
      _ <- delete(statements.deleteTagScanning).recover { case MissingTable() => Done }
    } yield Done
  }

  /** Fails when `support-deletes` is off. */
  def checkSupported(): Future[Unit] = ifSupported(FutureUnit)

  private def ifSupported(delete: => Future[Unit]): Future[Unit] =
    if (settings.supportDeletes) delete
    else Future.failed(new IllegalArgumentException("Deletes not supported because config support-deletes=off"))

  private def delete(persistenceId: String, last: DeletionMark, toSequenceNr: Long): Future[Unit] =
    for {
      _ <- markDeleted(persistenceId, last, toSequenceNr)
      _ <- deleteRows(persistenceId, last.sequenceNr, toSequenceNr)
    } yield ()

  /** Readers skip the events from now on, even if deleting the rows fails. */
  private def markDeleted(persistenceId: String, last: DeletionMark, toSequenceNr: Long): Future[Done] =
    // already deleted same or higher sequence number, don't update deleted_to,
    // but delete the rows (again), may be a retry request
    if (toSequenceNr <= last.sequenceNr) FutureDone
    else {
      // This mark must win from the last one, also when that was written by a node with a clock that is ahead. And it must
      // not win from a later one. So decide about its time now. The driver would take the time when it sends the write,
      // and once more when it sends it to a second node because the first one doesn't answer.
      val timestamp = math.max(timestamps.next(), last.written + 1)
      insertDeletedTo.futureResult().flatMap { ps =>
        execute(ps.bind(persistenceId, toSequenceNr: JLong).setQueryTimestamp(timestamp))
      }
    }

  private def deleteRows(persistenceId: String, deletedTo: Long, toSequenceNr: Long): Future[Unit] = {
    // Earlier deletes have emptied the partitions before `deletedTo`. But when this is a retry one of them has failed, and
    // we don't know where. So start from the first partition then.
    val isRetry = toSequenceNr <= deletedTo
    val lowest  = if (isRetry) 0L else partitionNr(deletedTo + 1, settings.targetPartitionSize)
    val highest =
      partitionNr(toSequenceNr, settings.targetPartitionSize) + 1 // may have been moved to the next partition
    val deleted = (lowest to highest).grouped(partitionsAtATime).foldLeft(FutureUnit) { (previous, partitions) =>
      previous
        .flatMap(_ => Future.traverse(partitions)(deleteFromPartition(persistenceId, _, toSequenceNr)))
        .map(_ => ())
    }
    deleted.failed.foreach { e =>
      log.warning(
        "Unable to complete deletes for persistence id {}, toSequenceNr {}. " +
          "The plugin will continue to function correctly but you will need to manually delete the old messages. " +
          "Caused by: [{}: {}]",
        persistenceId,
        toSequenceNr,
        e.getClass.getName,
        e.getMessage
      )
    }
    deleted
  }

  private def deleteFromPartition(persistenceId: String, partition: Long, toSequenceNr: Long): Future[Done] =
    deleteMessages.futureResult().flatMap { ps =>
      execute(ps.bind(persistenceId, partition: JLong, toSequenceNr: JLong))
    }

  private def execute[T <: Statement[T]](statement: Statement[T]): Future[Done] =
    session.executeWrite(statement.setExecutionProfileName(settings.writeProfile))
}
