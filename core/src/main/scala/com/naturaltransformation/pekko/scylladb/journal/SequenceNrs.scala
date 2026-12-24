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

import com.naturaltransformation.pekko.scylladb.FutureUnit
import com.naturaltransformation.pekko.scylladb.session.ScyllaSession

/**
 * INTERNAL API: tells that events have been deleted.
 *
 * @param sequenceNr the highest sequence number that has been deleted, or 0
 * @param written the timestamp of that write in microseconds, or 0
 */
private[scylladb] final case class DeletionMark(sequenceNr: Long, written: Long)

/** INTERNAL API: reads which sequence numbers of a persistence id have been used, and which have been deleted. */
private[scylladb] final class SequenceNrs(
  session: ScyllaSession,
  statements: JournalStatements,
  settings: JournalSettings,
  readProfile: String
)(implicit ec: ExecutionContext) {

  private val selectHighest   = session.prepareOnce(statements.selectHighestSequenceNrGreaterThan)
  private val selectDeletedTo = session.prepareOnce(statements.selectDeletedTo)

  /** Prepares the statements, to be ready for the first recovery. */
  def initialize(): Future[Any] =
    selectHighest.futureResult().zip(if (settings.supportDeletes) selectDeletedTo.futureResult() else FutureUnit)

  /** The highest sequence number that has been deleted, or 0. */
  def deletedTo(persistenceId: String): Future[Long] = deletionMark(persistenceId).map(_.sequenceNr)

  def deletionMark(persistenceId: String): Future[DeletionMark] =
    if (settings.supportDeletes)
      for {
        ps  <- selectDeletedTo.futureResult()
        row <- session.selectOne(ps.bind(persistenceId).setExecutionProfileName(readProfile))
      } yield row.fold(nothingDeleted)(row => DeletionMark(row.getLong("deleted_to"), row.getLong("written")))
    else Future.successful(nothingDeleted)

  private def nothingDeleted = DeletionMark(sequenceNr = 0L, written = 0L)

  /**
   * The highest sequence number that has been used, also when that event has been deleted.
   *
   * @param from a sequence number that is known to have been used, or 0
   */
  def highest(persistenceId: String, from: Long): Future[Long] =
    deletedTo(persistenceId).flatMap(deleted => search(persistenceId, math.max(from, deleted)))

  /**
   * Events can be deleted during the search, for example by the previous incarnation of a persistent actor. Then their
   * rows are not found any more. But a delete raises `deletedTo` before it removes rows. So look at that afterwards, and
   * search again from there when it has changed.
   */
  private def search(persistenceId: String, from: Long): Future[Long] =
    for {
      found      <- Partitions.highestSequenceNr(from, settings.targetPartitionSize)(highestIn(persistenceId))
      deletedNow <- deletedTo(persistenceId)
      highest    <- if (deletedNow > from) search(persistenceId, deletedNow) else Future.successful(found)
    } yield highest

  private def highestIn(persistenceId: String)(partition: Long, floor: Long): Future[Option[Long]] =
    for {
      ps   <- selectHighest.futureResult()
      bound = ps.bind(persistenceId, partition: JLong, floor: JLong)
      row  <- session.selectOne(bound.setExecutionProfileName(readProfile))
    } yield row.map(_.getLong("sequence_nr"))
}
