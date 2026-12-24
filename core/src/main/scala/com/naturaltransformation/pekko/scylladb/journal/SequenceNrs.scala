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

import java.lang.{ Long => JLong }

import scala.concurrent.{ ExecutionContext, Future }

import com.naturaltransformation.pekko.scylladb.session.ScyllaSession

/** INTERNAL API: reads which sequence numbers of a persistence id have been used, and which have been deleted. */
private[scylladb] final class SequenceNrs(
    session: ScyllaSession,
    statements: JournalStatements,
    settings: JournalSettings,
    readProfile: String)(implicit ec: ExecutionContext) {

  private val selectHighest = session.prepareOnce(statements.selectHighestSequenceNrGreaterThan)
  private val selectDeletedTo = session.prepareOnce(statements.selectDeletedTo)

  /** Prepares the statements, to be ready for the first recovery. */
  def initialize(): Unit = {
    selectHighest.futureResult()
    if (settings.supportDeletes) selectDeletedTo.futureResult()
  }

  /** The highest sequence number that has been deleted, or 0. */
  def deletedTo(persistenceId: String): Future[Long] =
    if (settings.supportDeletes)
      for {
        ps <- selectDeletedTo.futureResult()
        row <- session.selectOne(ps.bind(persistenceId).setExecutionProfileName(readProfile))
      } yield row.fold(0L)(_.getLong("deleted_to"))
    else Future.successful(0L)

  /**
   * The highest sequence number that has been used, also when that event has been deleted.
   *
   * @param from a sequence number that is known to have been used, or 0
   */
  def highest(persistenceId: String, from: Long): Future[Long] =
    deletedTo(persistenceId).flatMap { deleted =>
      Partitions.highestSequenceNr(math.max(from, deleted), settings.targetPartitionSize) { (partition, floor) =>
        for {
          ps <- selectHighest.futureResult()
          bound = ps.bind(persistenceId, partition: JLong, floor: JLong)
          row <- session.selectOne(bound.setExecutionProfileName(readProfile))
        } yield row.map(_.getLong("sequence_nr"))
      }
    }
}
