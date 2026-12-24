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

package com.naturaltransformation.pekko.scylladb.query

import java.lang.{Long => JLong}

import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.cql.AsyncResultSet

import com.naturaltransformation.pekko.scylladb.journal.{JournalStatements, SequenceNrs}
import com.naturaltransformation.pekko.scylladb.session.ScyllaSession

/** INTERNAL API: what [[EventsByPersistenceIdStage]] needs from the database. */
private[scylladb] trait EventsReader {

  /** The highest sequence number that has been deleted, or 0. */
  def deletedTo(persistenceId: String): Future[Long]

  /** The first page of the events in a partition, with sequence numbers in the given range (inclusive). */
  def events(persistenceId: String, partition: Long, from: Long, to: Long): Future[AsyncResultSet]

  /** Whether a partition contains any event. */
  def hasEvents(persistenceId: String, partition: Long): Future[Boolean]
}

/** INTERNAL API: reads the messages table. */
private[scylladb] final class MessagesReader(
  session: ScyllaSession,
  statements: JournalStatements,
  sequenceNrs: SequenceNrs,
  readProfile: String
)(implicit ec: ExecutionContext)
    extends EventsReader {

  private val selectMessages = session.prepareOnce(statements.selectMessages)
  private val selectHighest  = session.prepareOnce(statements.selectHighestSequenceNr)

  /** Prepares the statements, to be ready for the first query. */
  def initialize(): Future[Any] = sequenceNrs.initialize().zip(selectMessages.futureResult())

  override def deletedTo(persistenceId: String): Future[Long] = sequenceNrs.deletedTo(persistenceId)

  override def events(persistenceId: String, partition: Long, from: Long, to: Long): Future[AsyncResultSet] =
    selectMessages.futureResult().flatMap { ps =>
      session.firstPage(
        ps.bind(persistenceId, partition: JLong, from: JLong, to: JLong).setExecutionProfileName(readProfile)
      )
    }

  override def hasEvents(persistenceId: String, partition: Long): Future[Boolean] =
    selectHighest.futureResult().flatMap { ps =>
      session.selectOne(ps.bind(persistenceId, partition: JLong).setExecutionProfileName(readProfile)).map(_.isDefined)
    }
}
