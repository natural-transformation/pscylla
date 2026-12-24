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

import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.cql.Row

import com.naturaltransformation.pekko.scylladb.PluginSettings
import com.naturaltransformation.pekko.scylladb.journal.{JournalStatements, SequenceNrs}
import com.naturaltransformation.pekko.scylladb.session.ScyllaSession

import org.apache.pekko.NotUsed
import org.apache.pekko.stream.ActorAttributes
import org.apache.pekko.stream.scaladsl.Source

/**
 * INTERNAL API: reads the events of one persistence id. The journal uses it for recovery, and the read journal for
 * its queries.
 *
 * @param readProfile driver profile of the reads. Recovery needs a consistent read, but queries may choose otherwise.
 */
private[scylladb] final class PersistenceIdEvents(
  session: ScyllaSession,
  statements: JournalStatements,
  settings: PluginSettings,
  readProfile: String
)(implicit ec: ExecutionContext) {

  import settings.{journalSettings, querySettings}

  private val reader = new MessagesReader(
    session,
    statements,
    new SequenceNrs(session, statements, journalSettings, readProfile),
    readProfile
  )

  /** Prepares the statements, to be ready for the first query. */
  def initialize(): Future[Any] = reader.initialize()

  /** The events that are stored now. */
  def current[T](persistenceId: String, from: Long, to: Long)(extract: Row => Future[T]): Source[T, NotUsed] =
    query(persistenceId, from, to, Long.MaxValue, refreshInterval = None, needsAll = false)(extract)

  /** The events of a recovery. All events up to `to` must exist. It fails when one of them can't be found. */
  def replay[T](persistenceId: String, from: Long, to: Long, max: Long)(extract: Row => Future[T]): Source[T, NotUsed] =
    query(persistenceId, from, to, max, refreshInterval = None, needsAll = true)(extract)

  /** The events that are stored now, and new events when they are written. */
  def live[T](persistenceId: String, from: Long, to: Long)(extract: Row => Future[T]): Source[T, NotUsed] =
    query(persistenceId, from, to, Long.MaxValue, Some(querySettings.refreshInterval), needsAll = false)(extract)

  private def query[T](
    persistenceId: String,
    from: Long,
    to: Long,
    max: Long,
    refreshInterval: Option[FiniteDuration],
    needsAll: Boolean
  )(extract: Row => Future[T]): Source[T, NotUsed] =
    Source
      .fromGraph(
        new EventsByPersistenceIdStage(
          persistenceId,
          from,
          to,
          max,
          refreshInterval,
          reader,
          journalSettings.targetPartitionSize,
          querySettings,
          needsAll
        )
      )
      .mapAsync(querySettings.deserializationParallelism)(extract)
      .withAttributes(ActorAttributes.dispatcher(querySettings.pluginDispatcher))
}
