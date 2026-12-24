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
import scala.concurrent.ExecutionContext

import com.naturaltransformation.pekko.scylladb.PluginContext

import org.apache.pekko.NotUsed
import org.apache.pekko.stream.ActorAttributes
import org.apache.pekko.stream.scaladsl.Source

/** INTERNAL API: reads all persistence ids. */
private[scylladb] final class AllPersistenceIds(plugin: PluginContext, readProfile: String)(implicit
  ec: ExecutionContext
) {
  import plugin.{session, statements}
  private val settings = plugin.settings.querySettings

  private val selectPersistenceIds = statements.selectAllPersistenceIds

  def current(): Source[String, NotUsed] = ifSupported(query(selectPersistenceIds, None))

  def live(): Source[String, NotUsed] = ifSupported(query(selectPersistenceIds, Some(settings.refreshInterval)))

  /** Reads the messages table instead of the all_persistence_ids table. This is slow. */
  def currentFromMessages(): Source[String, NotUsed] = query(statements.selectDistinctPersistenceIds, None)

  private def ifSupported(source: => Source[String, NotUsed]): Source[String, NotUsed] =
    if (plugin.settings.journalSettings.supportAllPersistenceIds) source
    else
      Source.failed(
        new IllegalStateException(
          "persistenceIds queries are disabled with configuration support-all-persistence-ids=off"
        )
      )

  private def query(statement: String, refreshInterval: Option[FiniteDuration]): Source[String, NotUsed] =
    Source
      .fromGraph(
        new AllPersistenceIdsStage(
          refreshInterval,
          () =>
            session.prepare(statement).flatMap { ps =>
              session.firstPage(ps.bind().setExecutionProfileName(readProfile))
            }
        )
      )
      .withAttributes(ActorAttributes.dispatcher(settings.pluginDispatcher))
}
