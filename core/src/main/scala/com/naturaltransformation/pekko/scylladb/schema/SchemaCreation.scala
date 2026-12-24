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

package com.naturaltransformation.pekko.scylladb.schema

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.FutureConverters._
import scala.util.control.NonFatal

import com.datastax.oss.driver.api.core.CqlSession

import com.naturaltransformation.pekko.scylladb.PluginSettings

import org.apache.pekko.Done
import org.apache.pekko.event.LoggingAdapter

/** INTERNAL API: creates keyspaces and tables when that is enabled in the configuration. */
private[scylladb] object SchemaCreation {

  /**
   * Creates what the journal and the snapshot store need.
   *
   * A failure is logged, but doesn't fail the returned `Future`. Another node may have created the schema.
   */
  def createAll(settings: PluginSettings, log: LoggingAdapter)(
    session: CqlSession
  )(implicit ec: ExecutionContext): Future[Done] = {
    val journal   = new JournalSchema(settings)
    val snapshots = new SnapshotSchema(settings.snapshotSettings)
    for {
      _ <- create(
             "journal",
             statementsIf(settings.journalSettings.keyspace.autoCreate, List(journal.createKeyspace)) :::
               statementsIf(settings.journalSettings.tablesAutoCreate, journal.createEnabledTables),
             session,
             log
           )
      _ <- create(
             "snapshot",
             statementsIf(settings.snapshotSettings.keyspace.autoCreate, List(snapshots.createKeyspace)) :::
               statementsIf(settings.snapshotSettings.tablesAutoCreate, List(snapshots.createSnapshots)),
             session,
             log
           )
    } yield Done
  }

  private def statementsIf(enabled: Boolean, statements: => List[String]): List[String] =
    if (enabled) statements else Nil

  private def create(what: String, statements: List[String], session: CqlSession, log: LoggingAdapter)(implicit
    ec: ExecutionContext
  ): Future[Done] =
    if (statements.isEmpty) Future.successful(Done)
    else {
      // The driver reloads its schema metadata after every change. Do that once, at the end.
      session.setSchemaMetadataEnabled(false)
      statements
        .foldLeft(Future.successful(())) { (previous, statement) =>
          previous.flatMap(_ => session.executeAsync(statement).asScala.map(_ => ()))
        }
        .recover { case NonFatal(e) =>
          log.warning("Failed to create {} keyspace and tables: {}", what, e)
        }
        .map { _ =>
          session.setSchemaMetadataEnabled(null)
          Done
        }
    }
}
