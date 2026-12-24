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

package com.naturaltransformation.pekko.scylladb.schema

import java.util.UUID
import java.util.concurrent.{CompletableFuture, TimeUnit}

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._
import scala.util.control.NonFatal

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.SimpleStatement
import com.datastax.oss.driver.api.core.metadata.Node
import com.datastax.oss.driver.api.core.servererrors.QueryValidationException

import com.naturaltransformation.pekko.scylladb.{FutureUnit, PluginSettings}

import org.apache.pekko.Done
import org.apache.pekko.event.LoggingAdapter

/** INTERNAL API: creates keyspaces and tables when that is enabled in the configuration. */
private[scylladb] object SchemaCreation {

  // How often to try a statement, see execute.
  private val maxAttempts = 5

  // How long to wait until all nodes know a change, see awaitAgreement.
  private val agreementTimeout = 10.seconds

  private def after(delay: FiniteDuration): ExecutionContext =
    ExecutionContext.fromExecutor(CompletableFuture.delayedExecutor(delay.toMillis, TimeUnit.MILLISECONDS))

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
          previous.flatMap(_ => execute(session, statement)).flatMap(_ => awaitAgreement(session))
        }
        .recover { case NonFatal(e) =>
          log.warning("Failed to create {} keyspace and tables: {}", what, e)
        }
        .map { _ =>
          session.setSchemaMetadataEnabled(null)
          Done
        }
    }

  /**
   * Tries again when there is no answer in time. A busy cluster can need longer than the driver waits. If one statement
   * were given up, the others would not be executed either, and the plugin could not work until the next start.
   *
   * On a cluster a statement also fails when another change is made at the same time. ScyllaDB does that itself: it
   * splits the tablets of a new table, while the next table is being created.
   *
   * All statements can be repeated. When ScyllaDB refuses a statement, another attempt doesn't help. There is one
   * exception. When a server is so busy that CREATE KEYSPACE is sent twice, the second one is answered at once, because the
   * keyspace exists by then. But not all shards know it yet, and they refuse to create tables in it.
   */
  private def execute(session: CqlSession, statement: String, attempt: Int = 1)(implicit
    ec: ExecutionContext
  ): Future[Unit] =
    session.executeAsync(statement).asScala.map(_ => ()).recoverWith {
      case NonFatal(e) if attempt < maxAttempts && mayWorkLater(e) =>
        Future.unit.flatMap(_ => execute(session, statement, attempt + 1))(after(attempt * 200.millis))
    }

  private def mayWorkLater(failure: Throwable): Boolean =
    !failure.isInstanceOf[QueryValidationException] || failure.getMessage.contains("Can't find a keyspace")

  /**
   * Waits until all nodes know the last change. The next statement can go to another node, and it would fail there. The
   * driver doesn't wait, because its schema metadata is disabled here.
   *
   * This asks every node for its version. `checkSchemaAgreementAsync` of the driver asks only one. If that node doesn't
   * know the last change itself, it says that all nodes agree.
   */
  private def awaitAgreement(session: CqlSession, deadline: Deadline = Deadline.now + agreementTimeout)(implicit
    ec: ExecutionContext
  ): Future[Unit] = {
    val connected = session.getMetadata.getNodes.values.asScala.toList.filter(_.getOpenConnections > 0)
    Future
      .traverse(connected)(schemaVersion(session, _))
      .map(_.distinct.size <= 1)
      // A node has just gone away. Go on without it.
      .recover { case NonFatal(_) => true }
      .flatMap { agreed =>
        if (agreed || deadline.isOverdue()) FutureUnit
        else Future.unit.flatMap(_ => awaitAgreement(session, deadline))(after(50.millis))
      }
  }

  private def schemaVersion(session: CqlSession, node: Node)(implicit ec: ExecutionContext): Future[UUID] =
    session
      .executeAsync(SimpleStatement.newInstance("SELECT schema_version FROM system.local").setNode(node))
      .asScala
      .map(_.one().getUuid("schema_version"))
}
