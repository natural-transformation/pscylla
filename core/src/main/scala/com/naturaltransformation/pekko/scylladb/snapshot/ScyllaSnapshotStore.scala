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

package com.naturaltransformation.pekko.scylladb.snapshot

import scala.concurrent.{ ExecutionContext, Future }
import scala.util.{ Failure, Success }

import com.typesafe.config.Config

import com.naturaltransformation.pekko.scylladb.{ FutureUnit, PluginContext }

import org.apache.pekko.event.{ Logging, LoggingAdapter }
import org.apache.pekko.persistence.snapshot.SnapshotStore
import org.apache.pekko.persistence.{ SelectedSnapshot, SnapshotMetadata, SnapshotSelectionCriteria }

/** INTERNAL API: the snapshot store plugin. */
private[scylladb] final class ScyllaSnapshotStore(cfg: Config, cfgPath: String) extends SnapshotStore {

  import ScyllaSnapshotStore._

  private implicit val ec: ExecutionContext = context.dispatcher
  private val log: LoggingAdapter = Logging(context.system, classOf[ScyllaSnapshotStore])

  // shared config is one level above the snapshot specific
  private val plugin = new PluginContext(context.system, cfgPath.stripSuffix(".snapshot"))
  private val settings = plugin.settings.snapshotSettings
  private val snapshots = new SnapshotTable(context.system, plugin.session, settings)

  override def preStart(): Unit =
    // eager initialization, but not from constructor
    self ! Init

  override def receivePluginInternal: Receive = {
    case Init => snapshots.initialize()
  }

  override def loadAsync(
      persistenceId: String,
      criteria: SnapshotSelectionCriteria): Future[Option[SelectedSnapshot]] = {
    log.debug("loadAsync [{}] [{}]", persistenceId, criteria)
    snapshots.select(persistenceId, criteria, settings.maxLoadAttempts).flatMap(found => loadFirst(found.toList))
  }

  /** Tries the snapshots one after the other, the latest first. Recovery from an older one only takes longer. */
  private def loadFirst(candidates: List[SnapshotMetadata]): Future[Option[SelectedSnapshot]] = candidates match {
    case Nil               => Future.successful(None)
    case candidate :: rest =>
      snapshots.load(candidate).transformWith {
        case Success(Some(snapshot)) => Future.successful(Some(snapshot))
        // The metadata and the snapshot might not be replicated at exactly the same time.
        case Success(None)                 => loadFirst(rest)
        case Failure(e) if rest.isEmpty =>
          log.warning("Failed to load snapshot [{}], last attempt. Caused by: {}", candidate, e)
          Future.failed(e)
        case Failure(e) =>
          log.warning("Failed to load snapshot [{}], trying older one. Caused by: {}", candidate, e)
          loadFirst(rest)
      }
  }

  override def saveAsync(metadata: SnapshotMetadata, snapshot: Any): Future[Unit] =
    snapshots.save(metadata, snapshot).flatMap(_ => FutureUnit)

  override def deleteAsync(metadata: SnapshotMetadata): Future[Unit] =
    snapshots.delete(metadata).flatMap(_ => FutureUnit)

  override def deleteAsync(persistenceId: String, criteria: SnapshotSelectionCriteria): Future[Unit] =
    snapshots.delete(persistenceId, criteria).flatMap(_ => FutureUnit)
}

private[scylladb] object ScyllaSnapshotStore {
  private case object Init
}
