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

package com.naturaltransformation.pekko.scylladb.snapshot

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

import com.typesafe.config.Config

import com.naturaltransformation.pekko.scylladb.journal.SequenceNrs
import com.naturaltransformation.pekko.scylladb.session.{MissingKeyspace, MissingTable}
import com.naturaltransformation.pekko.scylladb.{FutureUnit, PluginContext}

import org.apache.pekko.event.{Logging, LoggingAdapter}
import org.apache.pekko.persistence.snapshot.SnapshotStore
import org.apache.pekko.persistence.{SaveSnapshotFailure, SelectedSnapshot, SnapshotMetadata, SnapshotSelectionCriteria}

/** INTERNAL API: the snapshot store plugin. */
private[scylladb] final class ScyllaSnapshotStore(cfg: Config, cfgPath: String) extends SnapshotStore {

  import ScyllaSnapshotStore._

  private implicit val ec: ExecutionContext = context.dispatcher
  private val log: LoggingAdapter           = Logging(context.system, classOf[ScyllaSnapshotStore])

  // shared config is one level above the snapshot specific
  private val plugin    = new PluginContext(context.system, cfgPath.stripSuffix(".snapshot"))
  private val settings  = plugin.settings.snapshotSettings
  private val snapshots = new SnapshotTable(context.system, plugin.session, settings)

  private val journalSettings = plugin.settings.journalSettings
  private val sequenceNrs     =
    new SequenceNrs(plugin.session, plugin.statements, journalSettings, journalSettings.readProfile)

  override def preStart(): Unit =
    // eager initialization, but not from constructor
    self ! Init

  // The metadata of the last snapshot that could not be saved, see deleteAsync.
  private var notSaved: Option[SnapshotMetadata] = None

  override def receivePluginInternal: Receive = {
    case Init                             => snapshots.initialize()
    case SaveSnapshotFailure(metadata, _) => notSaved = Some(metadata)
  }

  override def loadAsync(
    persistenceId: String,
    criteria: SnapshotSelectionCriteria
  ): Future[Option[SelectedSnapshot]] = {
    log.debug("loadAsync [{}] [{}]", persistenceId, criteria)
    snapshots.select(persistenceId, criteria, settings.maxLoadAttempts).flatMap { found =>
      loadFirst(found.toList, selectAgain = () => loadAsync(persistenceId, criteria))
    }
  }

  /**
   * Tries the snapshots one after the other, the latest first.
   *
   * An older one is only good enough when no events after it have been deleted. Otherwise the persistent actor would lose
   * them without any error.
   */
  private def loadFirst(
    candidates: List[SnapshotMetadata],
    selectAgain: () => Future[Option[SelectedSnapshot]]
  ): Future[Option[SelectedSnapshot]] = candidates match {
    case Nil               => Future.successful(None)
    case candidate :: rest =>
      snapshots.load(candidate).transformWith {
        case Success(Some(snapshot)) => Future.successful(Some(snapshot))
        // It was there a moment ago. So it has been deleted, and there may be a newer one now.
        case Success(None)              => selectAgain()
        case Failure(e) if rest.isEmpty =>
          log.warning("Failed to load snapshot [{}], last attempt. Caused by: {}", candidate, e)
          Future.failed(e)
        case Failure(e) =>
          deletedTo(candidate.persistenceId).flatMap { deletedTo =>
            if (deletedTo > rest.head.sequenceNr) {
              log.warning(
                "Failed to load snapshot [{}]. An older one can't replace it, because the events up to [{}] have been " +
                  "deleted. Caused by: {}",
                candidate,
                deletedTo,
                e
              )
              Future.failed(e)
            } else {
              log.warning("Failed to load snapshot [{}], trying older one. Caused by: {}", candidate, e)
              loadFirst(rest, selectAgain)
            }
          }
      }
  }

  /** The journal can be another plugin. Then the table doesn't exist, and we don't know what has been deleted. */
  private def deletedTo(persistenceId: String): Future[Long] =
    sequenceNrs.deletedTo(persistenceId).recover { case MissingTable() | MissingKeyspace() => 0L }

  override def saveAsync(metadata: SnapshotMetadata, snapshot: Any): Future[Unit] =
    snapshots.save(metadata, snapshot).flatMap(_ => FutureUnit)

  /**
   * Pekko also calls this with the metadata of a snapshot that could not be saved, because other stores may have written
   * a part of it. Here a write is atomic. That delete would only remove an older snapshot with the same sequence number.
   * It comes right after the `SaveSnapshotFailure`, and has the same instance of the metadata.
   */
  override def deleteAsync(metadata: SnapshotMetadata): Future[Unit] =
    if (notSaved.exists(_ eq metadata)) {
      notSaved = None
      FutureUnit
    } else snapshots.delete(metadata).flatMap(_ => FutureUnit)

  override def deleteAsync(persistenceId: String, criteria: SnapshotSelectionCriteria): Future[Unit] =
    snapshots.delete(persistenceId, criteria).flatMap(_ => FutureUnit)
}

private[scylladb] object ScyllaSnapshotStore {
  private case object Init
}
