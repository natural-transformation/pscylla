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

package com.naturaltransformation.pekko.scylladb.cleanup

import java.lang.{Integer => JInt, Long => JLong}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

import com.datastax.oss.driver.api.core.cql.Row
import com.typesafe.config.ConfigValueFactory

import com.naturaltransformation.pekko.scylladb.journal.{EventDeletion, SequenceNrs}
import com.naturaltransformation.pekko.scylladb.reconciler.{Reconciliation, ReconciliationSettings}
import com.naturaltransformation.pekko.scylladb.session.MissingTable
import com.naturaltransformation.pekko.scylladb.snapshot.{SnapshotStatements, SnapshotTable}
import com.naturaltransformation.pekko.scylladb.{FutureDone, PluginContext}

import org.apache.pekko.Done
import org.apache.pekko.actor.{ActorSystem, ClassicActorSystemProvider}
import org.apache.pekko.event.Logging
import org.apache.pekko.pattern.timeout
import org.apache.pekko.persistence.{SnapshotMetadata, SnapshotSelectionCriteria}
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Sink

/**
 * Tool for deleting all events and/or snapshots for a given list of `persistenceIds` without using persistent actors.
 * It's important that the actors with corresponding `persistenceId` are not running
 * at the same time as using the tool.
 *
 * If `neverUsePersistenceIdAgain` is `true` then the highest used sequence number is deleted and
 * the `persistenceId` should not be used again, since it would be confusing to reuse the same sequence
 * numbers for new events.
 *
 * When a list of `persistenceIds` are given they are deleted sequentially in the order
 * of the list. It's possible to parallelize the deletes by running several cleanup operations
 * at the same time operating on different sets of `persistenceIds`.
 *
 * WARNING: deleting events is generally discouraged in event sourced systems.
 *          once deleted the event by tag view can not be re-built
 */
final class Cleanup(systemProvider: ClassicActorSystemProvider, settings: CleanupSettings) {

  def this(systemProvider: ClassicActorSystemProvider) =
    this(
      systemProvider,
      new CleanupSettings(systemProvider.classicSystem.settings.config.getConfig("pekko.persistence.scylladb.cleanup"))
    )

  import settings._

  private val system: ActorSystem                 = systemProvider.classicSystem
  private implicit val ec: ExecutionContext       = system.dispatcher
  private implicit val materializer: Materializer = Materializer.matFromSystem(system)
  private val log                                 = Logging(system, classOf[Cleanup])

  private val plugin           = new PluginContext(system, pluginLocation)
  private val journalSettings  = plugin.settings.journalSettings
  private val snapshotSettings = plugin.settings.snapshotSettings

  private val events = new EventDeletion(
    plugin.session,
    plugin.statements,
    journalSettings,
    new SequenceNrs(plugin.session, plugin.statements, journalSettings, journalSettings.readProfile),
    log
  )
  private val snapshots          = new SnapshotTable(system, plugin.session, snapshotSettings)
  private val snapshotStatements = new SnapshotStatements(snapshotSettings)
  // The settings of a second plugin are a copy of the default ones, and the copy still has the location of the default
  // plugin. So use our own location, or else the events of the wrong plugin are deleted.
  private lazy val tags = new Reconciliation(
    system,
    new ReconciliationSettings(
      system.settings.config
        .getConfig(s"$pluginLocation.reconciler")
        .withValue("plugin-location", ConfigValueFactory.fromAnyRef(pluginLocation))
    )
  )

  if (dryRun)
    log.info("Cleanup running in dry run mode. No operations will be executed against the database, only logged")

  // ---- snapshots ----

  /**
   * Keep all snapshots that occurred after `keepAfterUnixTimestamp`.
   * If fewer than `snapshotsToKeep` occurred after `keepAfterUnixTimestamp` at least that many
   * are kept. Setting this to 1 ensures that at least snapshot is kept even if it
   * is older than the `keepAfterUnixTimestamp`
   *
   * If only N number of snapshot should be kept prefer overload without timestamp
   * as it is more efficient.
   *
   * The returned snapshot metadata can be used to issue deletes for events older than the oldest
   * snapshot.
   *
   * @return the snapshot meta of the oldest remaining snapshot. None if there are no snapshots
   */
  def deleteBeforeSnapshot(
    persistenceId: String,
    snapshotsToKeep: Int,
    keepAfterUnixTimestamp: Long
  ): Future[Option[SnapshotMetadata]] = {
    require(snapshotsToKeep >= 1, "must keep at least one snapshot")
    require(keepAfterUnixTimestamp >= 0, "keepAfter must be greater than 0")
    plugin.session.prepare(snapshotStatements.selectAllMetadata).flatMap { ps =>
      plugin.session
        .select(ps.bind(persistenceId).setExecutionProfileName(snapshotSettings.readProfile))
        .zipWithIndex
        // Don't stop at the first one that is too old. The clocks of two nodes differ, so there can be a newer one before it.
        .filter { case (row, index) => row.getLong("timestamp") > keepAfterUnixTimestamp || index < snapshotsToKeep }
        .map { case (row, _) => row }
        .runWith(Sink.lastOption)
        .flatMap(deleteBefore(persistenceId, _))
    }
  }

  /**
   * Keep N snapshots and delete all older snapshots along.
   *
   * This operation is much cheaper than including the timestamp because it can use the primary key and limit.
   *
   * @return the snapshot meta of the oldest remaining snapshot. None if there are no snapshots. This can be used to
   *         delete events from before the snapshot.
   */
  def deleteBeforeSnapshot(persistenceId: String, maxSnapshotsToKeep: Int): Future[Option[SnapshotMetadata]] = {
    require(maxSnapshotsToKeep >= 1, "Must keep at least one snapshot")
    for {
      ps   <- plugin.session.prepare(snapshotStatements.selectLatestMetadata)
      rows <- plugin.session.selectAll(
                ps.bind(persistenceId, maxSnapshotsToKeep: JInt).setExecutionProfileName(snapshotSettings.readProfile)
              )
      oldest <- deleteBefore(persistenceId, rows.lastOption)
    } yield oldest
  }

  /** @param oldest the oldest snapshot to keep */
  private def deleteBefore(persistenceId: String, oldest: Option[Row]): Future[Option[SnapshotMetadata]] =
    oldest match {
      case None =>
        log.debug("persistence id [{}] has 0 snapshots, no deletes issued", persistenceId)
        Future.successful(None)
      case Some(row) =>
        val metadata = SnapshotMetadata(persistenceId, row.getLong("sequence_nr"), row.getLong("timestamp"))
        run(s"delete snapshots of [$persistenceId] before sequence number [${metadata.sequenceNr}]") {
          plugin.session.prepare(snapshotStatements.deleteSnapshotsBefore).flatMap { ps =>
            plugin.session.executeWrite(
              ps.bind(persistenceId, metadata.sequenceNr: JLong).setExecutionProfileName(snapshotSettings.writeProfile)
            )
          }
        }.map(_ => Some(metadata))
    }

  /** Delete all snapshots related to one single `persistenceId`. Events are not deleted. */
  def deleteAllSnapshots(persistenceId: String): Future[Done] =
    run(s"delete all snapshots of [$persistenceId]") {
      snapshots.delete(persistenceId, SnapshotSelectionCriteria(maxSequenceNr = Long.MaxValue))
    }

  /** Delete all snapshots related to the given list of `persistenceIds`. Events are not deleted. */
  def deleteAllSnapshots(persistenceIds: Seq[String]): Future[Done] =
    foreach(persistenceIds, "deleteAllSnapshots")(deleteAllSnapshots(_))

  // ---- events ----

  /**
   * Delete all events before a sequenceNr for the given persistence id.
   *
   * @param persistenceId the persistence id to delete for
   * @param toSequenceNr sequence nr (inclusive) to delete up to
   */
  def deleteEventsTo(persistenceId: String, toSequenceNr: Long): Future[Done] =
    run(s"delete events of [$persistenceId] up to sequence number [$toSequenceNr]") {
      events.deleteExisting(persistenceId, toSequenceNr).map(_ => Done)
    }

  /** Delete all events related to one single `persistenceId`. Snapshots are not deleted. */
  def deleteAllEvents(persistenceId: String, neverUsePersistenceIdAgain: Boolean): Future[Done] =
    run(s"delete all events of [$persistenceId], never use it again [$neverUsePersistenceIdAgain]") {
      events.deleteAll(persistenceId).flatMap { _ =>
        if (neverUsePersistenceIdAgain) events.forget(persistenceId) else FutureDone
      }
    }

  /** Delete all events related to the given list of `persistenceIds`. Snapshots are not deleted. */
  def deleteAllEvents(persistenceIds: Seq[String], neverUsePersistenceIdAgain: Boolean): Future[Done] =
    foreach(persistenceIds, "deleteAllEvents")(deleteAllEvents(_, neverUsePersistenceIdAgain))

  /**
   * Delete all events from `tag_views` table related to to one single `persistenceId`.
   * Events in `messages` (journal) table are not deleted and snapshots are not deleted.
   */
  def deleteAllTaggedEvents(persistenceId: String): Future[Done] =
    deleteTaggedEvents(persistenceId, keepNumbers = false)

  /** @param keepNumbers whether new events are numbered on. Queries drop them if they get numbers that have been used. */
  private def deleteTaggedEvents(persistenceId: String, keepNumbers: Boolean): Future[Done] =
    tagsOf(persistenceId).flatMap { all =>
      all.foldLeft(FutureDone) { (previous, tag) =>
        previous.flatMap { _ =>
          // This reads the whole tag, so the timeout for single operations doesn't make sense.
          run(s"delete events of [$persistenceId] with tag [$tag] from the tag view", withTimeout = false) {
            tags.deleteTagViewForPersistenceIds(Set(persistenceId), tag, keepNumbers)
          }
        }
      }
    }

  /** There are no tags if events by tag are switched off, and the tables for them don't exist. */
  private def tagsOf(persistenceId: String): Future[Set[String]] =
    tags.tagsForPersistenceId(persistenceId).recover {
      case MissingTable() if !plugin.settings.eventsByTagSettings.eventsByTagEnabled => Set.empty
    }

  /**
   * Delete all events from `tag_views` table related to the given list of `persistenceIds`.
   * Events in `messages` (journal) table are not deleted and snapshots are not deleted.
   */
  def deleteAllTaggedEvents(persistenceIds: Seq[String]): Future[Done] =
    foreach(persistenceIds, "deleteAllTaggedEvents")(deleteAllTaggedEvents(_))

  // ---- events and snapshots ----

  /**
   * Deletes all but the last N snapshots and deletes all events before this snapshot
   * Does not delete from the tag_views table
   */
  def cleanupBeforeSnapshot(persistenceId: String, nrSnapshotsToKeep: Int): Future[Done] =
    deleteBeforeSnapshot(persistenceId, nrSnapshotsToKeep).flatMap(deleteEventsBefore)

  /**
   * Deletes all events for the given persistence id from before the first after keepAfter.
   * If there are not enough snapshots to satisfy nrSnapshotsToKeep then snapshots before
   * keepAfter will also be kept.
   */
  def cleanupBeforeSnapshot(persistenceId: String, nrSnapshotsToKeep: Int, keepAfter: Long): Future[Done] =
    deleteBeforeSnapshot(persistenceId, nrSnapshotsToKeep, keepAfter).flatMap(deleteEventsBefore)

  /** See single persistenceId overload for what is done for each persistence id */
  def cleanupBeforeSnapshot(persistenceIds: Seq[String], nrSnapshotsToKeep: Int): Future[Done] =
    foreach(persistenceIds, "cleanupBeforeSnapshot")(cleanupBeforeSnapshot(_, nrSnapshotsToKeep))

  /** See single persistenceId overload for what is done for each persistence id */
  def cleanupBeforeSnapshot(persistenceIds: Seq[String], nrSnapshotsToKeep: Int, keepAfter: Long): Future[Done] =
    foreach(persistenceIds, "cleanupBeforeSnapshot")(cleanupBeforeSnapshot(_, nrSnapshotsToKeep, keepAfter))

  private def deleteEventsBefore(oldestSnapshot: Option[SnapshotMetadata]): Future[Done] =
    oldestSnapshot.fold(FutureDone)(snapshot => deleteEventsTo(snapshot.persistenceId, snapshot.sequenceNr))

  /**
   * Delete everything related to one single `persistenceId`. All events,  tagged events, and
   * snapshots are deleted.
   *
   * Wait about a minute after the persistent actor has stopped. Until then the journal can still write a row for it to
   * the tag_scanning table (see `scanning-flush-interval`). That does no harm, but nobody deletes it.
   */
  def deleteAll(persistenceId: String, neverUsePersistenceIdAgain: Boolean): Future[Done] =
    for {
      _ <- deleteAllEvents(persistenceId, neverUsePersistenceIdAgain)
      _ <- deleteAllSnapshots(persistenceId)
      _ <- deleteTaggedEvents(persistenceId, keepNumbers = !neverUsePersistenceIdAgain)
    } yield Done

  /**
   * Delete everything related to the given list of `persistenceIds`. All events, tagged events, and
   * snapshots are deleted.
   */
  def deleteAll(persistenceIds: Seq[String], neverUsePersistenceIdAgain: Boolean): Future[Done] =
    foreach(persistenceIds, "deleteAll")(deleteAll(_, neverUsePersistenceIdAgain))

  // ---- helpers ----

  /** Every change of the database goes through here, so that a dry run never changes anything. */
  private def run(description: String, withTimeout: Boolean = true)(operation: => Future[Done]): Future[Done] =
    if (dryRun) {
      log.info("dry run: {}", description)
      FutureDone
    } else if (withTimeout) timeout(operationTimeout, system.scheduler)(operation)
    else operation

  private def foreach(persistenceIds: Seq[String], name: String)(operation: String => Future[Done]): Future[Done] = {
    val size = persistenceIds.size
    log.info("Cleanup started {} of [{}] persistenceId.", name, size)
    val result = persistenceIds.zipWithIndex.foldLeft(FutureDone) { case (previous, (pid, index)) =>
      previous.flatMap { _ =>
        if (index > 0 && index % logProgressEvery == 0) log.info("Cleanup {} [{}] of [{}].", name, index, size)
        operation(pid)
      }
    }
    result.onComplete {
      case Success(_) => log.info("Cleanup completed {} of [{}] persistenceId.", name, size)
      case Failure(e) => log.error(e, "Cleanup {} failed.", name)
    }
    result
  }
}
