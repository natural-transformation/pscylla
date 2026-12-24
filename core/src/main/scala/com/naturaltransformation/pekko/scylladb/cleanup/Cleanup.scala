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

package com.naturaltransformation.pekko.scylladb.cleanup

import java.lang.{Integer => JInt, Long => JLong}

import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.cql.Row

import com.naturaltransformation.pekko.scylladb.journal.{EventDeletion, SequenceNrs}
import com.naturaltransformation.pekko.scylladb.reconciler.Reconciliation
import com.naturaltransformation.pekko.scylladb.session.{MissingKeyspace, MissingTable}
import com.naturaltransformation.pekko.scylladb.snapshot.{SnapshotStatements, SnapshotTable}
import com.naturaltransformation.pekko.scylladb.{FutureDone, PluginContext, PluginSettings}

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
 * Wait a minute or two after the persistent actors have stopped. Until then the journal can still write rows for them. And
 * when the clock of their node is ahead, a delete doesn't remove what they have just written.
 *
 * If an operation fails, repeat it before the persistence ids are used again. All operations can be repeated.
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

  /**
   * For another plugin, with the settings in its `cleanup` section.
   *
   * @param configPath path of the plugin configuration, for example `second-scylladb-plugin`
   */
  def this(systemProvider: ClassicActorSystemProvider, configPath: String) =
    this(
      systemProvider,
      new CleanupSettings(PluginSettings.toolConfig(systemProvider.classicSystem, configPath, "cleanup"))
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
  private lazy val tags          = new Reconciliation(system, pluginLocation)

  log.info(
    "Cleanup of plugin [{}] with the keyspaces [{}] and [{}]",
    pluginLocation,
    journalSettings.keyspace.name,
    snapshotSettings.keyspace.name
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
    inTime {
      plugin.session.prepare(snapshotStatements.selectAllMetadata).flatMap { ps =>
        plugin.session
          .select(ps.bind(persistenceId).setExecutionProfileName(snapshotSettings.readProfile))
          .zipWithIndex
          // Don't stop at the first one that is too old. The clocks of two nodes differ, so there can be a newer one
          // before it.
          .filter { case (row, index) => row.getLong("timestamp") > keepAfterUnixTimestamp || index < snapshotsToKeep }
          .map { case (row, _) => row }
          .runWith(Sink.lastOption)
      }
    }.flatMap(deleteBefore(persistenceId, _))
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
    inTime {
      plugin.session.prepare(snapshotStatements.selectLatestMetadata).flatMap { ps =>
        plugin.session.selectAll(
          ps.bind(persistenceId, maxSnapshotsToKeep: JInt).setExecutionProfileName(snapshotSettings.readProfile)
        )
      }
    }.flatMap(rows => deleteBefore(persistenceId, rows.lastOption))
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
   *
   * This reads all events with the same tags since `events-by-tag.first-time-bucket`, with one query for every time bucket.
   * By default that is in 2015, so it takes some minutes for every tag. Set it to the time of the first event. Tagged
   * events before that are only deleted when they are still in the journal.
   */
  def deleteAllTaggedEvents(persistenceId: String): Future[Done] =
    deleteTaggedEvents(persistenceId, keepNumbers = false)

  /** @param keepNumbers whether new events are numbered on. Queries drop them if they get numbers that have been used. */
  private def deleteTaggedEvents(persistenceId: String, keepNumbers: Boolean): Future[Done] =
    tagsOf(persistenceId).flatMap { all =>
      val ofJournal =
        if (all.isEmpty) FutureDone
        else
          run(s"delete events of [$persistenceId] that are in the journal from the tag view", withTimeout = false) {
            tags.deleteTaggedEventsOfJournal(persistenceId)
          }
      all.foldLeft(ofJournal) { (previous, tag) =>
        previous.flatMap { _ =>
          // This reads the whole tag, so the timeout for single operations doesn't make sense.
          run(s"delete events of [$persistenceId] with tag [$tag] from the tag view", withTimeout = false) {
            tags.deleteTagViewForPersistenceIds(Set(persistenceId), tag, keepNumbers)
          }
        }
      }
    }

  /**
   * The tags whose progress has been saved, and those of the events in the journal. Usually that is the same, but not when
   * the node has stopped at the wrong moment.
   *
   * There are no tags if events by tag are switched off, and the tables for them don't exist.
   */
  private def tagsOf(persistenceId: String): Future[Set[String]] =
    (for {
      saved     <- inTime(tags.tagsForPersistenceId(persistenceId))
      ofJournal <- tags.taggedEvents(persistenceId).runFold(Set.empty[String])(_ ++ _._2)
    } yield saved ++ ofJournal).recover {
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
   * snapshots are deleted. See `deleteAllTaggedEvents` for how long that takes.
   */
  def deleteAll(persistenceId: String, neverUsePersistenceIdAgain: Boolean): Future[Done] =
    for {
      _ <- events.checkSupported()
      // The events come last. When this is repeated after a failure, they still tell which tags there are, and the
      // persistence id is still in the list of all persistence ids.
      _ <- deleteTaggedEvents(persistenceId, keepNumbers = !neverUsePersistenceIdAgain)
      _ <- deleteAllSnapshots(persistenceId).recover { case MissingTable() | MissingKeyspace() =>
             // An application that only uses the journal
             log.warning("There is no table for snapshots, so there are none of [{}] to delete.", persistenceId)
             Done
           }
      _ <- deleteAllEvents(persistenceId, neverUsePersistenceIdAgain)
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
    } else if (withTimeout) inTime(operation)
    else operation

  private def inTime[T](operation: => Future[T]): Future[T] = timeout(operationTimeout, system.scheduler)(operation)

  private def foreach(persistenceIds: Seq[String], name: String)(operation: String => Future[Done]): Future[Done] = {
    val size = persistenceIds.size
    log.info("Cleanup started {} of [{}] persistenceId.", name, size)
    val result = persistenceIds.zipWithIndex.foldLeft(FutureDone) { case (previous, (pid, index)) =>
      previous.flatMap { _ =>
        if (index > 0 && index % logProgressEvery == 0) log.info("Cleanup {} [{}] of [{}].", name, index, size)
        val done = Future.delegate(operation(pid))
        done.failed.foreach { e =>
          log.error(e, "Cleanup {} failed for [{}], after [{}] of [{}] persistenceId.", name, pid, index, size)
        }
        done
      }
    }
    result.foreach(_ => log.info("Cleanup completed {} of [{}] persistenceId.", name, size))
    result
  }
}
