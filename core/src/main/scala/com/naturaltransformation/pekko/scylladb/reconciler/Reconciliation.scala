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

package com.naturaltransformation.pekko.scylladb.reconciler

import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.PluginContext
import com.naturaltransformation.pekko.scylladb.journal._
import com.naturaltransformation.pekko.scylladb.query.{AllPersistenceIds, PersistenceIdEvents, TagViews}
import com.naturaltransformation.pekko.scylladb.reconciler.Reconciliation.actorNumber

import org.apache.pekko.actor.{ActorSystem, ClassicActorSystemProvider, ExtendedActorSystem}
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.{Done, NotUsed}

private[scylladb] object Reconciliation {
  private val actorNumber = new AtomicInteger
}

/**
 * For reconciling with tag_views table with the messages table. Can be used to fix data issues causes
 * by split brains or persistence ids running in multiple locations.
 *
 * Should not be run at the same time as an application.
 *
 * To support running in the same system as a journal the tag writers actor would need to be shared
 * and all the interleavings of the actor running at the same be considered.
 */
final class Reconciliation(systemProvider: ClassicActorSystemProvider, settings: ReconciliationSettings) {

  def this(systemProvider: ClassicActorSystemProvider) =
    this(
      systemProvider,
      new ReconciliationSettings(
        systemProvider.classicSystem.settings.config.getConfig("pekko.persistence.scylladb.reconciler")
      )
    )

  private val system: ActorSystem                 = systemProvider.classicSystem
  private implicit val ec: ExecutionContext       = system.dispatcher
  private implicit val materializer: Materializer = Materializer.matFromSystem(system)

  private val plugin = new PluginContext(system, settings.pluginLocation)
  import plugin.settings.eventsByTagSettings
  import plugin.{session, statements}

  private val tagTables =
    new TagTables(system, session, statements, eventsByTagSettings, settings.writeProfile, settings.readProfile)
  private val tagViews = new TagViews(system, session, statements, eventsByTagSettings, settings.readProfile)

  /**
   * Scans the given tag and deletes all events for the provided persistence ids.
   * All events for a persistence id have to be deleted as not to leave gaps in the
   * tag pid sequence numbers.
   *
   * As this has to scan the tag views table for the given tag it is more efficient to
   * delete several persistence ids at once.
   */
  def deleteTagViewForPersistenceIds(persistenceIds: Set[String], tag: String): Future[Done] =
    deleteTagViewForPersistenceIds(persistenceIds, tag, keepProgress = false)

  /** INTERNAL API */
  private[scylladb] def deleteTagViewForPersistenceIds(
    persistenceIds: Set[String],
    tag: String,
    keepProgress: Boolean
  ): Future[Done] =
    for {
      _ <- tagViews
             .positions(
               tag,
               Uuids.startOf(eventsByTagSettings.firstTimeBucket.key),
               Uuids.endOf(System.currentTimeMillis())
             )
             .filter { case (pid, _) => persistenceIds.contains(pid) }
             .mapAsync(1) { case (pid, position) =>
               val bucket = TimeBucket(position.offset, eventsByTagSettings.bucketSize)
               tagTables.deleteEvent(tag, bucket, position.offset, pid, position.tagPidSequenceNr)
             }
             .runWith(Sink.ignore)
      // Not all at once, because the driver refuses too many requests at the same time.
      _ <- Source(persistenceIds)
             .mapAsync(10) { pid =>
               val progress = if (keepProgress) Future.successful(Done) else tagTables.deleteProgress(tag, pid)
               progress.zip(tagTables.deleteScanning(pid))
             }
             .runWith(Sink.ignore)
    } yield Done

  /**
   * Assumes that the tag views table contains no elements for the given persistence id.
   * Either because tag_views and tag_progress have truncated for this given persistence id
   * or tag writing has never been enabled
   */
  def rebuildTagViewForPersistenceIds(persistenceId: String): Future[Done] = {
    val tagWriters = system
      .asInstanceOf[ExtendedActorSystem]
      .systemActorOf(
        TagWriters.props(eventsByTagSettings.tagWriterSettings, tagTables),
        s"pekko-scylladb-reconciliation-${actorNumber.incrementAndGet()}"
      )
    val events        = new PersistenceIdEvents(session, statements, plugin.settings, settings.readProfile)
    val serialization = new EventSerialization(system, eventsByTagSettings.bucketSize, async = false)
    val rebuilt       = new TagRecovery(system, tagTables, events, serialization, tagWriters).rebuild(persistenceId)
    // All events have been written by then, because the rebuild waits for them.
    rebuilt.onComplete(_ => system.stop(tagWriters))
    rebuilt
  }

  /**
   * Returns all the tags in the journal. This is not an efficient query for ScyllaDB so it is better
   * to calculate tags for calls to deleteTagViewForPersistenceId another way. It reads the whole
   * tag_write_progress table, and keeps all tags in memory.
   *
   * Prefer to do batches of persistence ids at a time getting the tags just for that persistence id.
   *
   * This may not return tags that have just been used for the first time.
   */
  def allTags(): Source[String, NotUsed] =
    tagTables
      .allTags()
      .statefulMap(() => Set.empty[String])(
        (seen, tag) => (seen + tag, Option.when(!seen.contains(tag))(tag)),
        _ => None
      )
      .collect { case Some(tag) => tag }

  /**
   * Select all the tags for the given persistence id. This may not return tags that
   * have just been used for the first time.
   */
  def tagsForPersistenceId(persistenceId: String): Future[Set[String]] =
    tagTables.readProgress(persistenceId).map(_.keySet)

  /** Truncate all tables and all metadata so that it can be rebuilt */
  def truncateTagView(): Future[Done] = tagTables.truncateAll()

  /** Fills the all_persistence_ids table from the messages table. This is slow, because it reads the whole table. */
  def rebuildAllPersistenceIds(): Future[Done] = {
    val writer = new EventWriter(session, statements, plugin.settings.journalSettings)
    new AllPersistenceIds(plugin).currentFromMessages().mapAsync(10)(writer.registerPersistenceId).runWith(Sink.ignore)
  }
}
