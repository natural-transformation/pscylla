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

package com.naturaltransformation.pekko.scylladb.reconciler

import java.lang.{Long => JLong}
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.journal._
import com.naturaltransformation.pekko.scylladb.query.{AllPersistenceIds, PersistenceIdEvents, TagViews}
import com.naturaltransformation.pekko.scylladb.reconciler.Reconciliation.actorNumber
import com.naturaltransformation.pekko.scylladb.{PluginContext, PluginSettings, Retries}

import org.apache.pekko.actor.{ActorSystem, ClassicActorSystemProvider, ExtendedActorSystem, Scheduler}
import org.apache.pekko.event.Logging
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

  /**
   * For another plugin, with the settings in its `reconciler` section.
   *
   * @param configPath path of the plugin configuration, for example `second-scylladb-plugin`
   */
  def this(systemProvider: ClassicActorSystemProvider, configPath: String) =
    this(
      systemProvider,
      new ReconciliationSettings(PluginSettings.toolConfig(systemProvider.classicSystem, configPath, "reconciler"))
    )

  private val system: ActorSystem                 = systemProvider.classicSystem
  private implicit val ec: ExecutionContext       = system.dispatcher
  private implicit val materializer: Materializer = Materializer.matFromSystem(system)
  private implicit val scheduler: Scheduler       = system.scheduler
  private val log                                 = Logging(system, classOf[Reconciliation])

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
   * delete several persistence ids at once. There is one query for every time bucket since
   * `events-by-tag.first-time-bucket`. Set that to the time of the first event, because by
   * default it is in 2015. Older events are not deleted.
   *
   * If this fails then do it again before the persistence ids are used. Otherwise a part of their
   * events is missing in the tag views, and no recovery repairs that.
   */
  def deleteTagViewForPersistenceIds(persistenceIds: Set[String], tag: String): Future[Done] =
    deleteTagViewForPersistenceIds(persistenceIds, tag, keepProgress = false)

  /** INTERNAL API: `keepProgress` is needed when the persistence ids get new events, which must not start with number 1. */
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
               Uuids.endOf(System.currentTimeMillis()),
               withRetries = true
             )
             .filter { case (pid, _) => persistenceIds.contains(pid) }
             .mapAsync(1) { case (pid, position) => deleteEvent(tag, position.offset, pid) }
             .runWith(Sink.ignore)
      // Not all at once, because the driver refuses too many requests at the same time.
      _ <- Source(persistenceIds)
             .mapAsync(10) { pid =>
               val progress = if (keepProgress) Future.successful(Done) else tagTables.deleteProgress(tag, pid)
               progress.zip(tagTables.deleteScanning(pid))
             }
             .runWith(Sink.ignore)
    } yield Done

  /** INTERNAL API: when the events in the journal were written, and their tags. Only of events with tags. */
  private[scylladb] def taggedEvents(persistenceId: String): Source[(UUID, Set[String]), NotUsed] = {
    val sequenceNrs = new SequenceNrs(session, statements, plugin.settings.journalSettings, settings.readProfile)
    Source
      .futureSource(for {
        highest <- sequenceNrs.highest(persistenceId, from = 0)
        ps      <- session.prepare(statements.selectTagsOfEvents)
      } yield {
        // Events can be in the partition after their own one.
        val last = Partitions.partitionNr(highest, plugin.settings.journalSettings.targetPartitionSize) + 1
        Source(0L to last).flatMapConcat { partition =>
          session.select(ps.bind(persistenceId, partition: JLong).setExecutionProfileName(settings.readProfile))
        }
      })
      .mapMaterializedValue(_ => NotUsed)
      .map(row => row.getUuid("timestamp") -> row.getSet("tags", classOf[String]).asScala.toSet)
      .filter { case (_, tags) => tags.nonEmpty }
  }

  /**
   * INTERNAL API: deletes the rows in the tag views of all events that are in the journal. It knows where they are, so it
   * also finds what a scan doesn't: events before `first-time-bucket`.
   */
  private[scylladb] def deleteTaggedEventsOfJournal(persistenceId: String): Future[Done] =
    taggedEvents(persistenceId)
      .mapAsync(1) { case (offset, tags) => Future.traverse(tags)(deleteEvent(_, offset, persistenceId)) }
      .runWith(Sink.ignore)

  /** Tries again after a failure. Otherwise a part of the events would be left, and no recovery repairs that. */
  private def deleteEvent(tag: String, offset: UUID, persistenceId: String): Future[Done] =
    Retries.retry(
      eventsByTagSettings.retrySettings,
      onFailure = (attempt, reason, nextRetry) =>
        log.warning(
          s"Delete from tag [$tag] failed. Attempt $attempt. Next retry in: ${nextRetry.toCoarsest}. Reason: $reason"
        )
    )(() => tagTables.deleteEvent(tag, offset, persistenceId))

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

  /**
   * Truncate all tables and all metadata so that it can be rebuilt
   *
   * ScyllaDB waits until other changes of the cluster are done, for example a new table or a new node. This fails when
   * that takes longer than a minute, but ScyllaDB may still truncate the table later. So do it again until it succeeds,
   * before anything else is written.
   */
  def truncateTagView(): Future[Done] = tagTables.truncateAll()

  /** Fills the all_persistence_ids table from the messages table. This is slow, because it reads the whole table. */
  def rebuildAllPersistenceIds(): Future[Done] = {
    val insert = session.prepareOnce(statements.insertIntoAllPersistenceIds)
    new AllPersistenceIds(plugin, settings.readProfile)
      .currentFromMessages()
      .mapAsync(10) { pid =>
        insert.futureResult().flatMap { ps =>
          session.executeWrite(ps.bind(pid).setExecutionProfileName(settings.writeProfile))
        }
      }
      .runWith(Sink.ignore)
  }
}
