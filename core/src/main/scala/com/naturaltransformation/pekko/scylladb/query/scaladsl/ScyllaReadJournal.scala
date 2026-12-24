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

package com.naturaltransformation.pekko.scylladb.query.scaladsl

import java.net.URLEncoder
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID

import scala.collection.immutable
import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.{FutureDone, PluginContext}
import com.naturaltransformation.pekko.scylladb.journal.EventSerialization
import com.naturaltransformation.pekko.scylladb.query._
import com.naturaltransformation.pekko.scylladb.session.ScyllaSession

import org.apache.pekko.actor.ExtendedActorSystem
import org.apache.pekko.event.Logging
import org.apache.pekko.persistence.query._
import org.apache.pekko.persistence.query.scaladsl._
import org.apache.pekko.persistence.{Persistence, PersistentRepr}
import org.apache.pekko.stream.scaladsl.{Flow, Source}
import org.apache.pekko.{Done, NotUsed}

object ScyllaReadJournal {

  /**
   * The default identifier for [[ScyllaReadJournal]] to be used with
   * `org.apache.pekko.persistence.query.PersistenceQuery#readJournalFor`.
   *
   * The value is `"pekko.persistence.scylladb.query"` and corresponds
   * to the absolute path to the read journal configuration entry.
   */
  final val Identifier = "pekko.persistence.scylladb.query"
}

/**
 * Scala API `org.apache.pekko.persistence.query.scaladsl.ReadJournal` implementation for ScyllaDB.
 *
 * It is retrieved with:
 * {{{
 * val queries = PersistenceQuery(system).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)
 * }}}
 *
 * Corresponding Java API is in [[com.naturaltransformation.pekko.scylladb.query.javadsl.ScyllaReadJournal]].
 *
 * Configuration settings can be defined in the configuration section with the
 * absolute path corresponding to the identifier, which is `"pekko.persistence.scylladb.query"`
 * for the default [[ScyllaReadJournal#Identifier]]. See `reference.conf`.
 */
final class ScyllaReadJournal private[query] (system: ExtendedActorSystem, configPath: String)
    extends ReadJournal
    with PersistenceIdsQuery
    with CurrentPersistenceIdsQuery
    with EventsByPersistenceIdQuery
    with CurrentEventsByPersistenceIdQuery
    with EventsByTagQuery
    with CurrentEventsByTagQuery {

  // shared config is one level above the query plugin specific
  private val plugin = new PluginContext(system, configPath.stripSuffix(".query"))
  import plugin.settings.{eventsByTagSettings, querySettings}

  private implicit val ec: ExecutionContext = system.dispatchers.lookup(querySettings.pluginDispatcher)

  if (eventsByTagSettings.eventsByTagEnabled && eventsByTagSettings.eventualConsistency < 2.seconds)
    Logging(system, classOf[ScyllaReadJournal]).warning(
      "[{}.events-by-tag.eventual-consistency-delay] is [{}]. Queries by tag can miss events when it is below 2 seconds.",
      plugin.configPath,
      eventsByTagSettings.eventualConsistency
    )

  // event adapters are defined in the write section
  private val eventAdapters = Persistence(system).adaptersFor(s"${plugin.configPath}.journal")
  private val serialization =
    new EventSerialization(system, eventsByTagSettings.bucketSize, async = querySettings.deserializationParallelism > 1)

  private val eventsOfPersistenceId =
    new PersistenceIdEvents(plugin.session, plugin.statements, plugin.settings, querySettings.readProfile)
  private val tagViews =
    new TagViews(system, plugin.session, plugin.statements, eventsByTagSettings, querySettings.readProfile)
  private val eventsOfTag       = new TagEvents(system, tagViews, plugin.settings)
  private val allPersistenceIds = new AllPersistenceIds(plugin, querySettings.readProfile)

  /** Data Access Object for arbitrary queries or updates. */
  val session: ScyllaSession = plugin.session

  /**
   * Initialize connection to ScyllaDB and prepared statements.
   * It is not required to do this and it will happen lazily otherwise.
   * It is also not required to wait until this Future is complete to start
   * using the read journal.
   */
  def initialize(): Future[Done] = {
    val eventsReady = eventsOfPersistenceId.initialize()
    val tagsReady   = if (eventsByTagSettings.eventsByTagEnabled) tagViews.initialize() else FutureDone
    eventsReady.zip(tagsReady).map(_ => Done)
  }

  /**
   * Use this as the UUID offset in `eventsByTag` queries when you want all
   * events from the beginning of time.
   */
  val firstOffset: UUID = eventsOfTag.firstOffset

  /**
   * Create a time based UUID that can be used as offset in `eventsByTag`
   * queries. The `timestamp` is a unix timestamp (as returned by
   * `System#currentTimeMillis`).
   */
  def offsetUuid(timestamp: Long): UUID =
    if (timestamp == 0L) firstOffset else Uuids.startOf(timestamp)

  /**
   * Create a time based UUID that can be used as offset in `eventsByTag`
   * queries. The `timestamp` is a unix timestamp (as returned by
   * `System#currentTimeMillis`).
   */
  def timeBasedUUIDFrom(timestamp: Long): Offset =
    if (timestamp == 0L) NoOffset
    else TimeBasedUUID(offsetUuid(timestamp))

  /**
   * Convert a `TimeBasedUUID` to a unix timestamp (as returned by
   * `System#currentTimeMillis`).
   */
  def timestampFrom(offset: TimeBasedUUID): Long = Uuids.unixTimestamp(offset.value)

  /**
   * `eventsByTag` is used for retrieving events that were marked with
   * a given tag, e.g. all events of an Aggregate Root type.
   *
   * To tag events you create an `org.apache.pekko.persistence.journal.EventAdapter` that wraps the events
   * in a `org.apache.pekko.persistence.journal.Tagged` with the given `tags`.
   *
   * You can use [[org.apache.pekko.persistence.query.NoOffset NoOffset]] to retrieve all events with a given tag or
   * retrieve a subset of all events by specifying a `TimeBasedUUID` `offset`.
   *
   * The offset of each event is provided in the streamed envelopes returned,
   * which makes it possible to resume the stream at a later point from a given offset.
   * The `offset` parameter is exclusive, i.e. the event corresponding to the given `offset` parameter is not
   * included in the stream. The `Offset` type is `org.apache.pekko.persistence.query.TimeBasedUUID`.
   *
   * For querying events that happened after a long unix timestamp you can use [[timeBasedUUIDFrom]]
   * to create the offset to use with this method.
   *
   * In addition to the `offset` the envelope also provides `persistenceId` and `sequenceNr`
   * for each event. The `sequenceNr` is the sequence number for the persistent actor with the
   * `persistenceId` that persisted the event. The `persistenceId` + `sequenceNr` is an unique
   * identifier for the event.
   *
   * The returned event stream is ordered by the offset (timestamp), which corresponds
   * to the same order as the write journal stored the events, with inaccuracy due to clock skew
   * between different nodes. The same stream elements (in same order) are returned for multiple
   * executions of the query on a best effort basis. The query is using a batched writes to a
   * separate table so is eventually consistent.
   * This means that different queries may see different
   * events for the latest events, but eventually the result will be ordered by timestamp
   * (ScyllaDB timeuuid column).
   *
   * However a strong guarantee is provided that events for a given persistenceId will
   * be delivered in order, the eventual consistency is only for ordering of events
   * from different persistenceIds.
   *
   * The stream is not completed when it reaches the end of the currently stored events,
   * but it continues to push new events when new events are persisted.
   * Corresponding query that is completed when it reaches the end of the currently
   * stored events is provided by [[currentEventsByTag]].
   *
   * The stream is completed with failure if there is a failure in executing the query in the
   * backend journal.
   */
  override def eventsByTag(tag: String, offset: Offset): Source[EventEnvelope, NotUsed] =
    eventsOfTag.live(tag, offset).via(tagEnvelopes).named("eventsByTag-" + URLEncoder.encode(tag, UTF_8))

  /**
   * Same type of query as `eventsByTag` but the event stream
   * is completed immediately when it reaches the end of the "result set". Events that are
   * stored after the query is completed are not included in the event stream.
   *
   * Use `NoOffset` when you want all events from the beginning of time.
   * To acquire an offset from a long unix timestamp to use with this query, you can use [[timeBasedUUIDFrom]].
   */
  override def currentEventsByTag(tag: String, offset: Offset): Source[EventEnvelope, NotUsed] =
    eventsOfTag.current(tag, offset).via(tagEnvelopes).named("currentEventsByTag-" + URLEncoder.encode(tag, UTF_8))

  private def tagEnvelopes: Flow[TagViewRow, EventEnvelope, NotUsed] =
    Flow[TagViewRow]
      .mapAsync(querySettings.deserializationParallelism) { found =>
        serialization.persistentReprAndOffset(found.row).map { case (event, written) =>
          toEnvelopes(event, written, offset = found.resumeFrom.fold(written)(TimeBasedUUID(_)))
        }
      }
      .mapConcat(identity)

  /**
   * `eventsByPersistenceId` is used to retrieve a stream of events for a particular persistenceId.
   *
   * The `EventEnvelope` contains the event and provides `persistenceId` and `sequenceNr`
   * for each event. The `sequenceNr` is the sequence number for the persistent actor with the
   * `persistenceId` that persisted the event. The `persistenceId` + `sequenceNr` is an unique
   * identifier for the event.
   *
   * `fromSequenceNr` and `toSequenceNr` can be specified to limit the set of returned events.
   * The `fromSequenceNr` and `toSequenceNr` are inclusive.
   *
   * The `EventEnvelope` also provides an `offset`, which is the same kind of offset as is used in the
   * `eventsByTag` query. The `Offset` type is `org.apache.pekko.persistence.query.TimeBasedUUID`.
   *
   * The returned event stream is ordered by `sequenceNr`.
   *
   * Deleted events are also deleted from the event stream.
   *
   * The stream is not completed when it reaches the end of the currently stored events,
   * but it continues to push new events when new events are persisted.
   * Corresponding query that is completed when it reaches the end of the currently
   * stored events is provided by `currentEventsByPersistenceId`.
   */
  override def eventsByPersistenceId(
    persistenceId: String,
    fromSequenceNr: Long,
    toSequenceNr: Long
  ): Source[EventEnvelope, NotUsed] =
    eventsOfPersistenceId
      .live(persistenceId, fromSequenceNr, toSequenceNr)(serialization.persistentReprAndOffset)
      .mapConcat { case (event, written) => toEnvelopes(event, written, offset = written) }
      .named(s"eventsByPersistenceId-$persistenceId")

  /**
   * Same type of query as `eventsByPersistenceId` but the event stream
   * is completed immediately when it reaches the end of the "result set". Events that are
   * stored after the query is completed are not included in the event stream.
   */
  override def currentEventsByPersistenceId(
    persistenceId: String,
    fromSequenceNr: Long,
    toSequenceNr: Long
  ): Source[EventEnvelope, NotUsed] =
    eventsOfPersistenceId
      .current(persistenceId, fromSequenceNr, toSequenceNr)(serialization.persistentReprAndOffset)
      .mapConcat { case (event, written) => toEnvelopes(event, written, offset = written) }
      .named(s"currentEventsByPersistenceId-$persistenceId")

  /**
   * `allPersistenceIds` is used to retrieve a stream of `persistenceId`s.
   *
   * The stream emits `persistenceId` strings.
   *
   * The stream guarantees that a `persistenceId` is only emitted once and there are no duplicates.
   * Order is not defined. Multiple executions of the same stream (even bounded) may emit different
   * sequence of `persistenceId`s.
   *
   * The stream is not completed when it reaches the end of the currently known `persistenceId`s,
   * but it continues to push new `persistenceId`s when new events are persisted.
   * Corresponding query that is completed when it reaches the end of the currently
   * known `persistenceId`s is provided by `currentPersistenceIds`.
   */
  override def persistenceIds(): Source[String, NotUsed] = allPersistenceIds.live().named("persistenceIds")

  /**
   * Same type of query as `persistenceIds` but the event stream
   * is completed immediately when it reaches the end of the "result set". Events that are
   * stored after the query is completed are not included in the event stream.
   */
  override def currentPersistenceIds(): Source[String, NotUsed] =
    allPersistenceIds.current().named("currentPersistenceIds")

  /**
   * An event adapter can turn one stored event into any number of events.
   *
   * @param written when the event was written
   * @param offset from where a new query can go on after this event
   */
  private def toEnvelopes(
    event: PersistentRepr,
    written: TimeBasedUUID,
    offset: TimeBasedUUID
  ): immutable.Iterable[EventEnvelope] =
    eventAdapters.get(event.payload.getClass).fromJournal(event.payload, event.manifest).events.map { payload =>
      EventEnvelope(offset, event.persistenceId, event.sequenceNr, payload, timestampFrom(written), event.metadata)
    }
}
