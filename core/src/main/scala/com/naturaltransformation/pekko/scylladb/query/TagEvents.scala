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

import java.util.UUID

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.journal.TimeBucket
import com.naturaltransformation.pekko.scylladb.{PersistenceId, PluginSettings, Tag}

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.pattern.after
import org.apache.pekko.persistence.query.{NoOffset, Offset, TimeBasedUUID}
import org.apache.pekko.stream.ActorAttributes
import org.apache.pekko.stream.scaladsl.Source

/** INTERNAL API: reads the events of a tag. */
private[scylladb] final class TagEvents(system: ActorSystem, tagViews: TagViews, settings: PluginSettings)(implicit
  ec: ExecutionContext
) {

  import settings.{eventsByTagSettings, querySettings}

  /** Before the first event. */
  val firstOffset: UUID = Uuids.startOf(eventsByTagSettings.firstTimeBucket.key)

  /** The events that are stored now, and new events when they are written. */
  def live(tag: Tag, offset: Offset): Source[TagViewRow, NotUsed] =
    query(tag, offset, endOffset = () => None, Some(querySettings.refreshInterval))

  /** The events that are stored now. */
  def current(tag: Tag, offset: Offset): Source[TagViewRow, NotUsed] =
    // pick up all the events written this millisecond
    query(tag, offset, endOffset = () => Some(Uuids.endOf(System.currentTimeMillis())), refreshInterval = None)

  private def query(
    tag: Tag,
    offset: Offset,
    endOffset: () => Option[UUID],
    refreshInterval: Option[FiniteDuration]
  ): Source[TagViewRow, NotUsed] =
    if (!eventsByTagSettings.eventsByTagEnabled)
      Source.failed(
        new IllegalStateException("Events by tag queries are disabled with configuration events-by-tag.enabled=off")
      )
    else
      Source
        // Everything that depends on the current time must be evaluated when the stream starts.
        .lazyFutureSource { () =>
          val end = endOffset()
          startOf(tag, offset).map { start =>
            Source.fromGraph(
              new EventsByTagStage(tag, start, end, refreshInterval, tagViews, eventsByTagSettings, querySettings)
            )
          }
        }
        .withAttributes(ActorAttributes.dispatcher(querySettings.pluginDispatcher))
        .mapMaterializedValue(_ => NotUsed)

  private def startOf(tag: Tag, offset: Offset): Future[EventsByTagStage.Start] = offset match {
    case NoOffset            => Future.successful(EventsByTagStage.Start(firstOffset, usingOffset = false, Map.empty))
    case TimeBasedUUID(uuid) =>
      firstPositionsAfter(tag, uuid).map(EventsByTagStage.Start(uuid, usingOffset = true, _))
    case unsupported =>
      Future.failed(
        new IllegalArgumentException("ScyllaDB does not support " + unsupported.getClass.getName + " offsets")
      )
  }

  /**
   * For an offset in the current time bucket, finds the position before the first event of each persistence id. Then
   * the query notices when that event comes later than others.
   */
  private def firstPositionsAfter(tag: Tag, offset: UUID): Future[Map[PersistenceId, TagPosition]] = {
    val now    = System.currentTimeMillis()
    val period = eventsByTagSettings.offsetScanning
    if (period > Duration.Zero && TimeBucket(now, eventsByTagSettings.bucketSize).within(offset))
      // The clock of another node may be ahead, see endOfSearch in SearchPlanner.
      after(period, system.scheduler)(
        tagViews.firstPositions(
          tag,
          offset,
          Uuids.endOf(now + period.max(eventsByTagSettings.eventualConsistency).toMillis)
        )
      ).map {
        _.map { case (pid, first) =>
          // There is no event with this offset. It is only used to know where to search when events are missing.
          pid -> TagPosition(first.tagPidSequenceNr - 1, Uuids.startOf(Uuids.unixTimestamp(first.offset) - 1))
        }
      }
    else Future.successful(Map.empty)
  }
}
