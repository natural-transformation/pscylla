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

package com.naturaltransformation.pekko.scylladb.query

import java.util.UUID

import scala.concurrent.duration._

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb._
import com.naturaltransformation.pekko.scylladb.journal.TimeBucket
import com.naturaltransformation.pekko.scylladb.query.SearchPlanner.Plan
import com.naturaltransformation.pekko.scylladb.util.TimeUuids

/**
 * INTERNAL API: decides where, and for how long, a query of a tag looks for events that it has not seen.
 *
 * In all methods `query` is the offset where the query is.
 */
private[query] final class SearchPlanner(start: EventsByTagStage.Start, settings: EventsByTagSettings) {

  /**
   * To search for the events before `event`, which is delivered after them.
   *
   * @param last the last event that the query has seen of the persistence id
   */
  def before(event: TagViewRow, last: Option[TagPosition], query: UUID): Plan =
    // events that may be before the offset of the query are not missing
    new Plan(missing = last.fold(0L)(event.tagPidSequenceNr - _.tagPidSequenceNr - 1))(
      MissingEventsSearch.before(
        event,
        last.map(_.tagPidSequenceNr),
        from = last.fold(startOfSearch(query))(startAfter),
        to = endOfSearch(event.offset),
        settings.bucketSize,
        requiredDeadline = Deadline.now + settings.eventsByTagGapTimeout,
        optionalDeadline = Deadline.now + settings.newPersistenceIdScanTimeout
      )
    )

  /**
   * To search for events that were written after the query had passed their offsets.
   *
   * @param delayed the last event of each persistence id that has such events
   * @param known what the query has seen until now
   * @param waiting events that are still to be delivered from an earlier search
   * @param scannedFrom from where the back track has looked for them
   */
  def delayed(
    delayed: Map[PersistenceId, TagPosition],
    known: KnownPositions,
    waiting: List[TagViewRow],
    scannedFrom: UUID,
    query: UUID
  ): Plan = {
    // Whether the first event of an unknown persistence id must have number 1. Events of a forgotten persistence id have
    // been delivered long ago. They may be too old to be found.
    val allMustExist = !start.usingOffset && !known.anyForgotten
    val missing      = delayed.toList.map { case (pid, position) =>
      known.get(pid) match {
        case Some(last)           => position.tagPidSequenceNr - last.tagPidSequenceNr
        case None if allMustExist => position.tagPidSequenceNr
        // the events before this one may be before the offset of the query, or too old
        case None => 1L
      }
    }
    new Plan(missing.sum)(
      MissingEventsSearch.delayed(
        last = delayed,
        known = delayed.keys.flatMap(pid => known.get(pid).map(pid -> _)).toMap,
        allMustExist,
        waiting,
        // for new persistence ids look all the way back to the start of the previous bucket
        from = delayed.keys
          .map(known.get(_).fold(startOfSearch(query))(startAfter))
          .foldLeft(scannedFrom)(TimeUuids.min),
        to = endOfSearch(delayed.values.map(_.offset).reduce(TimeUuids.max)),
        query,
        settings.bucketSize,
        requiredDeadline = Deadline.now + settings.eventsByTagGapTimeout,
        optionalDeadline = Deadline.now + settings.newPersistenceIdScanTimeout
      )
    )
  }

  /** Missing events are not looked for before the start of the previous bucket, or before the start of the query. */
  private def startOfSearch(query: UUID): UUID =
    TimeUuids.max(Uuids.startOf(TimeBucket(query, settings.bucketSize).previous(1).key), start.offset)

  /** The clock of another node may be behind. Then the missing event can have a lower offset than the last one. */
  private def startAfter(last: TagPosition): UUID =
    Uuids.startOf(Uuids.unixTimestamp(last.offset) - settings.eventualConsistency.toMillis)

  /**
   * The clock of the node that has written the missing events may be ahead. Then they can have a higher offset than the
   * event after them. They are only looked for in the same bucket.
   */
  private def endOfSearch(offset: UUID): UUID = {
    val endOfBucket = TimeBucket(offset, settings.bucketSize).next().key - 1
    Uuids.endOf(math.min(Uuids.unixTimestamp(offset) + settings.eventualConsistency.toMillis, endOfBucket))
  }
}

private[query] object SearchPlanner {

  /**
   * A search that has not been started.
   *
   * @param missing how many events must be found. Check this first, because a search keeps all their numbers in memory.
   */
  final class Plan(val missing: Long)(createSearch: => MissingEventsSearch) {
    def search(): MissingEventsSearch = createSearch
  }
}
