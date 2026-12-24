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

import scala.concurrent.duration.Deadline

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.journal.TimeBucket
import com.naturaltransformation.pekko.scylladb.query.MissingEventsSearch._
import com.naturaltransformation.pekko.scylladb.util.TimeUuids
import com.naturaltransformation.pekko.scylladb.{BucketSize, PersistenceId, TagPidSequenceNr}

/**
 * INTERNAL API: a search for events of a tag that the query has not seen.
 *
 * It looks in the time bucket of `to` first, because it is more likely that an event has been delayed a bit than by a
 * full bucket. After that it looks in the bucket before.
 *
 * @param found events to deliver when the search is over: those that have been found, and those that had to wait
 * @param from where to search (exclusive)
 * @param to where to search (exclusive)
 * @param bucket the time bucket to query next
 * @param required numbers of events that must exist, because later ones of the same persistence id have been seen
 * @param optional events with numbers below these may exist. Or they are before the offset where the query has started,
 *                 or they have expired.
 * @param positions where the persistence ids are when the search is over
 * @param continueFrom offset where the query goes on when the search is over
 * @param requiredDeadline until when to look for the required events. The query fails if they are not found.
 * @param optionalDeadline until when to look for the optional events
 * @param mayHaveExpired persistence ids that the query has not seen before. When their events are not found in time, then
 *                       it goes on without them, because there may be a time to live.
 */
private[scylladb] final case class MissingEventsSearch(
  found: List[TagViewRow],
  from: UUID,
  to: UUID,
  bucket: TimeBucket,
  required: Numbers,
  optional: Map[PersistenceId, TagPidSequenceNr],
  positions: Map[PersistenceId, TagPosition],
  continueFrom: UUID,
  requiredDeadline: Deadline,
  optionalDeadline: Deadline,
  mayHaveExpired: Set[PersistenceId] = Set.empty
) {

  /** Takes the event if it is one of those that are searched. */
  def lookAt(event: TagViewRow): MissingEventsSearch = {
    val (pid, number) = (event.persistenceId, event.tagPidSequenceNr)
    if (contains(required, pid, number)) copy(found = event :: found, required = without(required, pid, number))
    else
      optional.get(pid) match {
        case Some(first) if number < first =>
          // The events between this one and the first one that was known must exist after all.
          copy(
            found = event :: found,
            required = withNumbers(required, pid, number + 1 until first),
            optional = if (number > 1) optional.updated(pid, number) else optional - pid
          )
        case _ => this
      }
  }

  /** How many events must exist if this one does, see `lookAt`. */
  def missingAfter(event: TagViewRow): Long =
    optional.get(event.persistenceId).fold(0L)(first => math.max(0L, first - event.tagPidSequenceNr - 1))

  def isComplete: Boolean = required.isEmpty && optional.isEmpty

  /** The search to go on with after the last page of the bucket, unless both buckets have been searched. */
  def previousBucket: Option[MissingEventsSearch] =
    Option.when(bucket == firstBucket && !bucket.within(from))(copy(bucket = bucket.previous(1)))

  /** Call this when both buckets have been searched. The search goes on from the start, unless it has an outcome. */
  def afterBothBuckets: MissingEventsSearch = copy(bucket = firstBucket)

  /** What to do now. `None` means that the search is not over. */
  def outcome: Option[Outcome] =
    if (isComplete || required.isEmpty && optionalDeadline.isOverdue()) Some(Finished)
    else if (required.nonEmpty && requiredDeadline.isOverdue())
      Some(if (required.keySet.subsetOf(mayHaveExpired)) Finished else Failed)
    else None

  /** The deadline that decides about the outcome. */
  def deadline: Deadline = if (required.isEmpty) optionalDeadline else requiredDeadline

  /**
   * The events to deliver, in the order of their offsets. But those of one persistence id are always in the order of
   * their numbers, also when the clocks of the nodes that have written them are different.
   */
  def result: List[TagViewRow] = {
    val byOffset = found.sortBy(_.offset)(TimeUuids.ordering)
    val byNumber = byOffset.groupBy(_.persistenceId).view.mapValues(_.sortBy(_.tagPidSequenceNr).iterator).toMap
    // An application may save the offset of any event, and go on from there. So never give it one that skips others.
    byOffset
      .map(event => byNumber(event.persistenceId).next())
      .foldRight((List.empty[TagViewRow], Option.empty[UUID])) { case (event, (later, lowest)) =>
        val resumeFrom = lowest.filter(TimeUuids.ordering.lt(_, event.offset)).map { offset =>
          Uuids.startOf(Uuids.unixTimestamp(offset) - 1)
        }
        (event.copy(resumeFrom = resumeFrom) :: later, Some(lowest.fold(event.offset)(TimeUuids.min(_, event.offset))))
      }
      ._1
  }

  private def firstBucket: TimeBucket = TimeBucket(to, bucket.bucketSize)

  // don't include the events
  override def toString: String =
    s"MissingEventsSearch($bucket from=$from to=$to required=$required optional=$optional)"
}

private[scylladb] object MissingEventsSearch {

  /** Numbers of events (tag pid sequence nrs) for each persistence id. */
  type Numbers = Map[PersistenceId, Set[TagPidSequenceNr]]

  sealed trait Outcome
  case object Finished extends Outcome
  case object Failed   extends Outcome

  private def contains(numbers: Numbers, pid: PersistenceId, number: TagPidSequenceNr): Boolean =
    numbers.get(pid).exists(_.contains(number))

  private def without(numbers: Numbers, pid: PersistenceId, number: TagPidSequenceNr): Numbers =
    numbers.updatedWith(pid)(_.map(_ - number).filter(_.nonEmpty))

  private def withNumbers(numbers: Numbers, pid: PersistenceId, more: Iterable[TagPidSequenceNr]): Numbers =
    numbers.updatedWith(pid)(present => Some(present.getOrElse(Set.empty) ++ more).filter(_.nonEmpty))

  /**
   * Searches for the events before `event`, which is delivered after them.
   *
   * @param lastKnown number of the last event that the query has seen of the persistence id. If there is none, then it
   *                  is not certain that earlier events exist.
   */
  def before(
    event: TagViewRow,
    lastKnown: Option[TagPidSequenceNr],
    from: UUID,
    to: UUID,
    bucketSize: BucketSize,
    requiredDeadline: Deadline,
    optionalDeadline: Deadline
  ): MissingEventsSearch = {
    val (pid, number) = (event.persistenceId, event.tagPidSequenceNr)
    MissingEventsSearch(
      found = List(event),
      from,
      to,
      TimeBucket(to, bucketSize),
      required = lastKnown.map(last => pid -> (last + 1 until number).toSet).toMap,
      optional = if (lastKnown.isEmpty) Map(pid -> number) else Map.empty,
      positions = Map(pid -> TagPosition(number, event.offset)),
      continueFrom = event.offset,
      requiredDeadline,
      optionalDeadline
    )
  }

  /**
   * Searches for events that were written with a delay. The query has already passed their offsets.
   *
   * @param last the last event of each persistence id, which the query has not seen
   * @param known the last event that the query has seen of those persistence ids, if any
   * @param allMustExist whether the first event of an unknown persistence id must have number 1
   * @param waiting events that are still to be delivered from an earlier search
   * @param query offset where the query is. It goes on from there, so that it doesn't skip events.
   */
  def delayed(
    last: Map[PersistenceId, TagPosition],
    known: Map[PersistenceId, TagPosition],
    allMustExist: Boolean,
    waiting: List[TagViewRow],
    from: UUID,
    to: UUID,
    query: UUID,
    bucketSize: BucketSize,
    requiredDeadline: Deadline,
    optionalDeadline: Deadline
  ): MissingEventsSearch = {
    val (certain, uncertain) = last.partition { case (pid, _) => allMustExist || known.contains(pid) }
    MissingEventsSearch(
      waiting,
      from,
      to,
      TimeBucket(to, bucketSize),
      required = certain.map { case (pid, position) =>
        pid -> (known.get(pid).fold(1L)(_.tagPidSequenceNr + 1) to position.tagPidSequenceNr).toSet
      } ++ uncertain.map { case (pid, position) => pid -> Set(position.tagPidSequenceNr) },
      optional = uncertain.collect {
        case (pid, position) if position.tagPidSequenceNr > 1 => pid -> position.tagPidSequenceNr
      },
      positions = last,
      continueFrom = query,
      requiredDeadline,
      optionalDeadline,
      mayHaveExpired = last.keySet -- known.keySet
    )
  }
}
