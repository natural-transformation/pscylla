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

import scala.concurrent.duration.{Deadline, FiniteDuration}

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
 * @param optional numbers of events that may exist. Or they are before the offset where the query has started, or
 *                 they have expired.
 * @param positions where the persistence ids are when the search is over
 * @param continueFrom offset where the query goes on when the search is over
 * @param requiredDeadline until when to look for the required events. The query fails if they are not found.
 * @param optionalDeadline until when to look for the optional events
 */
private[scylladb] final case class MissingEventsSearch(
  found: List[TagViewRow],
  from: UUID,
  to: UUID,
  bucket: TimeBucket,
  required: Numbers,
  optional: Numbers,
  positions: Map[PersistenceId, TagPosition],
  continueFrom: UUID,
  requiredDeadline: Deadline,
  optionalDeadline: Deadline
) {

  /** Takes the event if it is one of those that are searched. */
  def lookAt(event: TagViewRow): MissingEventsSearch = {
    val (pid, number) = (event.persistenceId, event.tagPidSequenceNr)
    if (contains(required, pid, number)) copy(found = event :: found, required = without(required, pid, number))
    else if (contains(optional, pid, number)) copy(found = event :: found, optional = without(optional, pid, number))
    else this
  }

  def isComplete: Boolean = required.isEmpty && optional.isEmpty

  /** The search to go on with after the last page of the bucket, unless both buckets have been searched. */
  def previousBucket: Option[MissingEventsSearch] =
    Option.when(bucket == firstBucket && !bucket.within(from))(copy(bucket = bucket.previous(1)))

  /** Call this when both buckets have been searched. The search goes on from the start, unless it has an outcome. */
  def afterBothBuckets: MissingEventsSearch = {
    // An optional event must exist after all, when one with a lower number has been found.
    val lowestFound       = found.groupMapReduce(_.persistenceId)(_.tagPidSequenceNr)(math.min)
    val (exist, mayExist) = optional.toList.flatMap { case (pid, numbers) => numbers.map(pid -> _) }.partition {
      case (pid, number) => lowestFound.get(pid).exists(number > _)
    }
    copy(
      bucket = firstBucket,
      required =
        exist.foldLeft(required) { case (all, (pid, n)) => all.updated(pid, all.getOrElse(pid, Set.empty) + n) },
      optional = mayExist.groupMap(_._1)(_._2).map { case (pid, numbers) => pid -> numbers.toSet }
    )
  }

  /** What to do now. `None` means that the search is not over. */
  def outcome: Option[Outcome] =
    if (isComplete || required.isEmpty && optionalDeadline.isOverdue()) Some(Finished)
    else if (required.nonEmpty && requiredDeadline.isOverdue()) Some(Failed)
    else None

  /** The deadline that decides about the outcome. */
  def deadline: Deadline = if (required.isEmpty) optionalDeadline else requiredDeadline

  /**
   * The events to deliver, in the order of their offsets. But those of one persistence id are always in the order of
   * their numbers. That is a different order when the clocks of two nodes were not the same.
   */
  def result: List[TagViewRow] = {
    val byNumber = found.groupBy(_.persistenceId).map { case (pid, events) =>
      pid -> events.sortBy(_.tagPidSequenceNr).iterator
    }
    found
      .sortBy(event => (event.offset, event.tagPidSequenceNr))(deliveryOrder)
      .map(event => byNumber(event.persistenceId).next())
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

  private val deliveryOrder: Ordering[(UUID, TagPidSequenceNr)] =
    Ordering.Tuple2(TimeUuids.ordering, Ordering.Long)

  private def contains(numbers: Numbers, pid: PersistenceId, number: TagPidSequenceNr): Boolean =
    numbers.get(pid).exists(_.contains(number))

  private def without(numbers: Numbers, pid: PersistenceId, number: TagPidSequenceNr): Numbers =
    numbers.updatedWith(pid)(_.map(_ - number).filter(_.nonEmpty))

  /** Searches for the events before `event`, starting with number `first`. `event` is delivered after them. */
  def before(
    event: TagViewRow,
    first: TagPidSequenceNr,
    mustExist: Boolean,
    from: UUID,
    bucketSize: BucketSize,
    deadline: Deadline
  ): MissingEventsSearch = {
    val numbers = Map(event.persistenceId -> (first until event.tagPidSequenceNr).toSet)
    MissingEventsSearch(
      found = List(event),
      from,
      to = event.offset,
      TimeBucket(event.offset, bucketSize),
      required = if (mustExist) numbers else Map.empty,
      optional = if (mustExist) Map.empty else numbers,
      Map(event.persistenceId -> TagPosition(event.tagPidSequenceNr, event.offset)),
      continueFrom = event.offset,
      deadline,
      deadline
    )
  }

  /**
   * Searches for the events between the last one that the query has seen and `event`.
   *
   * @param tolerance how different the clocks of nodes can be. When the persistence id has moved to a node whose clock
   *                  is behind, missing events can have lower offsets than `last`, or higher offsets than `event`.
   */
  def between(
    last: TagPosition,
    event: TagViewRow,
    tolerance: FiniteDuration,
    bucketSize: BucketSize,
    deadline: Deadline
  ): MissingEventsSearch = {
    val from        = Uuids.startOf(Uuids.unixTimestamp(last.offset) - tolerance.toMillis)
    val endOfBucket = TimeBucket(event.offset, bucketSize).next().key - 1
    val to          = Uuids.endOf(math.min(Uuids.unixTimestamp(event.offset) + tolerance.toMillis, endOfBucket))
    before(event, last.tagPidSequenceNr + 1, mustExist = true, from, bucketSize, deadline).copy(to = to)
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
    query: UUID,
    bucketSize: BucketSize,
    requiredDeadline: Deadline,
    optionalDeadline: Deadline
  ): MissingEventsSearch = {
    val lastOffset           = last.values.map(_.offset).reduce(TimeUuids.max)
    val (certain, uncertain) = last.partition { case (pid, _) => allMustExist || known.contains(pid) }
    MissingEventsSearch(
      waiting,
      from,
      // the upper bound is exclusive, but the last event must be found too
      to = Uuids.endOf(Uuids.unixTimestamp(lastOffset)),
      TimeBucket(lastOffset, bucketSize),
      required = certain.map { case (pid, position) =>
        pid -> (known.get(pid).fold(1L)(_.tagPidSequenceNr + 1) to position.tagPidSequenceNr).toSet
      } ++ uncertain.map { case (pid, position) => pid -> Set(position.tagPidSequenceNr) },
      optional = uncertain.collect {
        case (pid, position) if position.tagPidSequenceNr > 1 => pid -> (1L until position.tagPidSequenceNr).toSet
      },
      positions = last,
      continueFrom = query,
      requiredDeadline,
      optionalDeadline
    )
  }
}
