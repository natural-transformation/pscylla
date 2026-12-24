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

package com.naturaltransformation.pekko.scylladb.journal

import java.util.UUID

import com.naturaltransformation.pekko.scylladb.util.TimeUuids
import com.naturaltransformation.pekko.scylladb.{PersistenceId, TagPidSequenceNr}

import org.apache.pekko.actor.ActorRef

/**
 * INTERNAL API: events of one persistence id that are waiting to be written.
 *
 * @param ack who to tell when the events have been written. It is None if a write needed to be broken up because
 *            the events were from different time buckets, or if a single write exceeds the batch size. In that
 *            case the later AwaitingWrite contains the ack.
 * @param awaitProgress whether to tell that only when the progress has been saved too
 */
private[scylladb] final case class AwaitingWrite(
  events: Seq[(Serialized, TagPidSequenceNr)],
  ack: Option[ActorRef],
  awaitProgress: Boolean = false
) {
  def persistenceId: PersistenceId = events.head._1.persistenceId
  def timeUuid: UUID               = events.head._1.timeUuid
  def timeBucket: TimeBucket       = events.head._1.timeBucket
}

/**
 * INTERNAL API
 *
 * Buffered events waiting to be written.
 * The next batch is maintained in `nextBatch` and will never contain more than the `batchSize`
 * or events from different time buckets.
 *
 * Events should be added and then call shouldWrite() to see if a batch is ready to be written.
 * Once a write is complete call `writeComplete` to discard the events in `nextBatch` and take
 * events from `pending` for the next batch. If it failed call `writeFailed`.
 *
 * @param size number of events in `nextBatch` and `pending`
 */
private[scylladb] final case class Buffer(
  batchSize: Int,
  size: Int,
  nextBatch: Vector[AwaitingWrite],
  pending: Vector[AwaitingWrite],
  writeRequired: Boolean
) {
  import Buffer._
  require(batchSize > 0)

  def isEmpty: Boolean = nextBatch.isEmpty

  def nonEmpty: Boolean = nextBatch.nonEmpty

  /**
   * Removes the events of a persistence id while a write is in progress.
   *
   * This only takes events out of `nextBatch`. It never moves pending events into it, because those are not part of
   * the write that is in progress.
   */
  def removeDuringWrite(persistenceId: PersistenceId): Buffer = {
    val remainingBatch   = nextBatch.filterNot(_.persistenceId == persistenceId)
    val remainingPending = pending.filterNot(_.persistenceId == persistenceId)
    copy(
      size = eventCount(remainingBatch) + eventCount(remainingPending),
      nextBatch = remainingBatch,
      pending = remainingPending
    )
  }

  /** Removes the events of a persistence id while no write is in progress. */
  def remove(persistenceId: PersistenceId): Buffer = removeDuringWrite(persistenceId).rebuilt

  /**
   * Any time a new time bucket is received or the max batch size is reached then
   * a write should happen
   */
  def shouldWrite(): Boolean = {
    if (!writeRequired)
      require(size <= batchSize)
    writeRequired
  }

  def add(write: AwaitingWrite): Buffer = {
    val firstTimeBucket = write.timeBucket
    // Keep the order of the events. An event can be in an earlier time bucket than the one before it, when it was
    // written by another node with a clock that is behind.
    val (first, rest) = write.events.span(_._1.timeBucket == firstTimeBucket)
    if (rest.nonEmpty) {
      // this write needs broken up as it spans multiple time buckets
      add(AwaitingWrite(first, None)).add(write.copy(rest))
    } else {
      // common case
      val newSize = size + write.events.size
      if (writeRequired) {
        // add them to pending, any time bucket changes will be detected later
        copy(size = newSize, pending = pending :+ write)
      } else if (canGoFirst(write)) {
        // rare case where events have been received out of order, just re-build the buffer
        require(pending.isEmpty)
        rebuild(write +: nextBatch, newSize)
      } else if (nextBatch.headOption.exists(_.timeBucket != firstTimeBucket)) {
        // time bucket has changed
        copy(size = newSize, pending = pending :+ write, writeRequired = true)
      } else if (newSize > batchSize) {
        require(pending.isEmpty, "Pending should be empty if write not required")
        // the new write needs broken up
        val (forNextWrite, forPending) = write.events.splitAt(batchSize - size)
        copy(
          size = newSize,
          nextBatch = nextBatch :+ AwaitingWrite(forNextWrite, None),
          pending = Vector(write.copy(forPending)),
          writeRequired = true
        )
      } else {
        copy(size = newSize, nextBatch = nextBatch :+ write, writeRequired = newSize == batchSize)
      }
    }
  }

  /**
   * Whether the write is older than the next batch. It must not overtake events of the same persistence id, because
   * those have to be written in order.
   */
  private def canGoFirst(write: AwaitingWrite): Boolean =
    nextBatch.headOption.exists(first => TimeUuids.ordering.lt(write.timeUuid, first.timeUuid)) &&
      !nextBatch.exists(_.persistenceId == write.persistenceId)

  /** Adds a write without looking at it, for when a write is in progress. */
  def addPending(write: AwaitingWrite): Buffer =
    copy(size = size + write.events.size, pending = pending :+ write, writeRequired = true)

  /** Discards the events that have been written, and takes pending events for the next batch. */
  def writeComplete(): Buffer =
    // this could be more efficient by adding until a write is required but this is simpler and
    // pending is expected to be small unless the database is falling behind
    // nextBatch has just been written and is bounded by batchSize, so what is left is the rest of size
    rebuild(pending, size - eventCount(nextBatch))

  /** Keeps the events that could not be written for the next batch. */
  def writeFailed(): Buffer = rebuilt

  /**
   * Fills `nextBatch` again after events have been removed from it. Without this it could stay empty while events are
   * pending. The events would then never be written, because nothing looks at `pending` when `nextBatch` is empty.
   */
  private def rebuilt: Buffer = rebuild(nextBatch ++ pending, size)

  /**
   * `totalSize` is the number of events in `writes`. It is passed in rather than counted here because
   * `writes` can be very large when the database is falling behind, and this runs on every completed
   * write.
   */
  private def rebuild(writes: Vector[AwaitingWrite], totalSize: Int): Buffer = {
    var buffer = empty(batchSize)
    var i      = 0
    while (!buffer.shouldWrite() && i < writes.size) {
      buffer = buffer.add(writes(i))
      i += 1
    }
    // pending may have one in it as the last one may have been a time bucket change rather than batch full
    buffer.copy(size = totalSize, pending = buffer.pending ++ writes.drop(i))
  }
}

private[scylladb] object Buffer {

  private def eventCount(writes: Vector[AwaitingWrite]): Int = writes.foldLeft(0)(_ + _.events.size)

  def empty(batchSize: Int): Buffer =
    Buffer(batchSize, 0, Vector.empty, Vector.empty, writeRequired = false)
}
