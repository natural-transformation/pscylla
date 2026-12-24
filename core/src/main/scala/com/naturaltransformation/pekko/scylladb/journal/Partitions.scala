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

import scala.concurrent.{ExecutionContext, Future}

/**
 * INTERNAL API: how the events of a persistence id are spread over partitions of the messages table.
 *
 * All rows of one write go to the partition of the write's last sequence number. A write spans at most two
 * partitions. So an event is in the partition of its sequence number, or in the next one. And partition numbers
 * never decrease when sequence numbers increase.
 */
private[scylladb] object Partitions {

  def partitionNr(sequenceNr: Long, partitionSize: Long): Long = (sequenceNr - 1L) / partitionSize

  /**
   * Finds the highest sequence number, starting from a sequence number that is known to have been used.
   *
   * A partition without rows above the floor says nothing about later partitions. Before the first hit there can be
   * two of those: the partition of the floor itself, and one that a write skipped. So it takes three misses to stop.
   * After a hit every row in the next partition is above the floor, and only a skipped partition can be in between.
   * Then two misses are enough.
   *
   * When nothing has been used (0) the first write is in partition 0 or 1. So two misses are enough there too, and a
   * new persistence id needs only two queries.
   *
   * @param highestIn finds the highest sequence number in a partition that is above a floor, if there is one
   */
  def highestSequenceNr(from: Long, partitionSize: Long)(
    highestIn: (Long, Long) => Future[Option[Long]]
  )(implicit ec: ExecutionContext): Future[Long] = {
    val missesAfterHit = 2

    def scan(partition: Long, floor: Long, remainingMisses: Int): Future[Long] =
      highestIn(partition, floor).flatMap {
        case Some(higher)                 => scan(partition + 1, higher, missesAfterHit)
        case None if remainingMisses <= 1 => Future.successful(floor)
        case None                         => scan(partition + 1, floor, remainingMisses - 1)
      }

    if (from == 0) scan(partition = 0, floor = 0, remainingMisses = 2)
    else scan(partitionNr(from, partitionSize), from, remainingMisses = 3)
  }

  /** Groups writes, in order, so that a group has at most `maxSize` events. A single write is never split. */
  def group(writes: Seq[SerializedAtomicWrite], maxSize: Int): List[List[SerializedAtomicWrite]] =
    writes
      .foldLeft(List.empty[List[SerializedAtomicWrite]]) {
        case (current :: done, write) if eventCount(write :: current) <= maxSize => (write :: current) :: done
        case (groups, write)                                                     => List(write) :: groups
      }
      .map(_.reverse)
      .reverse

  private def eventCount(writes: List[SerializedAtomicWrite]): Int = writes.map(_.events.size).sum
}
