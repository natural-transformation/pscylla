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

package com.naturaltransformation.pekko.scylladb.journal

import com.naturaltransformation.pekko.scylladb.TestEntity
import com.naturaltransformation.pekko.scylladb.TestEntity.State

import org.apache.pekko.persistence.DeleteMessagesSuccess

/**
 * The journal has to find the last sequence number that was used, or else a persistent actor uses numbers again.
 *
 * Events are not always in the partitions where it looks first. An atomic write is stored in the partition of its last
 * sequence number. So one that crosses a boundary can leave the partition empty where it started. And events can have
 * been deleted.
 */
abstract class HighestSequenceNr(partitionSize: Int)
    extends JournalSuite(
      JournalSuite.withoutTags + s"pekko.persistence.scylladb.journal.target-partition-size = $partitionSize"
    ) {

  /** So many events cross a boundary in any case. When they start a partition, it is left empty. */
  private val crossing = partitionSize + 1

  /** Checks what is recovered, and that the next event gets the next sequence number. */
  private def recoversAndGoesOn(pid: String, expected: State): Unit = {
    val entity = start(pid)
    stateOf(entity) shouldBe expected
    val next = expected.lastSequenceNr + 1
    persist(entity, event(next))
    stateOf(entity).lastSequenceNr shouldBe next
    stop(entity)
    recover(pid).lastSequenceNr shouldBe next
    rowsOf(pid).map(_.getLong("sequence_nr")).distinct should have size rowsOf(pid).size.toLong
  }

  private def deleteTo(pid: String, sequenceNr: Int): Unit = {
    val entity = start(pid)
    entity ! TestEntity.DeleteTo(sequenceNr.toLong)
    expectMsg(DeleteMessagesSuccess(sequenceNr.toLong))
    stop(entity)
  }

  s"The highest sequence number, with $partitionSize events per partition," must {

    // With a snapshot the search starts in the partition of the snapshot. After that comes the empty one. Stopping at
    // either of them would give back a sequence number that is in use.
    "be found behind an empty partition after a snapshot" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, events(1 to partitionSize): _*)
      takeSnapshot(entity)
      val last = partitionSize + crossing
      persistAll(entity, events(partitionSize + 1 to last))
      stop(entity)

      partitionsOf(pid).keySet shouldBe Set(0L, 2L)
      recoversAndGoesOn(pid, State(events(1 to last), replayed = crossing, lastSequenceNr = last.toLong))
    }

    "be found behind an empty partition after a partition with events" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, events(1 to partitionSize): _*)
      val last = partitionSize + crossing
      persistAll(entity, events(partitionSize + 1 to last))
      stop(entity)

      partitionsOf(pid).keySet shouldBe Set(0L, 2L)
      recoversAndGoesOn(pid, allReplayed(last))
    }

    // For a new persistence id the search stops earlier. That is safe, because the first write can't go further than
    // to partition 1. With one event per partition a search from the partition of number 0 would start too early.
    "be found when the first write of a persistence id leaves partition 0 empty" in {
      val pid    = newPid()
      val entity = start(pid)
      persistAll(entity, events(1 to crossing))
      stop(entity)

      partitionsOf(pid).keySet shouldBe Set(1L)
      recoversAndGoesOn(pid, allReplayed(crossing))
    }

    "be the last one that was deleted when all events have been deleted" in {
      val pid    = newPid()
      val entity = start(pid)
      val last   = 2 * partitionSize
      persist(entity, events(1 to last): _*)
      stop(entity)
      deleteTo(pid, last)

      rowsOf(pid) shouldBe empty
      recoversAndGoesOn(pid, State(Nil, replayed = 0, lastSequenceNr = last.toLong))
    }

    // Now there are two partitions without events before the first hit: one with deleted events, and an empty one.
    "be found behind deleted events and an empty partition" in {
      val pid     = newPid()
      val entity  = start(pid)
      val deleted = 2 * partitionSize
      persist(entity, events(1 to deleted): _*)
      stop(entity)
      deleteTo(pid, deleted)

      val next = start(pid)
      val last = deleted + crossing
      persistAll(next, events(deleted + 1 to last))
      stop(next)

      partitionsOf(pid).keySet shouldBe Set(3L)
      recoversAndGoesOn(pid, State(events(deleted + 1 to last), replayed = crossing, lastSequenceNr = last.toLong))
    }

    "be found when a snapshot is newer than all events that are left" in {
      val pid    = newPid()
      val entity = start(pid)
      val last   = 3 * partitionSize
      persist(entity, events(1 to last): _*)
      takeSnapshot(entity)
      stop(entity)
      deleteTo(pid, last)

      recoversAndGoesOn(pid, State(events(1 to last), replayed = 0, lastSequenceNr = last.toLong))
    }
  }
}

class HighestSequenceNrSpec extends HighestSequenceNr(partitionSize = 3)

class HighestSequenceNrSinglePartitionsSpec extends HighestSequenceNr(partitionSize = 1)
