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

import com.naturaltransformation.pekko.scylladb.TestEntity
import com.naturaltransformation.pekko.scylladb.TestEntity.State

import org.apache.pekko.actor.ActorRef
import org.apache.pekko.persistence.{DeleteMessagesFailure, DeleteMessagesSuccess}
import org.apache.pekko.testkit.TestProbe

/** Base class of the suites about deleting events. */
abstract class Deletion(overrides: String) extends JournalSuite(overrides) {

  def deleteTo(entity: ActorRef, sequenceNr: Long): Unit = {
    entity ! TestEntity.DeleteTo(sequenceNr)
    expectMsg(DeleteMessagesSuccess(sequenceNr))
  }

  /** A running persistent actor that has persisted this many events, one by one. */
  def withEvents(pid: String, count: Int): ActorRef = {
    val entity = start(pid)
    persist(entity, events(1 to count): _*)
    entity
  }

  def sequenceNrs(pid: String): List[Long] = rowsOf(pid).map(_.getLong("sequence_nr"))

  /** What the metadata table says. Readers skip everything up to this number. */
  def deletedTo(pid: String): Option[Long] =
    cql(s"SELECT deleted_to FROM $keyspace.metadata WHERE persistence_id = ?", pid).headOption.map(
      _.getLong("deleted_to")
    )
}

class DeletionSpec extends Deletion("""
      pekko.persistence.scylladb.journal {
        target-partition-size = 3
      }
    """) {

  "Deleting events" must {

    "remove the rows up to a sequence number, wherever that is in a partition" in {
      val pid    = newPid()
      val entity = withEvents(pid, 16)
      deletedTo(pid) shouldBe None
      List(1, 2, 3, 7, 11, 12, 13, 15).foreach { to =>
        withClue(s"after deleting to $to: ") {
          deleteTo(entity, to.toLong)
          sequenceNrs(pid) shouldBe (to + 1 to 16)
          deletedTo(pid) shouldBe Some(to)
          recover(pid) shouldBe State(events(to + 1 to 16), replayed = 16 - to, lastSequenceNr = 16)
          currentEvents(pid) shouldBe events(to + 1 to 16)
        }
      }
      stop(entity)
    }

    "remove the rows of many partitions" in {
      val pid    = newPid()
      val entity = start(pid)
      persistAsync(entity, events(1 to 100))
      deleteTo(entity, 98)
      sequenceNrs(pid) shouldBe List(99, 100)
      stop(entity)
      recover(pid) shouldBe State(events(99 to 100), replayed = 2, lastSequenceNr = 100)
    }

    "remove everything, and go on with the next sequence number" in {
      val pid   = newPid()
      val first = withEvents(pid, 16)
      deleteTo(first, 16)
      stop(first)
      sequenceNrs(pid) shouldBe empty

      val second = start(pid)
      stateOf(second) shouldBe State(Nil, replayed = 0, lastSequenceNr = 16)
      persist(second, event(17))
      stop(second)
      recover(pid) shouldBe State(List(event(17)), replayed = 1, lastSequenceNr = 17)
    }

    "remove everything with Long.MaxValue" in {
      val pid   = newPid()
      val first = withEvents(pid, 16)
      deleteTo(first, Long.MaxValue)
      sequenceNrs(pid) shouldBe empty
      // Not Long.MaxValue, or else there would be no next sequence number.
      deletedTo(pid) shouldBe Some(16)
      stop(first)

      val second = start(pid)
      stateOf(second) shouldBe State(Nil, replayed = 0, lastSequenceNr = 16)
      deleteTo(second, Long.MaxValue) // nothing to delete
      persist(second, event(17), event(18))
      deleteTo(second, Long.MaxValue)
      stop(second)
      deletedTo(pid) shouldBe Some(18)
      recover(pid) shouldBe State(Nil, replayed = 0, lastSequenceNr = 18)
    }

    "accept Long.MaxValue for a persistence id without events" in {
      val pid    = newPid()
      val entity = start(pid)
      deleteTo(entity, Long.MaxValue)
      persist(entity, event(1))
      stop(entity)
      recover(pid) shouldBe allReplayed(1)
    }

    "do nothing for zero and negative numbers" in {
      val pid    = newPid()
      val entity = withEvents(pid, 5)
      List(0L, -1L, -990L).foreach(deleteTo(entity, _))
      sequenceNrs(pid) shouldBe (1 to 5)
      deletedTo(pid) shouldBe None
      stop(entity)
      recover(pid) shouldBe allReplayed(5)
    }

    "not bring back events when it is repeated, or done again with a lower number" in {
      val pid    = newPid()
      val entity = withEvents(pid, 10)
      List(7L, 7L, 2L, 5L, 7L).foreach(deleteTo(entity, _))
      stop(entity)
      deletedTo(pid) shouldBe Some(7)
      sequenceNrs(pid) shouldBe (8 to 10)
      recover(pid) shouldBe State(events(8 to 10), replayed = 3, lastSequenceNr = 10)
    }

    "remove a part of an atomic write, which is in the partition after its own" in {
      val pid    = newPid()
      val entity = start(pid)
      persistAll(entity, events(1 to 6))
      persistAll(entity, events(7 to 10))
      partitionsOf(pid) shouldBe Map(1L -> (1L to 6L), 3L -> (7L to 10L))

      deleteTo(entity, 5)
      sequenceNrs(pid) shouldBe (6 to 10)
      recover(pid) shouldBe State(events(6 to 10), replayed = 5, lastSequenceNr = 10)

      deleteTo(entity, 8)
      sequenceNrs(pid) shouldBe (9 to 10)
      stop(entity)
      recover(pid) shouldBe State(events(9 to 10), replayed = 2, lastSequenceNr = 10)
    }

    "not touch the events of others" in {
      val (one, other) = (newPid(), newPid())
      val entities     = List(withEvents(one, 5), withEvents(other, 5))
      deleteTo(entities.head, Long.MaxValue)
      entities.foreach(stop)
      sequenceNrs(one) shouldBe empty
      recover(other) shouldBe allReplayed(5)
    }

    "work many times at once" in {
      val pid    = newPid()
      val entity = start(pid)
      persistAsync(entity, events(1 to 100))
      (1 to 99).foreach(to => entity ! TestEntity.DeleteTo(to.toLong))
      receiveN(99) should contain theSameElementsAs (1 to 99).map(to => DeleteMessagesSuccess(to.toLong))

      stop(entity)
      sequenceNrs(pid) shouldBe List(100)
      recover(pid) shouldBe State(List(event(100)), replayed = 1, lastSequenceNr = 100)
    }
  }
}

class ConcurrentDeletesSpec extends Deletion(JournalSuite.withoutTags + """
      pekko.persistence.scylladb.journal {
        # A delete works on every partition. With many of them it takes long enough to send the next deletes.
        target-partition-size = 1
      }
    """) {

  "Deleting events of a persistence id many times at once" must {

    // Pekko Persistence Cassandra refuses deletes when too many are waiting. The circuit breaker of the journal counts
    // those as failures. After ten of them all persistent actors have to wait.
    "work, and not disturb other persistent actors" in {
      val pids     = List.fill(5)(newPid())
      val entities = pids.map(withEvents(_, 300))
      val answers  = TestProbe()
      for { entity <- entities; to <- 1 to 100 } entity.tell(TestEntity.DeleteTo(to.toLong), answers.ref)
      persist(start(newPid()), events(1 to 20): _*)
      answers.receiveN(500) should contain theSameElementsAs
        List.fill(5)((1 to 100).map(to => DeleteMessagesSuccess(to.toLong))).flatten

      entities.foreach(stop)
      pids.foreach { pid =>
        deletedTo(pid) shouldBe Some(100)
        sequenceNrs(pid) shouldBe (101 to 300)
      }
    }
  }
}

class DeletesNotSupportedSpec
    extends Deletion(JournalSuite.withoutTags + "pekko.persistence.scylladb.journal.support-deletes = off") {

  "Deleting events with support-deletes = off" must {

    "fail and keep the events" in {
      val pid    = newPid()
      val entity = withEvents(pid, 5)
      List(3L, Long.MaxValue).foreach { to =>
        entity ! TestEntity.DeleteTo(to)
        val failure = expectMsgType[DeleteMessagesFailure]
        failure.toSequenceNr shouldBe to
        failure.cause shouldBe an[IllegalArgumentException]
        failure.cause.getMessage should include("support-deletes=off")
      }
      deletedTo(pid) shouldBe None

      persist(entity, event(6))
      stop(entity)
      recover(pid) shouldBe allReplayed(6)
    }
  }
}
