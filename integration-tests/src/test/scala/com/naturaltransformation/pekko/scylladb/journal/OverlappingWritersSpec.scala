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

import com.naturaltransformation.pekko.scylladb.TestEntity.State

/**
 * Two persistent actors with the same id were running at the same time, for example after a network partition. Then
 * there are several events with the same sequence number. The replay filter of Pekko drops those of the older actor.
 * For that it has to get all of them, in the right order.
 */
class OverlappingWritersSpec extends JournalSuite(JournalSuite.withoutTags + """
      pekko.persistence.scylladb.journal {
        target-partition-size = 5
        replay-batch-size = 4
      }
      # Events with the same sequence number are on different pages.
      datastax-java-driver.basic.request.page-size = 1
    """) {

  "A recovery after two actors with the same persistence id" must {

    "have the events of the newer actor" in {
      val pid   = newPid()
      val older = start(pid)
      val newer = start(pid)
      persist(older, "older-1")
      persist(newer, "newer-1")
      persist(older, "older-2")
      List(older, newer).foreach(stop)

      val next = start(pid)
      stateOf(next) shouldBe State(List("newer-1"), replayed = 1, lastSequenceNr = 2)
      persist(next, "next-3")
      stop(next)
      recover(pid) shouldBe State(List("newer-1", "next-3"), replayed = 2, lastSequenceNr = 3)
    }

    "not lose the last event when the older actor has used its sequence number first" in {
      val pid   = newPid()
      val older = start(pid)
      persist(older, "older-1")
      val newer = start(pid)
      persist(newer, "newer-2")
      persist(older, "older-2", "older-3")
      persist(newer, "newer-3")
      List(older, newer).foreach(stop)

      // The last two events in the table are older-3 and newer-3, in this order.
      recover(pid) shouldBe State(List("older-1", "newer-2", "newer-3"), replayed = 3, lastSequenceNr = 3)
    }

    "not lose events at the end of a batch, because there are more events than sequence numbers" in {
      val pid   = newPid()
      val older = start(pid)
      persist(older, "older-1", "older-2", "older-3")
      val newer = start(pid)
      persist(newer, "newer-4", "newer-5")
      persist(older, "older-4", "older-5")
      persist(newer, "newer-6", "newer-7", "newer-8", "newer-9")
      List(older, newer).foreach(stop)

      // Pekko asks for the events 1 to 4, and for not more than 4 events. Then for 5 to 8, but these are 5 events.
      val expected = (1 to 3).map(nr => s"older-$nr") ++ (4 to 9).map(nr => s"newer-$nr")
      recover(pid) shouldBe State(expected.toList, replayed = 9, lastSequenceNr = 9)
    }
  }
}
