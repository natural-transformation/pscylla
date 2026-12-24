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

import scala.jdk.CollectionConverters._

import com.naturaltransformation.pekko.scylladb.TestEntity.State

import org.apache.pekko.persistence.journal.{EventAdapter, EventSeq, Tagged}
import org.apache.pekko.persistence.query.NoOffset
import org.apache.pekko.stream.scaladsl.Sink

/**
 * Changes strings on their way to the journal and back. What it does is written in the event.
 *
 * To the journal: `tag <tag> <event>` adds a tag. Back from the journal: `twice <x>` becomes two events, `never <x>`
 * none, and `manifest <x>` shows the manifest that was stored.
 */
class StringAdapter extends EventAdapter {

  override def manifest(event: Any): String = "from-adapter"

  override def toJournal(event: Any): Any = event.toString.split(" ", 3) match {
    case Array("tag", tag, rest) => Tagged(rest, Set(tag))
    case _                       => event
  }

  override def fromJournal(event: Any, manifest: String): EventSeq = event.toString.split(" ", 2) match {
    case Array("twice", x)    => EventSeq(s"$x-1", s"$x-2")
    case Array("never", _)    => EventSeq.empty
    case Array("manifest", x) => EventSeq.single(s"$x $manifest")
    case _                    => EventSeq.single(event)
  }
}

class EventAdaptersSpec extends JournalSuite(s"""
      pekko.persistence.scylladb.journal {
        event-adapters.string = "${classOf[StringAdapter].getName}"
        event-adapter-bindings { "java.lang.String" = string }
        target-partition-size = 4
        replay-batch-size = 3
      }
    """) {

  "An event adapter" must {

    "be able to tag events on their way to the journal" in {
      val pid    = newPid()
      val tag    = newTag()
      val entity = start(pid)
      persist(entity, s"tag $tag one", "two", s"tag $tag three")
      stop(entity)

      rowsOf(pid).map(row => row.getSet("tags", classOf[String]).asScala) shouldBe List(Set(tag), Set.empty, Set(tag))
      rowsOf(pid).map(_.getString("event_manifest")).distinct shouldBe List("from-adapter")
      recover(pid).events shouldBe List("one", "two", "three")
      eventually(currentEventsOfTag(tag) shouldBe List("one", "three"))
    }

    "be able to turn an event into several, into none, or into another one when it is read" in {
      val pid    = newPid()
      val tag    = newTag()
      val entity = start(pid)
      persist(entity, List("one", "twice two", "never three", "manifest four").map(event => s"tag $tag $event"): _*)
      stop(entity)

      val expected = List(1 -> "one", 2 -> "two-1", 2 -> "two-2", 4 -> "four from-adapter")
      recover(pid) shouldBe State(expected.map(_._2), replayed = 4, lastSequenceNr = 4)
      // Both events that come from one have its sequence number.
      queries
        .currentEventsByPersistenceId(pid, 0, Long.MaxValue)
        .map(envelope => envelope.sequenceNr -> envelope.event)
        .runWith(Sink.seq)
        .futureValue shouldBe expected
      eventually {
        queries
          .currentEventsByTag(tag, NoOffset)
          .map(envelope => envelope.sequenceNr -> envelope.event)
          .runWith(Sink.seq)
          .futureValue shouldBe expected
      }
    }

    "not disturb a replay in batches" in {
      val pid    = newPid()
      val entity = start(pid)
      // Whole batches are empty, or have more events than were asked for.
      val stored = List.fill(8)("never x") ::: List.fill(8)("twice x") ::: List("last")
      persist(entity, stored: _*)
      stop(entity)
      recover(pid) shouldBe State(List.fill(8)(List("x-1", "x-2")).flatten :+ "last", 17, lastSequenceNr = 17)
    }

    "not change the next sequence number when it drops the last events" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, "one" :: List.fill(6)("never x"): _*)
      stop(entity)

      val next = start(pid)
      stateOf(next) shouldBe State(List("one"), replayed = 1, lastSequenceNr = 7)
      persist(next, "eight")
      stop(next)
      recover(pid) shouldBe State(List("one", "eight"), replayed = 2, lastSequenceNr = 8)
      rowsOf(pid).map(_.getLong("sequence_nr")) shouldBe (1 to 8)
    }
  }
}
