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

import com.typesafe.config.{ConfigFactory, ConfigUtil}

import com.naturaltransformation.pekko.scylladb.TestConfig
import com.naturaltransformation.pekko.scylladb.TestEntity.State
import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal

import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.{NoOffset, PersistenceQuery}
import org.apache.pekko.stream.scaladsl.Sink

import org.scalatest.time.{Minutes, Span}

/** Two plugin configurations in one ActorSystem, set up as `reference.conf` explains it. */
class MultiPluginSpec extends JournalSuite {

  private val first  = "pekko.persistence.scylladb"
  private val second = "another-scylladb-plugin"

  // Names in quotes are case-sensitive.
  private val secondKeyspace         = quoted(s"${keyspace}_B")
  private val secondSnapshotKeyspace = quoted(s"${keyspace}_B_s")

  private def quoted(name: String): String = "\"" + name + "\""

  override def newSystem(moreOverrides: String = ""): ActorSystem =
    ActorSystem(
      getClass.getSimpleName,
      ConfigFactory
        .parseString(s"""
          other-driver.basic.session-name = other
          $second = $${$first}
          $second {
            datastax-java-driver-config = other-driver
            journal {
              keyspace = ${ConfigUtil.quoteString(secondKeyspace)}
              table = "events"
              metadata-table = "deleted"
              all-persistence-ids-table = "ids"
              target-partition-size = 3
            }
            events-by-tag.table = "tagged"
            snapshot {
              keyspace = ${ConfigUtil.quoteString(secondSnapshotKeyspace)}
              table = "states"
            }
          }
        """)
        .withFallback(TestConfig.forKeyspace(keyspace))
        .withFallback(ConfigFactory.load())
        .resolve()
    )

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    // Creates the tables of the second plugin.
    queriesOf(second).initialize().futureValue(timeout(Span(5, Minutes)))
  }

  override protected def afterAll(): Unit = {
    super.afterAll()
    List(secondKeyspace, secondSnapshotKeyspace).foreach(name => cql(s"DROP KEYSPACE IF EXISTS $name"))
  }

  private lazy val queriesOf: Map[String, ScyllaReadJournal] =
    List(first, second)
      .map(plugin => plugin -> PersistenceQuery(system).readJournalFor[ScyllaReadJournal](s"$plugin.query"))
      .toMap

  private def startWith(plugin: String, pid: String): (ActorRef, State) = {
    val entity = system.actorOf(ObservedEntity.props(pid, testActor, plugin))
    (entity, stateOf(entity))
  }

  "Two plugin configurations" must {

    "keep the events and snapshots of the same persistence id apart" in {
      val pid         = newPid()
      val (one, _)    = startWith(first, pid)
      val (two, none) = startWith(second, pid)
      none shouldBe allReplayed(0)
      persist(one, "one-1")
      persist(two, "two-1", "two-2", "two-3", "two-4")
      takeSnapshot(two)
      persist(one, "one-2")
      persist(two, "two-5")
      List(one, two).foreach(stop)

      val (oneAgain, stateOfOne) = startWith(first, pid)
      val (twoAgain, stateOfTwo) = startWith(second, pid)
      stateOfOne shouldBe State(List("one-1", "one-2"), replayed = 2, lastSequenceNr = 2)
      stateOfTwo shouldBe State((1 to 5).map(nr => s"two-$nr").toList, replayed = 1, lastSequenceNr = 5)
      List(oneAgain, twoAgain).foreach(stop)
    }

    "have a driver of their own, when it is configured in another place" in {
      queriesOf(second).session.underlying().futureValue.getName shouldBe "other"
      queriesOf(first).session.underlying().futureValue.getName should not be "other"
    }

    "have queries of their own" in {
      val pid = newPid()
      val tag = newTag()
      List(first, second).foreach { plugin =>
        val (entity, _) = startWith(plugin, pid)
        persist(entity, plugin, Tagged(s"$plugin tagged", Set(tag)))
        stop(entity)
      }
      List(first, second).foreach { plugin =>
        val byPid = queriesOf(plugin).currentEventsByPersistenceId(pid, 0, Long.MaxValue).map(_.event)
        val byTag = queriesOf(plugin).currentEventsByTag(tag, NoOffset).map(_.event)
        byPid.runWith(Sink.seq).futureValue shouldBe List(plugin, s"$plugin tagged")
        eventually(byTag.runWith(Sink.seq).futureValue shouldBe List(s"$plugin tagged"))
      }

      val onlyInSecond = newPid()
      val (entity, _)  = startWith(second, onlyInSecond)
      persist(entity, "x")
      stop(entity)
      def knownTo(plugin: String) = queriesOf(plugin).currentPersistenceIds().runWith(Sink.seq).futureValue
      knownTo(second) should contain allOf (pid, onlyInSecond)
      knownTo(first) should contain(pid)
      knownTo(first) should not contain onlyInSecond
    }

    "use the configured names of keyspaces and tables" in {
      def tablesIn(name: String): Set[String] =
        cql("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?", name)
          .map(_.getString("table_name"))
          .toSet
      tablesIn(s"${keyspace}_B") shouldBe
        Set("events", "deleted", "ids", "tagged", "tag_write_progress", "tag_scanning")
      tablesIn(s"${keyspace}_B_s") shouldBe Set("states")
    }
  }
}
