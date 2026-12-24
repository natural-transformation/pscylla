/*
 * Copyright 2026 Natural Transformation BV
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.naturaltransformation.pekko.scylladb.cluster

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.cql.SimpleStatement
import com.datastax.oss.driver.api.core.data.TupleValue
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.PluginSettings
import com.naturaltransformation.pekko.scylladb.TestEntity.{DeleteTo, Persist, State, TakeSnapshot}
import com.naturaltransformation.pekko.scylladb.schema.SchemaCreation

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.event.Logging
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.{DeleteMessagesSuccess, SaveSnapshotSuccess}

/**
 * Uses the plugin with three nodes and a replication factor of 3, like in production. Nodes stop, crash and hang while
 * persistent actors are working.
 *
 * Reads and writes need two of the three replicas. So one node may be down, but not two.
 */
class ClusterSpec extends ClusterFixture {

  // ---- nodes that go away ----

  /** Runs the code while the nodes are stopped. After it they are back. */
  private def whileStopped[T](nodes: ScyllaNode*)(code: => T): T = {
    nodes.foreach(_.stop())
    try code
    finally {
      nodes.foreach(_.start())
      awaitConnected()
    }
  }

  /** Waits until all nodes are up, and until the plugin uses all of them again. */
  private def awaitConnected(): Unit = {
    cluster.awaitAllUp()
    eventually(every(session.getMetadata.getNodes.values.asScala.map(_.getOpenConnections)) should be > 0)
  }

  // ---- persistent actors that write all the time ----

  /**
   * Lets persistent actors write while the test does something to the nodes. After it, all their events must be there.
   *
   * @return the persistent actors, which have stopped
   */
  private def whileWriting(test: Seq[BusyEntity] => Unit)(implicit application: ActorSystem): Seq[BusyEntity] = {
    val tag      = newTag()
    val live     = new LiveQuery(tag)
    val entities = List.fill(5)(new BusyEntity(newPid(), tag)(application))
    awaitProgress(entities)
    try test(entities)
    finally entities.foreach(_.finish())

    entities.foreach(entity => awaitStopped(entity.supervisor))
    entities.foreach(checkEvents(_, live))
    currentEventsOfTag(tag) should have size entities.map(entity => live.eventsOf(entity.pid).size).sum
    live.isRunning shouldBe true // it must not have failed
    live.stop()
    entities
  }

  /** Waits until every persistent actor has stored more events. */
  private def awaitProgress(
    entities: Seq[BusyEntity],
    events: Int = 20,
    within: FiniteDuration = patienceConfig.timeout
  ): Unit = {
    val before = entities.map(_.acknowledged.size)
    eventually(timeout(within))(entities.zip(before).foreach { case (entity, count) =>
      withClue(s"[${entity.pid}] ")(entity.acknowledged.size should be >= count + events)
    })
  }

  private def checkEvents(entity: BusyEntity, live: LiveQuery): Unit = withClue(s"[${entity.pid}] ") {
    val acknowledged = entity.acknowledged
    val recovered    = recover(entity.pid).events
    withClue("lost: ")(acknowledged.diff(recovered) shouldBe empty)
    withClue("more than once: ")(recovered.diff(recovered.distinct) shouldBe empty)
    // An event that was not acknowledged may be stored as well.
    recovered.filter(acknowledged.toSet[Any]) shouldBe acknowledged

    eventually(live.eventsOf(entity.pid) shouldBe recovered)
    // This query also returns writes that arrived late, see LateWriteSpec. Only a recovery can recognize them.
    currentEvents(entity.pid).filter(recovered.toSet) shouldBe recovered
  }

  /** How many events have the sequence number of another one, because they were written with a delay. */
  private def lateWrites(entity: BusyEntity): Int = {
    val sequenceNrs =
      cql(s"SELECT sequence_nr FROM $keyspace.messages WHERE persistence_id = '${entity.pid}' AND partition_nr = 0")
        .map(_.getLong(0))
    sequenceNrs.size - sequenceNrs.distinct.size
  }

  "A cluster with three replicas" must {

    "have a replica of every tablet on each node" in {
      session.getMetadata.getNodes.values.asScala.map(_.getRack).toSet shouldBe Set("rack1", "rack2", "rack3")

      val tablets = cql("SELECT keyspace_name, table_name, replicas FROM system.tablets")
        .filter(row => Set(keyspace, s"${keyspace}_s")(row.getString("keyspace_name")))
      tablets.map(_.getString("table_name")).toSet should contain.allOf("messages", "tag_views", "snapshots")
      tablets.foreach { tablet =>
        val nodes = tablet.getList("replicas", classOf[TupleValue]).asScala.map(_.getUuid(0))
        nodes.toSet should have size 3
      }
    }

    "know new keyspaces and tables on every node before they are used" in {
      // Every statement can go to another node. So this fails quickly when it doesn't wait for the other nodes.
      (1 to 5).map(n => s"${keyspace}_$n").foreach { name =>
        val names    = ConfigFactory.parseString(s"journal.keyspace = $name, snapshot.keyspace = ${name}_s")
        val plugin   = system.settings.config.getConfig("pekko.persistence.scylladb")
        val settings = PluginSettings(system, names.withFallback(plugin))
        SchemaCreation.createAll(settings, Logging(system, getClass))(session)(system.dispatcher).futureValue

        for {
          table <- List(s"$name.messages", s"$name.tag_scanning", s"${name}_s.snapshots")
          node  <- session.getMetadata.getNodes.values.asScala
        } session.execute(SimpleStatement.newInstance(s"SELECT * FROM $table").setNode(node)).one() shouldBe null
      }
    }

    "store and recover events and snapshots, and find events by tag" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persist(entity, Tagged("a", Set(tag)), "b", Tagged("c", Set(tag)))
      ask[SaveSnapshotSuccess](entity, TakeSnapshot)
      persist(entity, Tagged("d", Set(tag)))
      stop(entity)

      recover(pid) shouldBe State(List("a", "b", "c", "d"), replayed = 1, lastSequenceNr = 4)
      currentEvents(pid) shouldBe List("a", "b", "c", "d")
      currentEventsOfTag(tag) shouldBe List("a", "c", "d")
    }
  }

  "Persistent actors and queries" must {

    "go on during a rolling restart of the nodes" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persist(entity, Tagged("a", Set(tag)), Tagged("b", Set(tag)))
      stop(entity)

      whileWriting { entities =>
        cluster.nodes.foreach { node =>
          whileStopped(node) {
            awaitProgress(entities)
            recover(pid).events shouldBe List("a", "b")
            currentEvents(pid) shouldBe List("a", "b")
            currentEventsOfTag(tag) shouldBe List("a", "b")
          }
          awaitProgress(entities)
        }
      }
    }

    "go on when a node crashes" in {
      whileWriting { entities =>
        cluster.nodes.head.crash()
        awaitProgress(entities, 50)
        awaitConnected()
        awaitProgress(entities)
      }
    }

    "not have to wait for a node that hangs" in {
      whileWriting { entities =>
        val node = cluster.nodes.last
        node.freeze()
        // The driver doesn't notice this for a while, and a third of its requests get no answer. It sends those to another
        // node after a moment. Otherwise the persistent actors would have to wait for the timeout, which is 30 seconds here.
        // They are slower than usual, because all of them use the same tag. The events of a tag are written in batches, one
        // after the other.
        try awaitProgress(entities, events = 8, within = 25.seconds)
        finally node.unfreeze()
        awaitConnected()
        awaitProgress(entities)
      }
    }

    "go on when requests to a node that hangs fail" in {
      // Without a second request to another node the journal fails, and the persistent actors have to start again. With the
      // default timeouts all of that takes more than a minute.
      val application = newSystem("""
        pekko.persistence.scylladb {
          journal.circuit-breaker { call-timeout = 3s, reset-timeout = 3s }
          events-by-tag.tag-write-timeout = 3s
        }
        datastax-java-driver {
          basic.request.timeout = 4s
          advanced.heartbeat { interval = 10s, timeout = 5s }
          profiles.pekko-persistence-scylladb-profile.advanced.speculative-execution-policy.class =
            NoSpeculativeExecutionPolicy
        }
      """)
      try {
        val entities = whileWriting { entities =>
          val node = cluster.nodes.last
          node.freeze()
          try awaitProgress(entities)
          finally node.unfreeze()
          awaitConnected()
          awaitProgress(entities)
        }(application)
        entities.flatMap(_.failures) should not be empty // or else this tests nothing
        info(s"${entities.map(lateWrites).sum} writes arrived when the node went on")
      } finally shutdown(application)
    }

    "fail when two nodes are down, and go on when they are back" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, "a")

      whileWriting { entities =>
        whileStopped(cluster.nodes.tail: _*) {
          entity ! Persist(List("b"))
          awaitStopped(entity) // It must not hang. A persistent actor stops when the journal fails.
          awaitStopped(start(pid))
        }
        awaitProgress(entities)
      }

      val next = start(pid)
      persist(next, "c")
      stop(next)
      // It is not known whether the event of a failed write has been stored.
      recover(pid).events.filter(_ != "b") shouldBe List("a", "c")
    }

    "not lose events that are only in a snapshot, when a node has missed that snapshot" in {
      val pids     = List.fill(30)(newPid())
      val entities = pids.map(start(_))
      entities.foreach { entity =>
        persist(entity, "a", "b")
        ask[SaveSnapshotSuccess](entity, TakeSnapshot)
      }
      whileStopped(cluster.nodes.last) {
        entities.foreach { entity =>
          persist(entity, "c", "d")
          ask[SaveSnapshotSuccess](entity, TakeSnapshot)
          ask[DeleteMessagesSuccess](entity, DeleteTo(4))
        }
        entities.foreach(stop)
      }
      // The node that is back has the first snapshot. If only that one is asked, "c" and "d" are gone.
      pids.map(recover(_).events).distinct shouldBe List(List("a", "b", "c", "d"))
    }
  }

  "An application" must {

    "start when a node is down" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, "a")
      stop(entity)

      // It is the first contact point.
      whileStopped(cluster.nodes.head) {
        val application = newSystem()
        try {
          val again = start(pid, application)
          persist(again, "b")
          stop(again)
          recover(pid, application).events shouldBe List("a", "b")
        } finally shutdown(application)
      }
    }
  }
}
