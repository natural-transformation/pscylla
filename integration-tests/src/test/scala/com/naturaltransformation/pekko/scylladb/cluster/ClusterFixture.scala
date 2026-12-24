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

import java.time.format.DateTimeFormatter
import java.time.{LocalDateTime, ZoneOffset}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.Row
import com.typesafe.config.{Config, ConfigFactory}

import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.{TestConfig, TestEntity}

import org.apache.pekko.actor.{ActorRef, ActorSystem, PoisonPill}
import org.apache.pekko.persistence.query.{EventEnvelope, NoOffset, PersistenceQuery}
import org.apache.pekko.stream.KillSwitches
import org.apache.pekko.stream.scaladsl.{Keep, Sink}
import org.apache.pekko.testkit.{TestKit, TestProbe}

import org.scalatest.concurrent.{Eventually, ScalaFutures}
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.{BeforeAndAfterAll, Canceled, Outcome}

/**
 * Starts a cluster of three nodes, and has helpers for persistent actors and queries.
 *
 * This is not a `ScyllaSpec`, because that starts an ActorSystem as soon as the suite is created. Here nothing must
 * happen when the cluster tests are not enabled.
 */
abstract class ClusterFixture
    extends AnyWordSpec
    with Matchers
    with ScalaFutures
    with Eventually
    with BeforeAndAfterAll {

  protected val cluster          = new ScyllaCluster
  protected val keyspace: String = TestConfig.uniqueKeyspace(getClass)
  private val counter            = new AtomicInteger

  // Created on first use, when the cluster is up.
  protected implicit lazy val system: ActorSystem = newSystem()
  protected lazy val queries: ScyllaReadJournal   =
    PersistenceQuery(system).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)

  // Be patient. The machine that runs the tests can be busy, and after that it takes a while until everything goes on.
  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(180, Seconds), interval = Span(100, Millis))

  /** An application that uses the plugin. The test must shut it down. */
  protected def newSystem(overrides: String = ""): ActorSystem =
    ActorSystem(getClass.getSimpleName, ConfigFactory.parseString(overrides).withFallback(config))

  protected def shutdown(application: ActorSystem): Unit = TestKit.shutdownActorSystem(application, 30.seconds)

  // The timeouts are long, because the machine that runs the tests can be busy.
  private def config: Config =
    ConfigFactory
      .parseString(s"""
        pekko {
          loglevel = WARNING
          loggers = ["org.apache.pekko.testkit.TestEventListener"]
          log-dead-letters = off
          actor.allow-java-serialization = on
          actor.warn-about-java-serializer-usage = off
          persistence {
            journal.plugin = "pekko.persistence.scylladb.journal"
            snapshot-store.plugin = "pekko.persistence.scylladb.snapshot"
            scylladb {
              journal {
                keyspace = $keyspace
                keyspace-autocreate = true
                tables-autocreate = true
                replication-factor = 3
                circuit-breaker {
                  call-timeout = 30s
                  # When there was no quorum for a while, don't wait longer than this until the next attempt.
                  reset-timeout = 5s
                }
                # A write that arrives late can do harm at the end of a batch. So have many of them.
                replay-batch-size = 10
              }
              snapshot {
                keyspace = ${keyspace}_s
                keyspace-autocreate = true
                tables-autocreate = true
                replication-factor = 3
              }
              query.refresh-interval = 500ms
              events-by-tag {
                # Queries without offset walk through all time buckets from here.
                first-time-bucket = "$recentTimeBucket"
                eventual-consistency-delay = 1s
                tag-write-timeout = 10s
                # How long a live query waits at most, until it looks whether the nodes are back.
                retries.max-backoff = 2s
              }
            }
          }
        }
        datastax-java-driver {
          basic.request.timeout = 30s
          advanced {
            heartbeat.timeout = 30s
            # The driver doesn't recognize the nodes in the status events of the server, because their ports are mapped.
            # So it has to find out itself when a node is back. Try often, and don't wait long for an answer: the port of
            # a container accepts connections even when the server is not running.
            reconnection-policy.max-delay = 2s
            connection.init-query-timeout = 5s
            reconnect-on-init = true
          }
        }
      """)
      .withFallback(cluster.driverConfig)
      .withFallback(ConfigFactory.load())

  private def recentTimeBucket: String =
    DateTimeFormatter.ofPattern("yyyyMMdd'T'HH:mm").format(LocalDateTime.now(ZoneOffset.UTC).minusMinutes(5))

  // Cancel the tests one by one. If beforeAll did this, the suite would be aborted.
  override protected def withFixture(test: NoArgTest): Outcome =
    if (ScyllaCluster.enabled) super.withFixture(test) else Canceled(ScyllaCluster.howToEnable)

  override protected def beforeAll(): Unit =
    if (ScyllaCluster.enabled) {
      cluster.start()
      queries.initialize().futureValue
    }

  override protected def afterAll(): Unit =
    if (ScyllaCluster.enabled)
      try shutdown(system)
      finally cluster.close()

  // ---- persistent actors ----

  protected def newPid(): String = s"p-${counter.incrementAndGet()}"

  protected def newTag(): String = s"tag-${counter.incrementAndGet()}"

  protected def start(pid: String, in: ActorSystem = system): ActorRef = in.actorOf(TestEntity.props(pid))

  protected def ask[Answer: ClassTag](entity: ActorRef, command: TestEntity.Command): Answer = {
    val probe = TestProbe()
    probe.watch(entity) // so that this fails at once when the persistent actor stops
    entity.tell(command, probe.ref)
    probe.expectMsgType[Answer](90.seconds)
  }

  protected def persist(entity: ActorRef, events: Any*): Unit =
    ask[TestEntity.Persisted.type](entity, TestEntity.Persist(events))

  protected def stop(entity: ActorRef): Unit = {
    entity ! PoisonPill
    awaitStopped(entity)
  }

  protected def awaitStopped(entity: ActorRef): Unit = {
    val probe = TestProbe()
    probe.watch(entity)
    probe.expectTerminated(entity, 90.seconds)
  }

  /** What a persistent actor sees when it starts. */
  protected def recover(pid: String, in: ActorSystem = system): TestEntity.State = {
    val entity = start(pid, in)
    val state  = ask[TestEntity.State](entity, TestEntity.GetState)
    stop(entity)
    state
  }

  // ---- queries ----

  protected def session: CqlSession = queries.session.underlying().futureValue

  /** Runs a statement outside of the plugin. */
  protected def cql(statement: String): List[Row] = session.execute(statement).all().asScala.toList

  protected def currentEvents(pid: String): Seq[Any] =
    queries.currentEventsByPersistenceId(pid, 0, Long.MaxValue).map(_.event).runWith(Sink.seq).futureValue

  protected def currentEventsOfTag(tag: String): Seq[Any] =
    queries.currentEventsByTag(tag, NoOffset).map(_.event).runWith(Sink.seq).futureValue

  /** A query that goes on until it is stopped, and what it has found. */
  protected final class LiveQuery(tag: String) {
    private val found             = new ConcurrentLinkedQueue[EventEnvelope]
    private val (switch, stopped) = queries
      .eventsByTag(tag, NoOffset)
      .viaMat(KillSwitches.single)(Keep.right)
      .toMat(Sink.foreach(envelope => found.add(envelope)))(Keep.both)
      .run()

    def eventsOf(pid: String): List[Any] = found.asScala.toList.filter(_.persistenceId == pid).map(_.event)

    /** Whether it still looks for events. It stops when it fails. */
    def isRunning: Boolean = !stopped.isCompleted

    def stop(): Unit = switch.shutdown()
  }
}
