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

package com.naturaltransformation.pekko.scylladb

import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.cql.{Row, SimpleStatement}
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal

import org.apache.pekko.actor.{ActorRef, ActorSystem, PoisonPill}
import org.apache.pekko.persistence.Recovery
import org.apache.pekko.persistence.query.{NoOffset, PersistenceQuery}
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.testkit.{ImplicitSender, TestKitBase}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.{Eventually, ScalaFutures}
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Minutes, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike

/**
 * Base class of the integration tests. Every suite has an `ActorSystem` and keyspaces of its own.
 *
 * @param overrides configuration that is different from [[TestConfig]]
 */
abstract class ScyllaSpec(overrides: String = "")
    extends TestKitBase
    with ImplicitSender
    with AnyWordSpecLike
    with Matchers
    with ScalaFutures
    with Eventually
    with BeforeAndAfterAll {

  /** The journal is in this keyspace. The snapshot store is in the one with the suffix `_s`. */
  val keyspace: String = TestConfig.uniqueKeyspace(getClass)

  implicit lazy val system: ActorSystem = newSystem()

  // Be patient. The machine that runs the tests can be busy.
  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(50, Millis))

  lazy val queries: ScyllaReadJournal =
    PersistenceQuery(system).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)

  private val counter = new AtomicInteger

  /** Another node of the application, which uses the same keyspaces. The test must shut it down. */
  def newSystem(moreOverrides: String = ""): ActorSystem = {
    val application = ActorSystem(
      getClass.getSimpleName,
      ConfigFactory
        .parseString(moreOverrides)
        .withFallback(ConfigFactory.parseString(overrides))
        .withFallback(TestConfig.forKeyspace(keyspace))
        .withFallback(ConfigFactory.load())
    )
    unhandled.collectFrom(application)
    application
  }

  private lazy val unhandled = new UnhandledMessages

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    // Creates the tables. Do that before the tests, because it takes some time. ScyllaDB changes the schema one statement
    // at a time. When many suites start on a busy server, the last one has to wait for some minutes.
    queries.initialize().futureValue(timeout(Span(5, Minutes)))
  }

  override protected def afterAll(): Unit = {
    shutdown(system, duration = 30.seconds)
    TestConfig.dropKeyspace(keyspace)
    unhandled.ofPlugin shouldBe empty
    super.afterAll()
  }

  def newPid(): String = s"p-${counter.incrementAndGet()}"

  def newTag(): String = s"tag-${counter.incrementAndGet()}"

  /** Runs a statement outside of the plugin. */
  def cql(statement: String, values: Any*): List[Row] =
    ScyllaDb.session
      .execute(SimpleStatement.newInstance(statement, values.map(_.asInstanceOf[AnyRef]): _*))
      .all()
      .asScala
      .toList

  // ---- persistent actors ----

  /** Starts a persistent actor, and waits until it has recovered. */
  def start(pid: String, recovery: Recovery = Recovery(), in: ActorSystem = system): ActorRef = {
    val entity = in.actorOf(TestEntity.props(pid, recovery))
    stateOf(entity)
    entity
  }

  def stateOf(entity: ActorRef): TestEntity.State = {
    entity ! TestEntity.GetState
    expectMsgType[TestEntity.State](60.seconds)
  }

  def stop(entity: ActorRef): Unit = {
    watch(entity)
    entity ! PoisonPill
    expectTerminated(entity, 30.seconds)
  }

  /** Persists the events, one by one. */
  def persist(entity: ActorRef, events: Any*): Unit = {
    entity ! TestEntity.Persist(events)
    expectMsg(60.seconds, TestEntity.Persisted)
  }

  /** What a persistent actor sees when it starts. */
  def recover(pid: String, recovery: Recovery = Recovery()): TestEntity.State = {
    val entity = start(pid, recovery)
    val state  = stateOf(entity)
    stop(entity)
    state
  }

  // ---- queries ----

  def currentEvents(pid: String, from: Long = 0, to: Long = Long.MaxValue): Seq[Any] =
    queries.currentEventsByPersistenceId(pid, from, to).map(_.event).runWith(Sink.seq).futureValue

  def currentEventsOfTag(tag: String): Seq[Any] =
    queries.currentEventsByTag(tag, NoOffset).map(_.event).runWith(Sink.seq).futureValue
}
