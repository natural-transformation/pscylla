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

package com.naturaltransformation.pekko.scylladb.query

import java.util.UUID

import scala.concurrent.Await
import scala.concurrent.duration._

import com.datastax.oss.driver.api.core.uuid.Uuids
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb._
import com.naturaltransformation.pekko.scylladb.journal.TimeBucket

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.stream.testkit.TestSubscriber
import org.apache.pekko.stream.testkit.scaladsl.TestSink
import org.apache.pekko.testkit.TestKit

import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike
import org.scalatest.{BeforeAndAfterAll, Outcome}

/**
 * Base class of the tests of [[EventsByTagStage]], which use a [[FakeTagViews]].
 *
 * The stage looks at the clock, so events need offsets around the current time. Everything that could go wrong on a
 * busy computer has a long timeout. Tests that wait for a timeout make it short themselves.
 */
abstract class EventsByTagFixture(name: String)
    extends TestKit(ActorSystem(name, EventsByTagFixture.systemConfig))
    with AnyWordSpecLike
    with Matchers
    with Eventually
    with BeforeAndAfterAll {

  type Event = (PersistenceId, TagPidSequenceNr)

  val tag: Tag               = "tag-1"
  val bucketSize: BucketSize = Minute

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(5, Millis))

  override protected def afterAll(): Unit = shutdown(system)

  // Time buckets are counted from here. So they stay the same when a new one starts during a test.
  private var startOfTest = currentTime()

  override protected def withFixture(test: NoArgTest): Outcome = {
    startOfTest = currentTime()
    super.withFixture(test)
  }

  def newTable(): FakeTagViews = new FakeTagViews(bucketSize)

  def currentTime(): Long = System.currentTimeMillis()

  /** A number of time buckets before the test has started, at the given time after the start of the bucket. */
  def bucketsAgo(buckets: Int, plus: FiniteDuration = Duration.Zero): Long =
    TimeBucket(startOfTest, bucketSize).previous(buckets).key + plus.toMillis

  /** @param counter orders events of the same millisecond, from 1 to 127 */
  def event(pid: PersistenceId, number: TagPidSequenceNr, time: Long, counter: Int = 1): FakeTaggedEvent = {
    val start = Uuids.startOf(time)
    FakeTaggedEvent(pid, number, new UUID(start.getMostSignificantBits, start.getLeastSignificantBits + counter))
  }

  /** The events that are stored now. */
  def current(
    views: TagViewReader,
    from: Option[UUID] = None,
    known: Map[PersistenceId, TagPosition] = Map.empty,
    overrides: String = ""
  ): Source[Event, NotUsed] =
    Source.lazySource(() => query(views, from, known, live = false, overrides)).mapMaterializedValue(_ => NotUsed)

  /** The events that are stored now, and those that are added later. */
  def live(
    views: TagViewReader,
    from: Option[UUID] = None,
    known: Map[PersistenceId, TagPosition] = Map.empty,
    overrides: String = ""
  ): Source[Event, NotUsed] = query(views, from, known, live = true, overrides)

  /** @param from without it the query starts ten time buckets ago, and wants all events of every persistence id */
  private def query(
    views: TagViewReader,
    from: Option[UUID],
    known: Map[PersistenceId, TagPosition],
    live: Boolean,
    overrides: String
  ): Source[Event, NotUsed] = {
    val config = ConfigFactory
      .parseString(overrides)
      .withFallback(EventsByTagFixture.pluginConfig)
      .withFallback(ConfigFactory.parseString(s"events-by-tag.bucket-size = $bucketSize"))
      .withFallback(ConfigFactory.load().getConfig("pekko.persistence.scylladb"))
    val settings = new QuerySettings(config)
    Source
      .fromGraph(
        new EventsByTagStage(
          tag,
          EventsByTagStage.Start(from.getOrElse(Uuids.startOf(bucketsAgo(10))), usingOffset = from.isDefined, known),
          endOffset = Option.when(!live)(Uuids.endOf(currentTime())),
          refreshInterval = Option.when(live)(settings.refreshInterval),
          views,
          new EventsByTagSettings(system, config),
          settings
        )
      )
      .map(row => row.persistenceId -> row.tagPidSequenceNr)
  }

  def all(source: Source[Event, NotUsed]): Seq[Event] = Await.result(source.runWith(Sink.seq), 60.seconds)

  def probe(source: Source[Event, NotUsed], demand: Long = 1000): TestSubscriber.Probe[Event] = {
    val events = source.runWith(TestSink[Event]())
    if (demand > 0) events.request(demand) else events
  }
}

/**
 * For tests with events in the current time bucket. A query treats that bucket in another way than those of the past, so
 * the next one must not start during a test.
 */
trait SameDayForWholeTest extends EventsByTagFixture {

  override val bucketSize: BucketSize = Day

  override protected def withFixture(test: NoArgTest): Outcome = {
    // a minute after midnight, and two minutes before the next one
    def isQuiet = TimeBucket(currentTime() - 60000, Day) == TimeBucket(currentTime() + 120000, Day)
    awaitCond(isQuiet, max = 5.minutes, interval = 1.second, "It is still midnight.")
    super.withFixture(test)
  }
}

object EventsByTagFixture {

  private val systemConfig = ConfigFactory.parseString("""
    pekko.loglevel = ERROR
    pekko.test.single-expect-default = 30s
  """)

  private val pluginConfig = ConfigFactory.parseString("""
    query.refresh-interval = 20ms
    events-by-tag {
      eventual-consistency-delay = 0s
      gap-timeout = 60s
      new-persistence-id-scan-timeout = 0s
      back-track {
        interval = off
        long-interval = off
        period = max
      }
    }
  """)
}
