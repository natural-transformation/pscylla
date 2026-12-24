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

import scala.concurrent.Future
import scala.concurrent.duration._

import com.datastax.oss.driver.api.core.cql.AsyncResultSet
import com.datastax.oss.driver.api.core.uuid.Uuids
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.journal.JournalStatements
import com.naturaltransformation.pekko.scylladb.session.{FakeCqlSession, FakeRequest, ScyllaSession}
import com.naturaltransformation.pekko.scylladb.{FakeDb, PluginSettings}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.pattern
import org.apache.pekko.persistence.query.{NoOffset, TimeBasedUUID}
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.testkit.TestKit

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike

/** What a query by tag does before it reads events. */
class TagEventsSpec
    extends TestKit(ActorSystem("TagEventsSpec", TagEventsSpec.config))
    with AnyWordSpecLike
    with Matchers
    with ScalaFutures
    with BeforeAndAfterAll {
  import system.dispatcher

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(10, Millis))

  override protected def afterAll(): Unit = shutdown(system)

  private val settings   = PluginSettings(system)
  private val statements = new JournalStatements(settings)

  /** Queries of an empty table. The driver remembers what they ask. */
  private def newQueries(onRequest: FakeRequest => Unit = _ => ()): (FakeCqlSession, TagEvents) = {
    val empty: FakeRequest => Future[AsyncResultSet] = { request =>
      onRequest(request)
      Future.successful(FakeDb.pages(Nil))
    }
    val driver  = new FakeCqlSession(empty)
    val session = new ScyllaSession(() => Future.successful(driver.session))(system, dispatcher)
    val views   = new TagViews(system, session, statements, settings.eventsByTagSettings, "r")
    (driver, new TagEvents(system, views, settings))
  }

  "A query for the current events of a tag" must {
    // An application can keep the source, and run it more than once.
    "end at the time when it runs, and not when it was created" in {
      val (driver, queries) = newQueries()
      val source            = queries.current("tag", NoOffset)
      pattern.after(100.millis, system.scheduler)(Future.unit).futureValue
      val start = System.currentTimeMillis()
      source.runWith(Sink.seq).futureValue
      driver.statements.map(_.values(3).asInstanceOf[UUID]).map(Uuids.unixTimestamp(_)).max should be >= start
    }
  }

  "A query with an offset" must {
    // In that time events can become visible that were written a moment ago.
    "wait for the offset-scanning-period before it looks up the first number of each persistence id" in {
      @volatile var lookedUp = 0L
      val (driver, queries)  = newQueries { request =>
        if (request.statements.head.cql == statements.selectTagSequenceNrs && lookedUp == 0)
          lookedUp = System.currentTimeMillis()
      }
      val start = System.currentTimeMillis()
      queries.current("tag", TimeBasedUUID(Uuids.timeBased())).runWith(Sink.seq).futureValue
      lookedUp - start should be >= 190L // offset-scanning-period is 200 ms

      // The clock of the node that has written an event can be ahead. That is allowed up to the eventual consistency delay.
      val scans = driver.statements.filter(_.cql == statements.selectTagSequenceNrs)
      scans.map(_.values(3).asInstanceOf[UUID]).map(Uuids.unixTimestamp(_)).max should be >= start + 2000
    }
  }
}

object TagEventsSpec {
  private val config = ConfigFactory.parseString("""
    pekko.loglevel = OFF
    pekko.persistence.scylladb.events-by-tag {
      # Long time buckets, so that none starts during a test
      bucket-size = Day
      eventual-consistency-delay = 2s
      offset-scanning-period = 200ms
    }
  """)
}
