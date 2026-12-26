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

package com.naturaltransformation.pscylla.query

import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.Future
import scala.util.control.NoStackTrace

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, Row}
import com.datastax.oss.driver.api.core.uuid.Uuids
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pscylla._
import com.naturaltransformation.pscylla.journal.{JournalStatements, TimeBucket}
import com.naturaltransformation.pscylla.session.{FakeCqlSession, ScyllaSession}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.TestKit

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike

/** The queries of the tag_views table, also when the database fails now and then. */
class TagViewsSpec
    extends TestKit(
      ActorSystem(
        "TagViewsSpec",
        ConfigFactory.parseString("""
      pekko.loglevel = OFF
      pekko.persistence.scylladb.events-by-tag.retries { attempts = 3, min-backoff = 1ms, max-backoff = 10ms }
    """)
      )
    )
    with AnyWordSpecLike
    with Matchers
    with ScalaFutures
    with BeforeAndAfterAll {
  import system.dispatcher

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(10, Millis))

  override protected def afterAll(): Unit = shutdown(system)

  private case object DatabaseFailure extends RuntimeException("read timeout") with NoStackTrace

  private val settings   = PluginSettings(system)
  private val statements = new JournalStatements(settings)
  private val rows       = List(1, 2).map(n => FakeDb.row("persistence_id" -> s"p$n"))
  private val offset     = Uuids.timeBased()

  /** The tables of a database that fails a number of times, and then gives a result. */
  private class Database(failures: Int, result: AsyncResultSet) {
    private val counter = new AtomicInteger
    private val driver  = new FakeCqlSession(_ =>
      if (counter.incrementAndGet() <= failures) Future.failed(DatabaseFailure) else Future.successful(result)
    )
    private val session = new ScyllaSession(() => Future.successful(driver.session))(system, dispatcher)

    val tagViews      = new TagViews(system, session, statements, settings.eventsByTagSettings, "r")
    def attempts: Int = counter.get
  }

  private def firstPage(db: Database): Future[AsyncResultSet] =
    db.tagViews.events("red", TimeBucket(offset, Hour), Uuids.startOf(0), offset)

  "The first page of a query" must {

    "be read again after a failure" in {
      val db = new Database(failures = 2, FakeDb.pages(rows))
      firstPage(db).futureValue.remaining() shouldBe 2
      db.attempts shouldBe 3
    }

    "fail when all attempts have failed" in {
      val db = new Database(failures = 3, FakeDb.pages(rows))
      firstPage(db).failed.futureValue shouldBe DatabaseFailure
      db.attempts shouldBe 3
    }
  }

  // A query that starts from the beginning would have to look up the numbers of all persistence ids again.
  "The next page of a query" must {

    "be read again after a failure, without reading the first one again" in {
      val db =
        new Database(failures = 0, FakeDb.failingPages(rows.take(1), DatabaseFailure, failures = 2, rows.drop(1)))
      val first  = firstPage(db).futureValue
      val second = db.tagViews.nextPage("red", first).futureValue
      second.one().getString("persistence_id") shouldBe "p2"
      db.attempts shouldBe 1
    }

    "fail when all attempts have failed" in {
      val db    = new Database(failures = 0, FakeDb.failingPages(rows, DatabaseFailure, failures = 3, Nil))
      val first = firstPage(db).futureValue
      db.tagViews.nextPage("red", first).failed.futureValue shouldBe DatabaseFailure
    }
  }

  "The positions of persistence ids" must {
    "retry a failed scan of first numbers like other pages of the query" in {
      val db   = new Database(failures = 2, FakeDb.pages(Nil))
      val from = Uuids.startOf(Uuids.unixTimestamp(offset))
      db.tagViews.firstPositions("tag", from, offset).futureValue shouldBe empty
      db.attempts shouldBe 3
    }

    // The clocks of two nodes differ, so the event with the lowest number doesn't have the lowest offset. If a query took the
    // first one by offset, it would start after number 5 here, and drop that event as a duplicate.
    "be those with the lowest and the highest number, and not with the first and the last offset" in {
      val start                         = System.currentTimeMillis() / 3600000 * 3600000 // of a time bucket
      def row(number: Long, time: Long) =
        FakeDb.row("persistence_id" -> "p", "tag_pid_sequence_nr" -> number, "timestamp" -> Uuids.startOf(start + time))
      val rows  = List(row(6, 1000), row(5, 1500), row(7, 2000), row(4, 2500))
      def views = new Database(failures = 0, FakeDb.pages(rows)).tagViews

      val (from, to) = (Uuids.startOf(start), Uuids.endOf(start + 5000))
      views.firstPositions("tag", from, to).futureValue.view.mapValues(_.tagPidSequenceNr).toMap shouldBe Map("p" -> 4)
      views.lastPositions("tag", from, to).futureValue.view.mapValues(_.tagPidSequenceNr).toMap shouldBe Map("p" -> 7)
    }
  }
}
