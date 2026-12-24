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

import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._
import scala.concurrent.{Await, Future, Promise}

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, Row}

import com.naturaltransformation.pekko.scylladb.FakeDb

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.stream.testkit.scaladsl.TestSink
import org.apache.pekko.testkit.TestKit

import org.scalacheck.Gen
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

import com.typesafe.config.ConfigFactory

class AllPersistenceIdsStageSpec
    extends TestKit(
      ActorSystem("AllPersistenceIdsStageSpec", ConfigFactory.parseString("pekko.test.single-expect-default = 30s"))
    )
    with AnyWordSpecLike
    with Matchers
    with Eventually
    with ScalaCheckPropertyChecks
    with BeforeAndAfterAll {

  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 300)

  implicit override val patienceConfig: PatienceConfig = PatienceConfig(timeout = Span(30, Seconds))

  override protected def afterAll(): Unit = shutdown(system)

  private object NoReplicas extends RuntimeException("no replicas")

  private def rows(ids: String*): Seq[Row] = ids.map(id => FakeDb.row("persistence_id" -> id))

  /** The rows of a query, and how often a stage has asked for them. */
  private class Table(select: => Future[AsyncResultSet]) {
    private val count = new AtomicInteger
    def queries: Int  = count.get

    private def query(): Future[AsyncResultSet] = {
      count.incrementAndGet()
      select
    }

    def current: Source[String, NotUsed] = Source.fromGraph(new AllPersistenceIdsStage(None, () => query()))

    def live: Source[String, NotUsed] = Source.fromGraph(new AllPersistenceIdsStage(Some(20.millis), () => query()))
  }

  private def pages(first: Seq[Row], others: Seq[Row]*): Future[AsyncResultSet] =
    Future.successful(FakeDb.pages(first, others: _*))

  private def table(first: Seq[Row], others: Seq[Row]*): Table = new Table(pages(first, others: _*))

  "A query for current persistence ids" must {

    "emit every id once, for any pages and duplicates" in {
      // the messages table has a row for every partition of a persistence id
      val ids = Gen.listOf(Gen.choose(1, 20).map(n => s"p$n"))
      forAll(ids, RandomPages.cuts) { (ids, cut) =>
        val pages = cut(rows(ids: _*))
        Await.result(table(pages.head, pages.tail: _*).current.runWith(Sink.seq), 30.seconds) shouldBe ids.distinct
      }
    }

    "complete when there are only empty pages" in {
      table(Nil).current.runWith(TestSink[String]()).request(1).expectComplete()
      table(Nil, Nil, Nil).current.runWith(TestSink[String]()).request(1).expectComplete()
    }

    // The query of Pekko Persistence Cassandra never ends after these failures.
    "fail when the first page can't be read" in {
      val failing = new Table(Future.failed(NoReplicas))
      failing.current.runWith(TestSink[String]()).request(1).expectError(NoReplicas)
    }

    "fail when a later page can't be read, after it has emitted the ids that it has" in {
      val failing = new Table(Future.successful(FakeDb.failingAfter(rows("a", "b"), NoReplicas)))
      val ids     = failing.current.runWith(TestSink[String]()).request(1).expectNext("a")
      // It reads the next page when downstream has asked for more than there is on this one.
      ids.expectNoMessage(100.millis)
      ids.request(1).expectNext("b")
      ids.expectNoMessage(100.millis)
      ids.request(1).expectError(NoReplicas)
    }

    "wait for a slow downstream" in {
      val ids = table(rows("a", "b"), Nil, rows("c")).current.runWith(TestSink[String]()).ensureSubscription()
      List("a", "b", "c").foreach { id =>
        ids.expectNoMessage(20.millis)
        ids.request(1).expectNext(id)
      }
      ids.request(1).expectComplete()
    }
  }

  "A live query for persistence ids" must {

    "emit new ids, and not complete" in {
      @volatile var stored = Seq("a", "b")
      val table            = new Table(pages(rows(stored.take(1): _*), Nil, rows(stored.drop(1): _*)))
      val ids              = table.live.runWith(TestSink[String]()).request(10).expectNext("a", "b")
      ids.expectNoMessage(100.millis)
      // there is no order, so new ones can be anywhere
      stored = Seq("c", "a", "d", "b")
      ids.expectNext("c", "d")
      ids.expectNoMessage(100.millis)
      ids.cancel()
    }

    "not ask again before downstream has all ids of the last query" in {
      val slow = table(rows("a", "b"), rows("c"))
      val ids  = slow.live.runWith(TestSink[String]()).request(2).expectNext("a", "b")
      ids.expectNoMessage(200.millis)
      slow.queries shouldBe 1
      ids.request(1).expectNext("c")
      eventually(slow.queries should be > 1)
      ids.cancel()
    }

    "not ask again before a slow query has an answer" in {
      val answer = Promise[AsyncResultSet]()
      val slow   = new Table(answer.future)
      val ids    = slow.live.runWith(TestSink[String]()).request(10)
      ids.expectNoMessage(200.millis)
      slow.queries shouldBe 1
      answer.success(FakeDb.pages(rows("a")))
      ids.expectNext("a")
      ids.cancel()
    }

    "fail when a later query fails" in {
      @volatile var available = true
      val table               = new Table(if (available) pages(rows("a")) else Future.failed(NoReplicas))
      val ids                 = table.live.runWith(TestSink[String]()).request(10).expectNext("a")
      available = false
      ids.expectError(NoReplicas)
    }
  }
}
