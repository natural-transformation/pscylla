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

package com.naturaltransformation.pekko.scylladb.session

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CompletableFuture, CompletionStage}

import scala.concurrent.duration._
import scala.concurrent.{Await, Future}

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, ColumnDefinitions, ExecutionInfo, Row}

import com.naturaltransformation.pekko.scylladb.FakeDb

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.stream.testkit.scaladsl.TestSink
import org.apache.pekko.testkit.TestKit

import org.scalacheck.Gen
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

class PagesSpec
    extends TestKit(ActorSystem("PagesSpec"))
    with AnyWordSpecLike
    with Matchers
    with ScalaCheckPropertyChecks
    with BeforeAndAfterAll {

  import system.dispatcher

  override protected def afterAll(): Unit = shutdown(system)

  private val timeout = 30.seconds
  private val failure = new RuntimeException("page can't be fetched")

  private def rows(numbers: Seq[Int]): Seq[Row] = numbers.map(nr => FakeDb.row("nr" -> nr))

  private def result(first: Seq[Int], others: Seq[Int]*): AsyncResultSet =
    FakeDb.pages(rows(first), others.map(rows): _*)

  private def firstNr(result: AsyncResultSet): Option[Int] =
    Await.result(Pages.firstRow(result), timeout).map(_.getInt("nr"))

  private def allNrs(first: () => Future[AsyncResultSet]): Seq[Int] =
    Await.result(Pages.rows(first).map(_.getInt("nr")).runWith(Sink.seq), timeout)

  /** Pages with any number of rows. Every third one is empty, on average, also the first and the last ones. */
  private val anyPages: Gen[List[List[Int]]] = {
    val page = Gen.frequency(1 -> Gen.const(Nil), 2 -> Gen.choose(0, 4).flatMap(Gen.listOfN(_, Gen.choose(1, 1000))))
    Gen.choose(1, 8).flatMap(Gen.listOfN(_, page))
  }

  /** The rows of `page`, followed by the page that `next` fetches. */
  private class FollowedBy(page: AsyncResultSet, next: () => CompletionStage[AsyncResultSet]) extends AsyncResultSet {
    override def hasMorePages: Boolean                            = true
    override def fetchNextPage(): CompletionStage[AsyncResultSet] = next()
    override def remaining(): Int                                 = page.remaining()
    override def currentPage(): java.lang.Iterable[Row]           = page.currentPage()
    override def wasApplied(): Boolean                            = page.wasApplied()
    override def getColumnDefinitions: ColumnDefinitions          = page.getColumnDefinitions
    override def getExecutionInfo: ExecutionInfo                  = page.getExecutionInfo
  }

  "A result" must {

    "be exhausted when there are no rows left, and no page follows" in {
      Pages.isExhausted(result(Nil)) shouldBe true
      Pages.isExhausted(result(List(1))) shouldBe false
      // The end of a page is not the end of the result, also not when the page is empty.
      Pages.isExhausted(result(Nil, Nil)) shouldBe false
      Pages.isExhausted(result(Nil, List(1))) shouldBe false
    }

    "be exhausted after its last row has been read" in {
      val rs = result(List(1, 2))
      rs.one()
      Pages.isExhausted(rs) shouldBe false
      rs.one()
      Pages.isExhausted(rs) shouldBe true
    }
  }

  "The first row" must {

    "be found on whatever page it is" in {
      forAll(anyPages) { pages =>
        firstNr(result(pages.head, pages.tail: _*)) shouldBe pages.flatten.headOption
      }
    }

    "be found after very many empty pages" in {
      // A partition with many tombstones looks like this.
      firstNr(result(Nil, List.fill(20000)(Nil) :+ List(7): _*)) shouldBe Some(7)
    }

    "be found without fetching pages that are not needed" in {
      val rs = new FollowedBy(result(List(1)), () => fail("The next page is not needed."))
      firstNr(rs) shouldBe Some(1)
    }

    "not be reported as missing when a page can't be fetched" in {
      val rs = new FollowedBy(result(Nil), () => CompletableFuture.completedFuture(FakeDb.failingAfter(Nil, failure)))
      Await.result(Pages.firstRow(rs).failed, timeout) shouldBe failure
    }
  }

  "The rows of all pages" must {

    "be emitted in order" in {
      forAll(anyPages) { pages =>
        allNrs(() => Future.successful(result(pages.head, pages.tail: _*))) shouldBe pages.flatten
      }
    }

    "be emitted again when the stream runs again" in {
      val queries = new AtomicInteger
      val source  = Pages.rows { () =>
        queries.incrementAndGet()
        Future.successful(result(List(1), List(2)))
      }
      List.fill(2)(Await.result(source.map(_.getInt("nr")).runWith(Sink.seq), timeout)) shouldBe List.fill(2)(
        List(1, 2)
      )
      queries.get shouldBe 2
    }

    "be emitted until a page can't be fetched" in {
      val rs =
        new FollowedBy(
          result(List(1, 2)),
          () => CompletableFuture.completedFuture(FakeDb.failingAfter(rows(List(3)), failure))
        )
      val probe = Pages.rows(() => Future.successful(rs)).map(_.getInt("nr")).runWith(TestSink[Int]())
      probe.request(10).expectNext(1, 2, 3).expectError() shouldBe failure
    }

    "not be reported as empty when the first page can't be fetched" in {
      val probe = Pages.rows(() => Future.failed(failure)).runWith(TestSink[Row]())
      probe.request(1).expectError() shouldBe failure
    }

    "only be fetched when downstream asks for them" in {
      val fetched = new AtomicInteger

      def countedPage(nr: Int): AsyncResultSet = {
        fetched.incrementAndGet()
        new FollowedBy(result(List(nr, nr)), () => CompletableFuture.completedFuture(countedPage(nr + 1)))
      }

      val probe =
        Pages.rows(() => Future.successful(countedPage(1))).map(_.getInt("nr")).runWith(TestSink[Int]())
      probe.ensureSubscription().expectNoMessage(200.millis)
      fetched.get shouldBe 0

      probe.request(2).expectNext(1, 1)
      probe.expectNoMessage(200.millis)
      fetched.get shouldBe 1

      probe.request(1).expectNext(2)
      probe.expectNoMessage(200.millis)
      fetched.get shouldBe 2
      probe.cancel()
    }
  }
}
