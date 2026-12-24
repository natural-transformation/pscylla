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

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, SimpleStatement}

import com.naturaltransformation.pekko.scylladb.FakeDb

import org.apache.pekko.Done
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.testkit.TestKit

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike

class ScyllaSessionSpec
    extends TestKit(ActorSystem("ScyllaSessionSpec"))
    with AnyWordSpecLike
    with Matchers
    with ScalaFutures
    with BeforeAndAfterAll {

  import system.dispatcher

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(20, Millis))

  override protected def afterAll(): Unit = shutdown(system)

  private val failure = new RuntimeException("no host is available")

  /** Opens connections, and counts them. The first attempt gets the first result, and so on. */
  private class Connector(results: Future[CqlSession]*) extends (() => Future[CqlSession]) {
    private val attempts                     = new AtomicInteger
    def count: Int                           = attempts.get
    override def apply(): Future[CqlSession] = results(attempts.getAndIncrement())
  }

  private def connected(driver: FakeCqlSession): ScyllaSession =
    new ScyllaSession(new Connector(Future.successful(driver.session)))

  private def result(pages: Seq[Int]*): AsyncResultSet = {
    val rows = pages.map(_.map(nr => FakeDb.row("nr" -> nr)))
    FakeDb.pages(rows.head, rows.tail: _*)
  }

  /** Answers every request with these pages. */
  private def answering(pages: Seq[Int]*): FakeCqlSession =
    new FakeCqlSession(_ => Future.successful(result(pages: _*)))

  "The connection" must {

    "be opened on first use, and then be kept" in {
      val driver  = new FakeCqlSession()
      val connect = new Connector(Future.successful(driver.session))
      val session = new ScyllaSession(connect)
      connect.count shouldBe 0
      session.executeDDL("CREATE TABLE a").futureValue shouldBe Done
      session.executeDDL("CREATE TABLE b").futureValue shouldBe Done
      session.underlying().futureValue should be theSameInstanceAs driver.session
      connect.count shouldBe 1
      driver.statements.map(_.cql) shouldBe List("CREATE TABLE a", "CREATE TABLE b")
    }

    "be shared by callers that come while it is being opened" in {
      val driver  = new FakeCqlSession()
      val opening = Promise[CqlSession]()
      val connect = new Connector(opening.future)
      val session = new ScyllaSession(connect)
      // Future(...) makes sure that they come from several threads.
      val callers = Future.traverse((1 to 50).toList)(_ => Future(session.underlying()))
      val results = callers.futureValue
      results.exists(_.isCompleted) shouldBe false
      opening.success(driver.session)
      Future.sequence(results).futureValue.distinct should have size 1
      connect.count shouldBe 1
    }

    "be tried again after a failure" in {
      val driver  = new FakeCqlSession()
      val connect = new Connector(Future.failed(failure), Future.failed(failure), Future.successful(driver.session))
      val session = new ScyllaSession(connect)
      session.executeDDL("CREATE TABLE a").failed.futureValue shouldBe failure
      session.selectOne(SimpleStatement.newInstance("SELECT a")).failed.futureValue shouldBe failure
      session.executeDDL("CREATE TABLE b").futureValue shouldBe Done
      connect.count shouldBe 3
      driver.statements.map(_.cql) shouldBe List("CREATE TABLE b")
    }

    "be kept when a statement fails" in {
      val driver  = new FakeCqlSession(_ => Future.failed(failure))
      val connect = new Connector(Future.successful(driver.session))
      val session = new ScyllaSession(connect)
      session.executeDDL("CREATE TABLE a").failed.futureValue shouldBe failure
      session.executeWrite("INSERT a").failed.futureValue shouldBe failure
      connect.count shouldBe 1
      driver.timesClosed shouldBe 0
    }
  }

  "Closing a session" must {

    "close the connection" in {
      val driver  = new FakeCqlSession()
      val session = connected(driver)
      session.underlying().futureValue
      session.close(ExecutionContext.global).futureValue shouldBe Done
      driver.timesClosed shouldBe 1
    }

    "not open a connection when there is none" in {
      val connect = new Connector()
      new ScyllaSession(connect).close(ExecutionContext.global).futureValue shouldBe Done
      connect.count shouldBe 0
    }

    "close a connection that is still being opened" in {
      val driver  = new FakeCqlSession()
      val opening = Promise[CqlSession]()
      val session = new ScyllaSession(new Connector(opening.future))
      session.underlying()
      val closed = session.close(ExecutionContext.global)
      closed.isCompleted shouldBe false
      opening.success(driver.session)
      closed.futureValue shouldBe Done
      driver.timesClosed shouldBe 1
    }

    "work when the connection can't be opened" in {
      val opening = Promise[CqlSession]()
      val session = new ScyllaSession(new Connector(opening.future))
      session.underlying()
      val closed = session.close(ExecutionContext.global)
      opening.failure(failure)
      closed.futureValue shouldBe Done
    }
  }

  "Selecting rows" must {

    "find the first row after empty pages" in {
      val session = connected(answering(Nil, Nil, List(3, 4)))
      session.selectOne(SimpleStatement.newInstance("SELECT nr")).futureValue.map(_.getInt("nr")) shouldBe Some(3)
      session.selectOne("SELECT nr").futureValue.map(_.getInt("nr")) shouldBe Some(3)
    }

    "find no row when all pages are empty" in {
      connected(answering(Nil, Nil)).selectOne("SELECT nr").futureValue shouldBe None
    }

    "read all pages, also after empty ones" in {
      val session   = connected(answering(Nil, List(1, 2), Nil, List(3)))
      val statement = SimpleStatement.newInstance("SELECT nr")
      session.selectAll(statement).futureValue.map(_.getInt("nr")) shouldBe List(1, 2, 3)
      session.selectAll("SELECT nr").futureValue.map(_.getInt("nr")) shouldBe List(1, 2, 3)
      session.select(statement).map(_.getInt("nr")).runWith(Sink.seq).futureValue shouldBe List(1, 2, 3)
      session.select("SELECT nr").map(_.getInt("nr")).runWith(Sink.seq).futureValue shouldBe List(1, 2, 3)
    }

    "send the query when the stream runs, and not before" in {
      val driver = answering(List(1))
      val source = connected(driver).select("SELECT nr WHERE a = ?", "x")
      driver.requests shouldBe Nil
      driver.prepared shouldBe Nil
      source.runWith(Sink.ignore).futureValue
      driver.statements.map(_.values) shouldBe List(List("x"))
    }

    "fail when a later page can't be read" in {
      val rows    = List(FakeDb.row("nr" -> 1))
      val session = connected(new FakeCqlSession(_ => Future.successful(FakeDb.failingAfter(rows, failure))))
      session.selectAll("SELECT nr").failed.futureValue shouldBe failure
      session.selectOne("SELECT nr").futureValue.map(_.getInt("nr")) shouldBe Some(1)
    }
  }

  "A statement with values" must {

    "be prepared, and get the values in order" in {
      val driver  = new FakeCqlSession()
      val session = connected(driver)
      session.executeWrite("INSERT a, b", "x", Long.box(1)).futureValue shouldBe Done
      session.selectOne("SELECT WHERE a = ? AND b = ?", "y", Long.box(2)).futureValue
      driver.prepared shouldBe List("INSERT a, b", "SELECT WHERE a = ? AND b = ?")
      driver.statements shouldBe List(
        FakeStatement("INSERT a, b", List("x", 1L)),
        FakeStatement("SELECT WHERE a = ? AND b = ?", List("y", 2L))
      )
    }

    "be prepared only once with prepareOnce, unless that fails" in {
      val driver   = new FakeCqlSession()
      val prepared = connected(driver).prepareOnce("SELECT a")
      driver.prepared shouldBe Nil

      driver.failPrepare = Some(failure)
      prepared.futureResult().failed.futureValue shouldBe failure
      driver.failPrepare = None

      val statement = prepared.futureResult().futureValue
      prepared.futureResult().futureValue should be theSameInstanceAs statement
      driver.prepared shouldBe List("SELECT a", "SELECT a")
    }
  }

  "The Java API" must {
    "give the same results with Java types" in {
      val driver  = answering(Nil, List(1), List(2))
      val session = new javadsl.ScyllaSession(connected(driver))
      session.executeDDL("CREATE TABLE a").asScala.futureValue shouldBe Done
      session.executeWrite("INSERT a", "x").asScala.futureValue shouldBe Done
      session.selectOne("SELECT nr").asScala.futureValue.get.getInt("nr") shouldBe 1
      session.selectAll("SELECT nr").asScala.futureValue.asScala.map(_.getInt("nr")) shouldBe List(1, 2)
      session.select("SELECT nr").asScala.map(_.getInt("nr")).runWith(Sink.seq).futureValue shouldBe List(1, 2)
      session.underlying().asScala.futureValue should be theSameInstanceAs driver.session

      val nothing = new javadsl.ScyllaSession(connected(answering(Nil)))
      nothing.selectOne("SELECT nr").asScala.futureValue.isPresent shouldBe false
    }
  }
}
