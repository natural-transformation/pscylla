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

package com.naturaltransformation.pekko.scylladb.schema

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future, Promise}

import com.datastax.oss.driver.api.core.DriverTimeoutException
import com.datastax.oss.driver.api.core.cql.AsyncResultSet
import com.datastax.oss.driver.api.core.servererrors.{InvalidQueryException, UnauthorizedException}
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.session.FakeCqlSession
import com.naturaltransformation.pekko.scylladb.{FakeDb, TestSettings}

import org.apache.pekko.Done
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.{EventFilter, TestKit}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

class SchemaCreationSpec
    extends TestKit(
      ActorSystem(
        "SchemaCreationSpec",
        ConfigFactory
          .parseString("""pekko.loggers = ["org.apache.pekko.testkit.TestEventListener"]""")
          .withFallback(ConfigFactory.load())
      )
    )
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {

  // Everything runs on the thread of the test. So all requests have been sent when `create` returns.
  private implicit val ec: ExecutionContext = ExecutionContext.parasitic

  override protected def afterAll(): Unit = shutdown(system)

  private def create(driver: FakeCqlSession, overrides: String): Future[Done] =
    SchemaCreation.createAll(TestSettings(overrides), system.log)(driver.session)

  private def isDone(result: Future[Done]): Boolean = result.value.exists(_.isSuccess)

  /** What has been created, e.g. `TABLE pekko.messages`. */
  private def created(driver: FakeCqlSession): List[String] =
    driver.statements.map(
      _.cql.linesIterator.next().replace("CREATE ", "").replace("IF NOT EXISTS ", "").stripSuffix(" (")
    )

  private val everything = """
    journal { keyspace-autocreate = on, tables-autocreate = on }
    snapshot { keyspace-autocreate = on, tables-autocreate = on }
  """

  private val journalTables = List(
    "TABLE pekko.messages",
    "TABLE pekko.metadata",
    "TABLE pekko.all_persistence_ids",
    "TABLE pekko.tag_views",
    "TABLE pekko.tag_write_progress",
    "TABLE pekko.tag_scanning"
  )

  private val snapshotSchema = List("KEYSPACE pekko_snapshot", "TABLE pekko_snapshot.snapshots")

  "The schema" must {

    "not be created by default" in {
      val driver = new FakeCqlSession()
      isDone(create(driver, "")) shouldBe true
      driver.requests shouldBe Nil
    }

    "be created with every keyspace before its tables" in {
      val driver = new FakeCqlSession()
      isDone(create(driver, everything)) shouldBe true
      created(driver) shouldBe List("KEYSPACE pekko") ::: journalTables ::: snapshotSchema
    }

    "be created without keyspaces when only the tables are wanted" in {
      val driver = new FakeCqlSession()
      create(driver, "journal.tables-autocreate = on, snapshot.tables-autocreate = on")
      created(driver) shouldBe journalTables ::: List("TABLE pekko_snapshot.snapshots")
    }

    "not have the tables of features that are switched off" in {
      val driver = new FakeCqlSession()
      create(
        driver,
        "events-by-tag.enabled = off, journal { tables-autocreate = on, support-all-persistence-ids = off }"
      )
      created(driver) shouldBe List("TABLE pekko.messages", "TABLE pekko.metadata")
    }

    "be created one statement after the other, because concurrent changes can conflict" in {
      val running = mutable.Queue.empty[Promise[AsyncResultSet]]
      val driver  = new FakeCqlSession({ _ => running.enqueue(Promise[AsyncResultSet]()); running.last.future })
      val result  = create(driver, everything)
      (1 to 9).foreach { count =>
        driver.requests should have size count
        running should have size 1
        // The driver would read its schema metadata again after every statement.
        driver.schemaMetadataEnabled shouldBe Some(false)
        isDone(result) shouldBe false
        running.dequeue().success(FakeDb.pages(Nil))
      }
      isDone(result) shouldBe true
      driver.schemaMetadataEnabled shouldBe None
    }

    // A busy server answers the first CREATE KEYSPACE too late, so it is sent again. The second one is answered at once,
    // because the keyspace exists by then. But other shards don't know it yet.
    "be created when the server doesn't know the new keyspace at once" in {
      val requests = new AtomicInteger
      val driver   = new FakeCqlSession({ _ =>
        requests.incrementAndGet() match {
          case 1 => Future.failed(new DriverTimeoutException("Query timed out after PT2S"))
          case 3 => Future.failed(new InvalidQueryException(null, "Can't find a keyspace pekko"))
          case _ => Future.successful(FakeDb.pages(Nil))
        }
      })
      Await.result(create(driver, "journal { keyspace-autocreate = on, tables-autocreate = on }"), 30.seconds)
      created(driver).take(2) shouldBe List.fill(2)(created(driver).head)
      created(driver).drop(2) shouldBe journalTables.head +: journalTables
    }

    "not make the session fail when it can't be created, because it may exist already" in {
      val failure = new UnauthorizedException(null, "User has no CREATE permission")
      val driver  = new FakeCqlSession(request =>
        if (request.statements.exists(_.cql.contains("KEYSPACE IF NOT EXISTS pekko\n"))) Future.failed(failure)
        else Future.successful(FakeDb.pages(Nil))
      )
      EventFilter
        .warning(pattern = "Failed to create journal keyspace and tables: .*no CREATE permission", occurrences = 1)
        .intercept(isDone(create(driver, everything)) shouldBe true)
      // The snapshot store doesn't depend on the journal.
      created(driver) shouldBe List("KEYSPACE pekko") ::: snapshotSchema
      driver.schemaMetadataEnabled shouldBe None
    }
  }
}
