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

import java.util.concurrent.TimeoutException

import scala.concurrent.{Future, Promise}

import com.datastax.oss.driver.api.core.DriverTimeoutException
import com.datastax.oss.driver.api.core.cql.AsyncResultSet
import com.datastax.oss.driver.api.core.servererrors.InvalidQueryException
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.cleanup.{Cleanup, CleanupSettings}
import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.reconciler.Reconciliation
import com.naturaltransformation.pekko.scylladb.session.FakeConnections

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.persistence.query.PersistenceQuery
import org.apache.pekko.testkit.{EventFilter, TestKit}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.{Eventually, ScalaFutures}
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

/** The tools and the read journal, without a database. The tests decide what the answers are. */
class ToolsSpec extends AnyWordSpec with Matchers with ScalaFutures with Eventually with BeforeAndAfterAll {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(20, Millis))

  private var systems = List.empty[ActorSystem]

  private def newSystem(overrides: String = ""): ActorSystem = {
    val system = ActorSystem(
      "ToolsSpec",
      ConfigFactory
        .parseString(overrides)
        .withFallback(ConfigFactory.parseString("""pekko.loggers = ["org.apache.pekko.testkit.TestEventListener"]"""))
        .withFallback(FakeConnections.config)
        .withFallback(ConfigFactory.load())
    )
    systems ::= system
    system
  }

  override protected def afterAll(): Unit = systems.foreach(TestKit.shutdownActorSystem(_))

  private def readJournal(system: ActorSystem): ScyllaReadJournal =
    PersistenceQuery(system).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)

  "rebuildAllPersistenceIds" must {
    "use the profiles of the reconciler section" in {
      val system = newSystem("""
        pekko.persistence.scylladb.reconciler { read-profile = slow-reads, write-profile = slow-writes }
      """)
      FakeConnections(system).answer = request =>
        Future.successful(
          if (request.statements.head.cql.startsWith("SELECT DISTINCT"))
            FakeDb.pages(List(FakeDb.row("persistence_id" -> "p-1")))
          else FakeDb.pages(Nil)
        )
      new Reconciliation(system).rebuildAllPersistenceIds().futureValue
      FakeConnections(system).all.flatMap(_.requests).map { request =>
        request.statements.head.cql.takeWhile(_ != ' ') -> request.profile.getOrElse("default")
      } shouldBe List("SELECT" -> "slow-reads", "INSERT" -> "slow-writes")
    }
  }

  "truncateTagView" must {
    // ScyllaDB does them one by one, and gives up when one has waited for a minute. When only the events are gone, and not
    // the progress, then no recovery writes them again.
    "truncate one table after the other, and the events last" in {
      val system   = newSystem()
      val progress = Promise[AsyncResultSet]()
      FakeConnections(system).answer = request =>
        if (request.statements.head.cql.contains("tag_write_progress")) progress.future
        else Future.successful(FakeDb.pages(Nil))
      def truncated = FakeConnections(system).all.flatMap(_.statements).map(_.cql)

      val result = new Reconciliation(system).truncateTagView()
      eventually(truncated should have size 2)
      result.isCompleted shouldBe false
      progress.success(FakeDb.pages(Nil))
      result.futureValue
      truncated shouldBe List(
        "TRUNCATE pekko.tag_scanning",
        "TRUNCATE pekko.tag_write_progress",
        "TRUNCATE pekko.tag_views"
      )
    }
  }

  "deleteTagViewForPersistenceIds" must {
    "go on after a query that has failed once, like the queries by tag do" in {
      val system = newSystem("""
        pekko.persistence.scylladb.events-by-tag {
          bucket-size = Day
          retries { attempts = 100, min-backoff = 10ms, max-backoff = 20ms }
        }
      """)
      @volatile var reads = 0
      FakeConnections(system).answer = request =>
        if (request.statements.head.cql.contains("tag_views")) {
          reads += 1
          if (reads == 100) Future.failed(new DriverTimeoutException("Query timed out after PT11S"))
          else Future.successful(FakeDb.pages(Nil))
        } else Future.successful(FakeDb.pages(Nil))
      new Reconciliation(system).deleteTagViewForPersistenceIds(Set("p"), "tag").futureValue
      reads should be > 100
    }
  }

  "initialize" must {
    "fail when the statements can't be prepared" in {
      val system  = newSystem("pekko.persistence.scylladb.events-by-tag.enabled = off")
      val queries = readJournal(system)
      queries.session.underlying().futureValue
      FakeConnections(system).all.foreach(
        _.failPrepare = Some(new InvalidQueryException(null, "unconfigured table messages"))
      )
      queries.initialize().failed.futureValue shouldBe an[InvalidQueryException]
    }
  }

  "A cleanup of several persistence ids" must {

    "log how far it has reached when it fails" in {
      implicit val system: ActorSystem = newSystem()
      FakeConnections(system).answer = request =>
        if (request.statements.head.values.headOption.contains("p-50"))
          Future.failed(new DriverTimeoutException("timeout"))
        else Future.successful(FakeDb.pages(Nil))
      val config = ConfigFactory
        .parseString("dry-run = off")
        .withFallback(system.settings.config.getConfig("pekko.persistence.scylladb.cleanup"))
      val message = "Cleanup deleteAllSnapshots failed for [p-50], after [49] of [99] persistenceId."
      EventFilter.error(message = message, occurrences = 1).intercept {
        new Cleanup(system, new CleanupSettings(config))
          .deleteAllSnapshots((1 to 99).map(nr => s"p-$nr"))
          .failed
          .futureValue
      }
    }
  }

  "The cleanup tool without a database" must {
    // With advanced.reconnect-on-init = true, as README recommends it, the session waits for the database.
    "give up after the operation-timeout" in {
      val system =
        newSystem("pekko.persistence.scylladb.cleanup { dry-run = off, operation-timeout = 100ms }")
      FakeConnections(system).ready = Future.never
      val cleanup = new Cleanup(system)
      List(
        cleanup.deleteAllEvents("p", neverUsePersistenceIdAgain = false),
        cleanup.deleteAllTaggedEvents("p"),
        cleanup.cleanupBeforeSnapshot("p", nrSnapshotsToKeep = 2)
      ).foreach(_.failed.futureValue shouldBe a[TimeoutException])
    }
  }

  "The read journal" must {
    "warn about a low eventual-consistency-delay" in {
      implicit val system: ActorSystem =
        newSystem("pekko.persistence.scylladb.events-by-tag.eventual-consistency-delay = 500ms")
      EventFilter
        .warning(pattern = "(?i).*eventual.consistency.*", occurrences = 1)
        .intercept(readJournal(system))
    }
  }

  "The settings of the cleanup tool" must {
    // Otherwise a cleanup would fail after it has deleted the first persistence id.
    "reject 0 for log-progress-every" in {
      val config = ConfigFactory.load().getConfig("pekko.persistence.scylladb.cleanup")
      val wrong  = ConfigFactory.parseString("log-progress-every = 0").withFallback(config)
      an[IllegalArgumentException] should be thrownBy new CleanupSettings(wrong)
    }
  }
}
