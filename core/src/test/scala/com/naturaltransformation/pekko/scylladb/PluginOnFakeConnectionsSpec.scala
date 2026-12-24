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

import java.nio.ByteBuffer
import java.time.format.DateTimeFormatter
import java.time.{LocalDateTime, ZoneOffset}
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._
import scala.concurrent.{Await, Future, Promise}

import com.datastax.oss.driver.api.core.config.DefaultDriverOption
import com.datastax.oss.driver.api.core.cql.AsyncResultSet
import com.datastax.oss.driver.api.core.uuid.Uuids
import com.typesafe.config.{Config, ConfigFactory}

import com.naturaltransformation.pekko.scylladb.journal._
import com.naturaltransformation.pekko.scylladb.query._
import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.session._

import org.apache.pekko.Done
import org.apache.pekko.actor._
import org.apache.pekko.persistence._
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.{NoOffset, PersistenceQuery, TimeBasedUUID}
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.stream.testkit.scaladsl.TestSink
import org.apache.pekko.testkit.{TestActors, TestKit, TestProbe}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

object PluginOnFakeConnectionsSpec {

  private val firstBucket =
    DateTimeFormatter.ofPattern("yyyyMMdd'T'HH:mm").format(LocalDateTime.now(ZoneOffset.UTC).minusHours(1))

  val config: Config = ConfigFactory
    .parseString(s"""
      pekko.loglevel = OFF
      pekko.test.single-expect-default = 20s
      pekko.persistence {
        journal.plugin = "pekko.persistence.scylladb.journal"
        snapshot-store.plugin = "pekko.persistence.scylladb.snapshot"
        scylladb {
          read-profile = journal-read
          write-profile = journal-write
          query.read-profile = query-read
          snapshot { read-profile = snapshot-read, write-profile = snapshot-write }
          events-by-tag {
            scanning-flush-interval = 100ms
            first-time-bucket = "$firstBucket"
            eventual-consistency-delay = 100ms
          }
        }
      }
    """)
    .withFallback(FakeConnections.config)
    .withFallback(ConfigFactory.load())

  /** Does everything that needs the database. */
  class Entity(override val persistenceId: String, observer: ActorRef) extends PersistentActor {
    override def receiveRecover: Receive = {
      case RecoveryCompleted => observer ! "recovered"
      case event             => observer ! event
    }
    override def receiveCommand: Receive = {
      case "persist"              => persist(Tagged("event", Set("tag")))(_ => observer ! "persisted")
      case "snapshot"             => saveSnapshot("state")
      case "delete events"        => deleteMessages(lastSequenceNr)
      case "delete snapshot"      => deleteSnapshot(lastSequenceNr)
      case "delete snapshots"     => deleteSnapshots(SnapshotSelectionCriteria(maxTimestamp = 5))
      case "delete all snapshots" => deleteSnapshots(SnapshotSelectionCriteria.Latest)
      case answer                 => observer ! answer.getClass.getSimpleName
    }
  }
}

/** The whole plugin without a database. The tests see every request, and decide about the answers. */
class PluginOnFakeConnectionsSpec extends AnyWordSpec with Matchers with Eventually with BeforeAndAfterAll {
  import PluginOnFakeConnectionsSpec._

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(20, Seconds), interval = Span(20, Millis))

  private var systems = List.empty[ActorSystem]

  private def newSystem(overrides: String = ""): ActorSystem = {
    val system = ActorSystem("PluginOnFakeConnectionsSpec", ConfigFactory.parseString(overrides).withFallback(config))
    systems ::= system
    system
  }

  override protected def afterAll(): Unit = systems.foreach(TestKit.shutdownActorSystem(_))

  private def requests(system: ActorSystem): List[FakeRequest] = FakeConnections(system).all.flatMap(_.requests)

  /** The profiles that the statements have used, by the kind of statement and the table. */
  private def profiles(of: List[FakeRequest]): Map[String, Set[Option[String]]] =
    of.groupMap { request =>
      val words = request.statements.head.cql.split("\\s+")
      val table = words.find(word => word.contains("pekko.") || word.contains("pekko_snapshot."))
      s"${words.head} ${table.getOrElse("?").stripSuffix("(")}"
    }(_.profile).view.mapValues(_.toSet).toMap

  /** The database has one event of the persistence id "old". */
  private def withOneEvent(statements: JournalStatements)(request: FakeRequest): Future[AsyncResultSet] = {
    val statement = request.statements.head
    val rows      = (statement.cql, statement.values) match {
      case (cql, List("old", 0L, floor: Long)) if cql == statements.selectHighestSequenceNrGreaterThan && floor < 1 =>
        List(FakeDb.row("sequence_nr" -> 1L))
      case (cql, List("old", 0L, from: Long, _)) if cql == statements.selectMessages && from <= 1 =>
        List(
          FakeDb.row(
            "persistence_id" -> "old",
            "partition_nr"   -> 0L,
            "sequence_nr"    -> 1L,
            "timestamp"      -> Uuids.timeBased(),
            "event"          -> ByteBuffer.wrap("stored".getBytes("UTF-8")),
            "ser_id"         -> 20,
            "ser_manifest"   -> "",
            "event_manifest" -> "",
            "writer_uuid"    -> "w"
          )
        )
      case _ => Nil
    }
    Future.successful(FakeDb.pages(rows))
  }

  "Every statement of a persistent actor" must {
    "have the profile that is configured for it, because that decides about the consistency" in {
      implicit val system: ActorSystem = newSystem()
      FakeConnections(system).answer = withOneEvent(new JournalStatements(PluginSettings(system)))
      val observer = TestProbe()
      val entity   = system.actorOf(Props(new Entity("old", observer.ref)))
      observer.expectMsg("stored")
      observer.expectMsg("recovered")
      List(
        "persist"              -> "persisted",
        "snapshot"             -> "SaveSnapshotSuccess",
        "delete events"        -> "DeleteMessagesSuccess",
        "delete snapshot"      -> "DeleteSnapshotSuccess",
        "delete snapshots"     -> "DeleteSnapshotsSuccess",
        "delete all snapshots" -> "DeleteSnapshotsSuccess"
      ).foreach { case (command, answer) =>
        entity ! command
        observer.expectMsg(answer)
      }
      eventually(profiles(requests(system)).keySet should contain("INSERT pekko.tag_scanning"))

      val wrong = profiles(requests(system)).filterNot { case (statement, used) =>
        val area = if (statement.contains("pekko_snapshot.")) "snapshot" else "journal"
        used == Set(Some(s"$area-${if (statement.startsWith("SELECT")) "read" else "write"}"))
      }
      withClue(profiles(requests(system)).mkString("\n", "\n", "\n"))(wrong shouldBe empty)
    }
  }

  "Every query" must {
    "have the profile that is configured for queries" in {
      implicit val system: ActorSystem = newSystem()
      FakeConnections(system).answer = withOneEvent(new JournalStatements(PluginSettings(system)))
      val queries = PersistenceQuery(system).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)
      Await.result(queries.currentEventsByPersistenceId("old", 0, 10).runWith(Sink.seq), 20.seconds) should have size 1
      Await.result(queries.currentPersistenceIds().runWith(Sink.seq), 20.seconds)
      Await.result(queries.currentEventsByTag("tag", NoOffset).runWith(Sink.seq), 20.seconds)
      Await.result(
        queries.currentEventsByTag("tag", TimeBasedUUID(Uuids.timeBased())).runWith(Sink.seq),
        20.seconds
      )
      val used = profiles(requests(system))
      used.keySet should have size 4
      withClue(used)(used.values.toSet shouldBe Set(Set(Some("query-read"))))
    }
  }

  "A recovery" must {
    // Without this it would go on without a snapshot, or with an older one. Events may have been deleted since.
    "look for the last snapshot again when the one that it has found is gone" in {
      implicit val system: ActorSystem = newSystem()
      val loaded                       = new AtomicInteger
      FakeConnections(system).answer = { request =>
        val statement = request.statements.head
        val rows      = statement.values match {
          case _ if !statement.cql.contains("pekko_snapshot.") => Nil
          case List("p", _, _, _)                              => // the metadata
            val last = if (loaded.get == 0) 10L else 12L
            List(last, 5L).map(nr => FakeDb.row("persistence_id" -> "p", "sequence_nr" -> nr, "timestamp" -> nr))
          case List("p", nr: Long) if statement.cql.startsWith("SELECT") =>
            loaded.incrementAndGet()
            val state = ByteBuffer.wrap("state".getBytes("UTF-8"))
            if (nr == 10L) Nil
            else List(FakeDb.row("snapshot_data" -> state, "ser_id" -> 20, "ser_manifest" -> ""))
          case _ => Nil
        }
        Future.successful(FakeDb.pages(rows))
      }
      val observer = TestProbe()
      system.actorOf(Props(new Entity("p", observer.ref)))
      observer.expectMsgType[SnapshotOffer].metadata.sequenceNr shouldBe 12L
      observer.expectMsg("recovered")
    }
  }

  "The journal" must {
    "stop after an unexpected error, to prevent any data corruption" in {
      implicit val system: ActorSystem = newSystem()
      val observer                     = TestProbe()
      val entity                       = system.actorOf(Props(new Entity("p", observer.ref)))
      observer.expectMsg("recovered")
      val probe = TestProbe()
      system.actorSelection("/system/pekko.persistence.scylladb.journal").tell(Identify("journal"), probe.ref)
      val journal = probe.expectMsgType[ActorIdentity].ref.get
      probe.watch(journal)
      // An event is never null. So this makes the tag writers throw an exception that nobody expects.
      system.actorSelection("/system/pekko.persistence.scylladb.journal/tagWriters") !
        TagWriters.WriteEvents(List(null), checkActor = false)
      eventually(JournalStatus(system).hasStopped("pekko.persistence.scylladb") shouldBe true)
      probe.expectTerminated(journal)
    }
  }

  "A delete" must {
    "not flood the database when there are many partitions" in {
      implicit val system: ActorSystem = newSystem()
      import system.dispatcher
      val settings        = PluginSettings(system)
      val statements      = new JournalStatements(settings)
      val (running, most) = (new AtomicInteger, new AtomicInteger)
      val driver          = new FakeCqlSession({ request =>
        if (request.statements.head.cql == statements.deleteMessages) {
          most.accumulateAndGet(running.incrementAndGet(), math.max(_, _))
          org.apache.pekko.pattern.after(5.millis, system.scheduler) {
            running.decrementAndGet()
            Future.successful(FakeDb.pages(Nil))
          }
        } else Future.successful(FakeDb.pages(Nil))
      })
      val session     = new ScyllaSession(() => Future.successful(driver.session))
      val journal     = settings.journalSettings
      val sequenceNrs = new SequenceNrs(session, statements, journal, "r")
      val deletion    = new EventDeletion(session, statements, journal, sequenceNrs, system.log)
      Await.result(deletion.deleteTo("p", 200L * journal.targetPartitionSize), 20.seconds)
      most.get should (be > 1 and be <= 10)
    }
  }
}
