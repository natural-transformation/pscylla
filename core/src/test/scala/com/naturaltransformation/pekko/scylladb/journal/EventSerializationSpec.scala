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

package com.naturaltransformation.pekko.scylladb.journal

import java.util.UUID

import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

import com.datastax.oss.driver.api.core.cql.Row
import com.datastax.oss.driver.api.core.uuid.Uuids
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.serialization.TestSerializers
import com.naturaltransformation.pekko.scylladb.serialization.TestSerializers._
import com.naturaltransformation.pekko.scylladb.session.{FakeCqlSession, ScyllaSession}
import com.naturaltransformation.pekko.scylladb.{FakeDb, Hour, PluginSettings, PropertyChecks, TestSettings}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.TimeBasedUUID
import org.apache.pekko.persistence.{PersistentRepr, SerializedEvent}
import org.apache.pekko.testkit.TestKit

import org.scalacheck.Gen
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

/**
 * Writes events with the statements of the journal, and reads the resulting rows. So this also notices when a column is
 * written with another name than it is read.
 */
class EventSerializationSpec
    extends TestKit(
      ActorSystem("EventSerializationSpec", TestSerializers.config.withFallback(ConfigFactory.load()))
    )
    with AnyWordSpecLike
    with Matchers
    with PropertyChecks
    with BeforeAndAfterAll {

  private implicit val ec: ExecutionContext = system.dispatcher

  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 300)

  override protected def afterAll(): Unit = shutdown(system)

  private val settings: PluginSettings = TestSettings()
  private val statements               = new JournalStatements(settings)
  private val events                   = new EventSerialization(system, Hour, async = false)

  private def await[T](future: Future[T]): T = Await.result(future, 30.seconds)

  /** The row that this writes. */
  private def rowOf(write: ScyllaSession => Future[Any]): Row = {
    val driver = new FakeCqlSession()
    await(write(new ScyllaSession(() => Future.successful(driver.session))))
    val columns = driver.statements.map(_.columns).filter(_.nonEmpty)
    columns should have size 1
    FakeDb.row(columns.head.toSeq: _*)
  }

  /** The row in the messages table. */
  private def messagesRow(event: Serialized): Row =
    rowOf(new EventWriter(_, statements, settings.journalSettings).write(List(SerializedAtomicWrite(List(event)))))

  /** The row in the tag_views table. */
  private def tagViewsRow(event: Serialized): Row =
    rowOf { session =>
      new TagTables(system, session, statements, settings.eventsByTagSettings, "write", "read")
        .writeEvents("tag", List(NumberedEvent(event, 1)))
    }

  private def repr(payload: Any, sequenceNr: Long = 1): PersistentRepr =
    PersistentRepr(payload, sequenceNr, "p-1", manifest = "adapter", writerUuid = "writer")

  private val anyRepr: Gen[PersistentRepr] = {
    val text    = Gen.asciiPrintableStr
    val payload = Gen.oneOf(text, text.map(Versioned(_)), text.map(Encrypted(_)), text.map(ByClass(_)))
    for {
      payload    <- payload
      sequenceNr <- Gen.oneOf(Gen.const(1L), Gen.choose(1L, Long.MaxValue))
      pid        <- text
      manifest   <- text
      writerUuid <- Gen.uuid.map(_.toString)
      metadata   <- Gen.option(Gen.oneOf(text, text.map(Versioned(_))))
      event       = PersistentRepr(payload, sequenceNr, pid, manifest, writerUuid = writerUuid)
    } yield metadata.fold(event)(event.withMetadata)
  }

  private val anyTags: Gen[Set[String]] =
    Gen.choose(0, 4).flatMap(Gen.listOfN(_, Gen.asciiPrintableStr)).map(_.toSet)

  "An event" must {

    "be the same after it has been written and read" in {
      forAll(anyRepr, anyTags) { (event, tags) =>
        val offset     = Uuids.timeBased()
        val serialized = await(events.serialize(event.withPayload(Tagged(event.payload, tags)), offset))
        val row        = messagesRow(serialized)

        val read = await(events.taggedPersistentRepr(row))
        read shouldBe TaggedPersistentRepr(event, tags, offset)
        read.pr.metadata shouldBe event.metadata // this is not a part of `equals`

        // Tools that copy events don't deserialize them.
        events.raw(row) shouldBe serialized
      }
    }

    "be the same after it has been written to the view of a tag" in {
      forAll(anyRepr) { event =>
        val offset       = Uuids.timeBased()
        val row          = tagViewsRow(await(events.serialize(event, offset)))
        val (read, time) = await(events.persistentReprAndOffset(row))
        read shouldBe event
        read.metadata shouldBe event.metadata
        time shouldBe TimeBasedUUID(offset)
      }
    }

    "have no tags when it was not tagged" in {
      val serialized = await(events.serialize(repr("a"), Uuids.timeBased()))
      serialized.tags shouldBe Set.empty
      await(events.taggedPersistentRepr(messagesRow(serialized))).tags shouldBe Set.empty
    }

    "be in the time bucket of its offset" in {
      val offset = UUID.fromString("5bc52a80-6c1c-11ec-8d3d-0242ac130003")
      await(events.serialize(repr("a"), offset)).timeBucket shouldBe TimeBucket(Uuids.unixTimestamp(offset), Hour)
    }

    "be stored as it is when it has been serialized before, also with tags" in {
      val event      = new SerializedEvent("a".getBytes("UTF-8"), VersionedId, "v1")
      val serialized = await(events.serialize(repr(Tagged(event, Set("t"))), Uuids.timeBased()))
      serialized.tags shouldBe Set("t")
      await(events.persistentRepr(messagesRow(serialized))).payload shouldBe Versioned("old a")
    }

    "be read without metadata when that can't be read" in {
      val event = repr(Versioned("a")).withMetadata(Unreadable("b"))
      val read  = await(events.persistentRepr(messagesRow(await(events.serialize(event, Uuids.timeBased())))))
      read shouldBe repr(Versioned("a"))
      read.metadata shouldBe None
    }

    "fail when it can't be read, because skipping it would give a wrong state" in {
      val row = messagesRow(await(events.serialize(repr(Tagged(Unreadable("a"), Set("t"))), Uuids.timeBased())))
      List(events.persistentRepr(row), events.taggedPersistentRepr(row), events.onlyTagged(row)).foreach { result =>
        (the[IllegalStateException] thrownBy await(result)).getMessage shouldBe ReadError
      }
    }

    // Akka Persistence Cassandra before version 0.10 stored events in another column.
    "fail with an explanation when there is no value in the row" in {
      val row   = FakeDb.row("persistence_id" -> "p-1", "sequence_nr" -> 42L, "timestamp" -> Uuids.timeBased())
      val error = the[IllegalStateException] thrownBy await(events.persistentRepr(row))
      error.getMessage should (include("p-1") and include("42") and include("docs/migration.md"))
    }

    "fail when it can't be written" in {
      val unwritable = List(repr(Unwritable("a")), repr("a").withMetadata(Unwritable("b")))
      unwritable.foreach { event =>
        (the[IllegalStateException] thrownBy await(
          events.serialize(event, Uuids.timeBased())
        )).getMessage shouldBe WriteError
      }
    }
  }

  "Reading only tagged events" must {

    "not deserialize the others" in {
      val row = messagesRow(await(events.serialize(repr(Unreadable("a")), Uuids.timeBased())))
      await(events.onlyTagged(row)) shouldBe None
    }

    "find the tagged ones" in {
      val offset = Uuids.timeBased()
      val row    = messagesRow(await(events.serialize(repr(Tagged("a", Set("t1", "t2"))), offset)))
      await(events.onlyTagged(row)) shouldBe Some(TaggedPersistentRepr(repr("a"), Set("t1", "t2"), offset))
    }
  }
}
