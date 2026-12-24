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

package com.naturaltransformation.pekko.scylladb.serialization

import java.io.NotSerializableException
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8

import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.cql.Row
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.FakeDb
import com.naturaltransformation.pekko.scylladb.serialization.TestSerializers._

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.persistence.SerializedEvent
import org.apache.pekko.testkit.{EventFilter, TestKit}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks._
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike

class PayloadSerializationSpec
    extends TestKit(
      ActorSystem(
        "PayloadSerializationSpec",
        TestSerializers.config
          .withFallback(ConfigFactory.parseString("""pekko.loggers = ["org.apache.pekko.testkit.TestEventListener"]"""))
          .withFallback(ConfigFactory.load())
      )
    )
    with AnyWordSpecLike
    with Matchers
    with ScalaFutures
    with BeforeAndAfterAll {

  private implicit val ec: ExecutionContext = system.dispatcher

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(20, Millis))

  override protected def afterAll(): Unit = shutdown(system)

  private val payloads = new PayloadSerialization(system)

  /** Events of recovery are read on the same thread by default. That is faster if there are few CPUs. */
  private val threads = Table("async", false, true)

  private def bytes(text: String): ByteBuffer = ByteBuffer.wrap(text.getBytes(UTF_8))

  "A payload" must {

    "be the same after it has been written and read" in {
      val examples = Table[AnyRef](
        "payload",
        "text without a manifest",
        "",
        Long.box(5),
        Some("an option"),
        Versioned("with a manifest"),
        Encrypted("with an asynchronous serializer"),
        ByClass("with the class as manifest")
      )
      forAll(examples) { payload =>
        val serialized = payloads.serialize(payload).futureValue
        forAll(threads)(async => payloads.deserialize(serialized, async).futureValue shouldBe payload)
      }
    }

    "be stored with what is needed to read it" in {
      payloads.serialize(Versioned("a")).futureValue shouldBe SerializedPayload(bytes("a"), "v2", VersionedId)
      payloads.serialize(ByClass("a")).futureValue.serManifest shouldBe classOf[ByClass].getName
      payloads.serialize("a").futureValue.serManifest shouldBe ""
    }

    "be read in the format of the manifest, and not in the current one" in {
      forAll(threads) { async =>
        payloads.deserialize(SerializedPayload(bytes("a"), "v1", VersionedId), async).futureValue shouldBe Versioned(
          "old a"
        )
      }
    }

    "be stored as it is when it has been serialized before" in {
      val event = new SerializedEvent("a".getBytes(UTF_8), VersionedId, "v1")
      val saved = payloads.serialize(event).futureValue
      saved shouldBe SerializedPayload(bytes("a"), "v1", VersionedId)
      payloads.deserialize(saved, async = false).futureValue shouldBe Versioned("old a")
    }

    "be read from any kind of buffer, more than once" in {
      val direct = ByteBuffer.allocateDirect(3).put("abc".getBytes(UTF_8)).flip()
      val part   = ByteBuffer.wrap("__abc__".getBytes(UTF_8), 2, 3)
      forAll(Table("buffer", bytes("abc"), direct, part, part.slice(), part.asReadOnlyBuffer())) { buffer =>
        val payload = SerializedPayload(buffer, "v2", VersionedId)
        List.fill(2)(payloads.deserialize(payload, async = true).futureValue) shouldBe List.fill(2)(Versioned("abc"))
      }
    }

    "only be read on another thread when that is configured" in {
      val payload = payloads.serialize(ThreadName).futureValue
      val here    = Thread.currentThread.getName
      payloads.deserialize(payload, async = false).value.get.get shouldBe here
      payloads.deserialize(payload, async = true).futureValue should not be here
    }

    "fail, and not throw, when it can't be written" in {
      payloads.serialize(Unwritable("a")).failed.futureValue.getMessage shouldBe WriteError
      // Java serialization is off by default, so there is no serializer for this class.
      val withoutSerializer = payloads.serialize(new Object)
      withoutSerializer.failed.futureValue shouldBe a[NotSerializableException]
    }

    "fail, and not throw, when it can't be read" in {
      forAll(threads) { async =>
        def failure(payload: Future[SerializedPayload]): Throwable =
          payload.flatMap(payloads.deserialize(_, async)).failed.futureValue

        failure(payloads.serialize(Unreadable("a"))).getMessage shouldBe ReadError
        failure(payloads.serialize(Encrypted("a")).map(_.copy(serManifest = "?"))).getMessage shouldBe ReadError

        val unknown = failure(payloads.serialize(Versioned("a")).map(_.copy(serId = 99)))
        unknown shouldBe a[NotSerializableException]
        unknown.getMessage should include("[99]")
      }
    }
  }

  "Metadata" must {

    def row(metadata: Option[SerializedPayload]): Row = {
      val columns = metadata.toList.flatMap { m =>
        List("meta" -> m.bytes, "meta_ser_id" -> m.serId, "meta_ser_manifest" -> m.serManifest)
      }
      FakeDb.row(List("persistence_id" -> "p-1", "sequence_nr" -> 42L) ::: columns: _*)
    }

    "be the same after it has been written and read" in {
      forAll(Table[Any]("metadata", "text", 5L, Versioned("a"), ByClass("b"))) { metadata =>
        payloads.readMetadata(row(payloads.serializeMetadata(Some(metadata)))) shouldBe Some(metadata)
      }
    }

    "not be there when there was none" in {
      payloads.serializeMetadata(None) shouldBe None
      payloads.readMetadata(row(None)) shouldBe None
    }

    "be ignored with a warning when it can't be read, because the event is more important" in {
      EventFilter.warning(pattern = s"metadata failed .*p-1.*42.*$ReadError", occurrences = 1).intercept {
        payloads.readMetadata(row(payloads.serializeMetadata(Some(Unreadable("a"))))) shouldBe None
      }
      EventFilter.warning(pattern = "metadata failed .*p-1.*42.*Cannot find serializer", occurrences = 1).intercept {
        payloads.readMetadata(row(Some(SerializedPayload(bytes("a"), "", serId = 99)))) shouldBe None
      }
    }

    "fail the write when it can't be written" in {
      (the[IllegalStateException] thrownBy payloads.serializeMetadata(
        Some(Unwritable("a"))
      )).getMessage shouldBe WriteError
    }
  }

  "The log" must {
    "never have the content of a payload" in {
      val payload = payloads.serialize("my secret").futureValue
      payload.toString should (not include "secret" and include(payload.serId.toString))
    }
  }
}
