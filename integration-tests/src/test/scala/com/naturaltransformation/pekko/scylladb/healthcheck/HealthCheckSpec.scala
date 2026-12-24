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

package com.naturaltransformation.pekko.scylladb.healthcheck

import java.nio.ByteBuffer

import scala.concurrent.Future

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.journal.{Serialized, TagWriters, TimeBucket}
import com.naturaltransformation.pekko.scylladb.serialization.SerializedPayload
import com.naturaltransformation.pekko.scylladb.{Hour, ScyllaSpec, SilentSessionProvider, StoredRows}

import org.apache.pekko.actor.{ActorSystem, ExtendedActorSystem}
import org.apache.pekko.testkit.EventFilter

/** The first health check opens the connection. That can take longer than the default timeout. */
class HealthCheckSpec extends ScyllaSpec("pekko.persistence.scylladb.healthcheck.timeout = 30s") with StoredRows {

  private def withSystem(other: ActorSystem)(test: ActorSystem => Unit): Unit =
    try test(other)
    finally shutdown(other)

  private def query(cql: String): String =
    s"""pekko.persistence.scylladb.healthcheck.health-check-cql = "$cql""""

  /** Expects that the health check fails with other settings, and that it logs this reason. */
  private def expectFailure(overrides: String, reason: String): Unit =
    withSystem(newSystem(overrides)) { other =>
      EventFilter
        .warning(pattern = s"Failed to execute health check due to: .*$reason", occurrences = 1)
        .intercept {
          new ScyllaHealthCheck(other)().futureValue shouldBe false
        }(other)
    }

  /** The events are not in order. That can't happen, so the tag writer throws an exception. */
  private def crashTagWriter(in: ActorSystem): Unit = {
    def event(sequenceNr: Long): Serialized = {
      val uuid = Uuids.timeBased()
      val data = SerializedPayload(ByteBuffer.allocate(1), "", 1)
      Serialized("p", sequenceNr, data, Set("tag"), "", "writer", None, uuid, TimeBucket(uuid, Hour))
    }
    in.actorSelection("/system/pekko.persistence.scylladb.journal/tagWriters") !
      TagWriters.WriteEvents(List(event(2), event(1)), checkActor = false)
  }

  "The health check" must {

    "succeed when the database answers" in {
      new ScyllaHealthCheck(system)().futureValue shouldBe true
    }

    "succeed when the query finds nothing" in {
      val findsNothing = query("SELECT * FROM system_schema.keyspaces WHERE keyspace_name = 'unknown'")
      withSystem(newReadySystem(findsNothing)) { other =>
        new ScyllaHealthCheck(other)().futureValue shouldBe true
      }
    }

    "fail when the query is wrong" in {
      expectFailure(query("NOT A QUERY"), reason = "SyntaxError")
    }

    "fail when the table doesn't exist" in {
      expectFailure(query("SELECT * FROM system.unknown_table"), reason = "unconfigured table unknown_table")
    }

    "fail when the database can't be reached" in {
      expectFailure(
        """datastax-java-driver.basic.contact-points = ["127.0.0.1:1"]""",
        reason = "Could not reach any contact point"
      )
    }

    "fail when the database doesn't answer in time" in {
      expectFailure(
        s"""
        ${SilentSessionProvider.config}
        pekko.persistence.scylladb.healthcheck.timeout = 100ms
        """,
        reason = "TimeoutException"
      )
    }

    "fail when the journal has stopped, although the database is fine" in {
      withSystem(newReadySystem("")) { other =>
        val healthCheck = new ScyllaHealthCheck(other)
        persist(start(newPid(), in = other), "a")
        healthCheck().futureValue shouldBe true

        EventFilter
          .error(pattern = "requires an ActorSystem restart", occurrences = 1)
          .intercept {
            crashTagWriter(other)
          }(other)
        eventually(healthCheck().futureValue shouldBe false)
        // Every health check of the actor system knows it.
        new ScyllaHealthCheck(other)().futureValue shouldBe false
      }
      // It is a matter of that actor system only.
      new ScyllaHealthCheck(system)().futureValue shouldBe true
    }

    "be created by its class name, as Pekko Management does it" in {
      val healthCheck = system
        .asInstanceOf[ExtendedActorSystem]
        .dynamicAccess
        .createInstanceFor[() => Future[Boolean]](
          "com.naturaltransformation.pekko.scylladb.healthcheck.ScyllaHealthCheck",
          List(classOf[ActorSystem] -> system)
        )
      healthCheck.get.apply().futureValue shouldBe true
    }
  }
}
