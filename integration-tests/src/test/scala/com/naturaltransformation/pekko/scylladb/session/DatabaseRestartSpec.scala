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

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.GenericContainer

import com.naturaltransformation.pekko.scylladb.healthcheck.ScyllaHealthCheck
import com.naturaltransformation.pekko.scylladb.{ScyllaDb, ScyllaSpec, StoredRows, TestEntity}

import org.apache.pekko.actor.ActorRef
import org.apache.pekko.testkit.{SocketUtil, TestProbe}

import org.scalatest.time.{Seconds, Span}

object DatabaseRestartSpec {

  /** The application must know the address before the server is started. */
  private val port = SocketUtil.temporaryLocalPort()

  val config: String = s"""
    datastax-java-driver {
      basic.contact-points = ["127.0.0.1:$port"]
      advanced.reconnection-policy {
        base-delay = 500ms
        max-delay = 1s
      }
    }
    pekko.persistence.scylladb {
      healthcheck.timeout = 20s
      # The defaults are 30 seconds, and one minute for snapshots. A recovery starts with a snapshot.
      journal.circuit-breaker.reset-timeout = 1s
      snapshot.circuit-breaker.reset-timeout = 1s
    }
  """
}

/**
 * Starts and stops a real server. This is slow, so [[DatabaseOutageSpec]] tests the details with a proxy. But only a
 * real server is empty at first, and forgets the prepared statements when it is restarted.
 */
class DatabaseRestartSpec extends ScyllaSpec(DatabaseRestartSpec.config) with StoredRows {

  private lazy val server: GenericContainer[?] = {
    val container = ScyllaDb.newContainer()
    container.setCommand("--smp 1 --memory 1G --overprovisioned 1 --developer-mode 1")
    container.setPortBindings(List(s"${DatabaseRestartSpec.port}:9042").asJava)
    container
  }

  private lazy val entity = DatabaseProxy.supervised("p", in = system)

  /** There is no database yet. */
  override protected def beforeAll(): Unit = ()

  override protected def afterAll(): Unit =
    try super.afterAll()
    finally if (dockerIsAvailable) server.stop()

  private def dockerIsAvailable: Boolean = DockerClientFactory.instance().isDockerAvailable

  private def isHealthy: Boolean = new ScyllaHealthCheck(system)().futureValue

  /** A server needs some time to start. */
  private def eventuallyStateOf(entity: ActorRef): TestEntity.State =
    eventually(timeout(Span(180, Seconds)), interval(Span(1, Seconds))) {
      val probe = TestProbe()
      entity.tell(TestEntity.GetState, probe.ref)
      probe.expectMsgType[TestEntity.State](1.second)
    }

  "The plugin" must {

    "create its tables when the server starts after the application" in {
      assume(dockerIsAvailable, "This test needs Docker")
      isHealthy shouldBe false
      entity ! TestEntity.GetState
      expectNoMessage(300.millis)

      server.start()
      eventuallyStateOf(entity) shouldBe TestEntity.State(Nil, replayed = 0, lastSequenceNr = 0)
      persist(entity, tagged(1, 2, "tag"): _*)
      takeSnapshot(entity)
      persist(entity, tagged(3, 3, "tag"): _*)
      currentEvents("p") shouldBe List("e-1", "e-2", "e-3")
      currentEventsOfTag("tag") shouldBe List("e-1", "e-2", "e-3")
      isHealthy shouldBe true
    }

    "go on when the server has been restarted" in {
      assume(dockerIsAvailable, "This test needs Docker")
      val docker = server.getDockerClient
      // Give it the time to save everything.
      docker.stopContainerCmd(server.getContainerId).withTimeout(60).exec()
      isHealthy shouldBe false
      entity ! TestEntity.Persist(List("lost"))
      expectNoMessage(300.millis)

      docker.startContainerCmd(server.getContainerId).exec()
      eventuallyStateOf(entity) shouldBe TestEntity.State(List("e-1", "e-2", "e-3"), replayed = 1, lastSequenceNr = 3)
      persist(entity, tagged(4, 4, "tag"): _*)
      currentEvents("p") shouldBe List("e-1", "e-2", "e-3", "e-4")
      currentEventsOfTag("tag") shouldBe List("e-1", "e-2", "e-3", "e-4")
      eventually(isHealthy shouldBe true)
    }
  }
}
