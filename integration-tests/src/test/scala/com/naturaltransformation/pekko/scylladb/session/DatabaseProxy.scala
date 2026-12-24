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

import scala.concurrent.Await
import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.{ScyllaDb, TestEntity}

import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.pattern.{BackoffOpts, BackoffSupervisor}
import org.apache.pekko.stream.scaladsl.{Sink, Tcp}
import org.apache.pekko.stream.{KillSwitches, SharedKillSwitch}
import org.apache.pekko.testkit.SocketUtil

/**
 * A proxy between the plugin and the server. For the plugin the database is gone when the proxy is closed, but the
 * other suites can still use it.
 */
class DatabaseProxy(implicit system: ActorSystem) {
  import DatabaseProxy._

  private val Array(host, serverPort) = ScyllaDb.contactPoint.split(":"): @unchecked

  /** The port is known before the proxy is opened. */
  val port: Int = SocketUtil.temporaryLocalPort()

  private var opened: Option[(Tcp.ServerBinding, SharedKillSwitch)] = None

  def open(): Unit = {
    val connections = KillSwitches.shared("connections")
    val binding     = Tcp(system)
      .bind("127.0.0.1", port)
      .to(Sink.foreach { incoming =>
        incoming.flow.via(connections.flow).join(Tcp(system).outgoingConnection(host, serverPort.toInt)).run()
      })
      .run()
    opened = Some(Await.result(binding, patience) -> connections)
  }

  /** Refuses new connections, and cuts the existing ones. */
  def close(): Unit = {
    opened.foreach { case (binding, connections) =>
      Await.result(binding.unbind(), patience)
      connections.shutdown()
    }
    opened = None
  }

  /** Settings of an actor system that uses the proxy. It tries often to connect, so that the test doesn't take long. */
  def config: String = s"""
    datastax-java-driver {
      basic.contact-points = ["127.0.0.1:$port"]
      advanced.reconnection-policy {
        base-delay = 100ms
        max-delay = 500ms
      }
    }
    pekko.persistence.scylladb {
      journal.circuit-breaker.reset-timeout = 500ms
      snapshot.circuit-breaker.reset-timeout = 500ms
      events-by-tag.retries {
        min-backoff = 200ms
        max-backoff = 500ms
      }
    }
  """
}

object DatabaseProxy {
  private val patience = 30.seconds

  /** A persistent actor that is started again when it stops because of a failure. This is how applications do it. */
  def supervised(pid: String, in: ActorSystem): ActorRef =
    in.actorOf(
      BackoffSupervisor.props(
        BackoffOpts.onStop(
          TestEntity.props(pid),
          childName = "entity",
          minBackoff = 100.millis,
          maxBackoff = 500.millis,
          randomFactor = 0
        )
      )
    )
}
