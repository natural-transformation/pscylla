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

import java.io.{InputStream, OutputStream}
import java.net.{InetAddress, ServerSocket, Socket}
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try

import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.ScyllaDb

import org.apache.pekko.actor.ActorSystem

import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

object TerminationWhileConnectingSpec {

  private def daemon(run: => Unit): Unit = {
    val thread = new Thread(() => { Try(run); () })
    thread.setDaemon(true)
    thread.start()
  }

  /** The first connection to the database works. All others get no answer until they are released. */
  final class HalfOpenProxy extends AutoCloseable {
    private val Array(host, serverPort) = ScyllaDb.contactPoint.split(":"): @unchecked
    private val listener                = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
    private val released                = new CountDownLatch(1)

    val connections     = new AtomicInteger
    val firstIsClosed   = new AtomicBoolean
    def port: Int       = listener.getLocalPort
    def release(): Unit = released.countDown()

    daemon {
      while (true) {
        val client = listener.accept()
        val number = connections.incrementAndGet()
        val server = new Socket(host, serverPort.toInt)
        pump(
          client.getInputStream,
          server.getOutputStream,
          onEnd = {
            if (number == 1) firstIsClosed.set(true)
            server.close()
          }
        )
        daemon {
          if (number > 1) released.await()
          pump(server.getInputStream, client.getOutputStream, onEnd = client.close())
        }
      }
    }

    private def pump(in: InputStream, out: OutputStream, onEnd: => Unit): Unit =
      daemon(try in.transferTo(out)
      finally onEnd)

    override def close(): Unit = listener.close()
  }

  def threadsOf(session: String): List[String] =
    Thread.getAllStackTraces.keySet.asScala.toList
      .filter(thread => thread.isAlive && thread.getName.startsWith(s"$session-"))
      .map(_.getName)
      .sorted
}

class TerminationWhileConnectingSpec extends AnyWordSpec with Matchers with Eventually {
  import TerminationWhileConnectingSpec._

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(60, Seconds), interval = Span(100, Millis))

  private def newSystem(port: Int, session: String): ActorSystem =
    ActorSystem(
      session,
      ConfigFactory
        .parseString(s"""
          datastax-java-driver {
            basic.contact-points = ["127.0.0.1:$port"]
            basic.load-balancing-policy.local-datacenter = datacenter1
            basic.session-name = $session
            advanced.reconnect-on-init = true
            # Otherwise the driver needs several connections to find the version that the server knows.
            advanced.protocol.version = V4
            advanced.reconnection-policy { base-delay = 200ms, max-delay = 1s }
            advanced.connection { connect-timeout = 30s, init-query-timeout = 30s, advanced-shard-awareness.enabled = false }
            advanced.control-connection.timeout = 30s
          }
        """)
        .withFallback(ConfigFactory.load())
    )

  "An actor system that ends while the driver is connecting" must {

    "leave no threads behind when the database can't be reached" in {
      val system = newSystem(port = 1, "unreachable-db")
      ScyllaSessionRegistry(system).sessionFor("pekko.persistence.scylladb").underlying()
      eventually(threadsOf("unreachable-db") should not be empty)
      Thread.sleep(2000)
      Await.result(system.terminate(), 30.seconds)
      eventually(threadsOf("unreachable-db") shouldBe Nil)
    }

    "leave no threads behind when the driver has its first connection, and is not ready yet" in {
      val proxy = new HalfOpenProxy
      try {
        val system  = newSystem(proxy.port, "half-open-db")
        val session = ScyllaSessionRegistry(system).sessionFor("pekko.persistence.scylladb").underlying()
        // The first one is the control connection. The driver opens the others when that one works.
        eventually(proxy.connections.get should be > 1)
        proxy.firstIsClosed.get shouldBe false
        session.isCompleted shouldBe false
        Await.result(system.terminate(), 30.seconds)
        Thread.sleep(500)
        proxy.firstIsClosed.get shouldBe false
        proxy.release()
        eventually(threadsOf("half-open-db") shouldBe Nil)
      } finally proxy.close()
    }
  }
}
