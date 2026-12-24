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

import java.io.File
import java.net.{InetAddress, ServerSocket}
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.CqlSession
import com.typesafe.config.{Config, ConfigFactory}

import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.persistence.query.PersistenceQuery

import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

object TerminationSpec {

  /** The configuration of the quick start in README.md, with another address. */
  def config(port: Int, sessionName: String): Config =
    ConfigFactory
      .parseString(s"""
        pekko.loglevel = WARNING
        datastax-java-driver {
          basic.contact-points = ["127.0.0.1:$port"]
          basic.load-balancing-policy.local-datacenter = "dc1"
          basic.session-name = "$sessionName"
          advanced.reconnect-on-init = true
          advanced.reconnection-policy { base-delay = 500ms, max-delay = 2s }
        }
      """)
      .withFallback(ConfigFactory.load())

  /** A port on which nobody speaks CQL. It counts the connections. */
  final class NoDatabase extends AutoCloseable {
    private val server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
    val connections    = new AtomicInteger
    val port: Int      = server.getLocalPort
    private val thread = new Thread(() =>
      try
        while (true) {
          server.accept().close()
          connections.incrementAndGet()
        }
      catch { case _: java.io.IOException => () }
    )
    thread.setDaemon(true)
    thread.start()
    override def close(): Unit = server.close()
  }

  /** The class path of the tests. sbt loads them with a class loader of its own. */
  def classPath: String = {
    def urls(loader: ClassLoader): List[String] = loader match {
      case null                          => Nil
      case url: java.net.URLClassLoader  => url.getURLs.toList.map(u => new File(u.toURI).getPath) ::: urls(url.getParent)
      case other                         => urls(other.getParent)
    }
    (urls(getClass.getClassLoader) ::: System.getProperty("java.class.path").split(File.pathSeparator).toList).distinct
      .mkString(File.pathSeparator)
  }

  /** Threads of the driver that keep the JVM alive. */
  def driverThreads(sessionName: String): List[String] =
    Thread.getAllStackTraces.keySet.asScala.toList
      .filter(thread => thread.isAlive && !thread.isDaemon && thread.getName.startsWith(s"$sessionName-"))
      .map(_.getName)
      .sorted
}

/** An application that gives up because there is no database. Its main method ends after the actor system has ended. */
object ApplicationWithoutDatabase {
  def main(args: Array[String]): Unit = {
    val system = ActorSystem("app", TerminationSpec.config(port = 1, "app"))
    PersistenceQuery(system).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier).initialize()
    Thread.sleep(3000)
    Await.result(system.terminate(), 30.seconds)
  }
}

/** What is left of a session when the actor system ends while the driver still waits for the database. */
class TerminationSpec extends AnyWordSpec with Matchers with Eventually {
  import TerminationSpec._

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(60, Seconds), interval = Span(200, Millis))

  "An actor system that ends while the driver waits for the database" must {

    "not leave the driver behind" in {
      val database = new NoDatabase
      try {
        val system = ActorSystem("Termination", config(database.port, "leak"))
        ScyllaSessionRegistry(system).sessionFor("pekko.persistence.scylladb").underlying()
        eventually(database.connections.get should be > 1)
        Await.result(system.terminate(), 30.seconds)
        // The driver needs some seconds to stop its threads.
        eventually(driverThreads("leak") shouldBe Nil)
      } finally database.close()
    }
  }

  "The JVM of an application" must {
    "exit after the actor system" in {
        val java    = List(System.getProperty("java.home"), "bin", "java").mkString(File.separator)
        val process = new ProcessBuilder(
          java,
          "-Xmx256m",
          "-cp",
          classPath,
          "com.naturaltransformation.pekko.scylladb.session.ApplicationWithoutDatabase"
        ).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.INHERIT).start()
        try {
          process.waitFor(75, TimeUnit.SECONDS) shouldBe true
          process.exitValue() shouldBe 0
        } finally process.destroyForcibly()
    }
  }
}
