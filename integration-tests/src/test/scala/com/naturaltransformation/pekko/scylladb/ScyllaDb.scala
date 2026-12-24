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

import java.net.InetSocketAddress
import java.time.Duration

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.config.{DefaultDriverOption, DriverConfigLoader}

import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName

/**
 * The server of the integration tests. All suites of a test run share it, and every suite has its own keyspaces.
 *
 *   - `SCYLLADB_CONTACT_POINT` (host:port) uses a server that is already running.
 *   - `SCYLLADB_IMAGE` starts a container with another version than the default one.
 */
object ScyllaDb {

  val DefaultImage = "scylladb/scylla:2026.4.2"

  /** Host and port of the server. The first use starts a container, if it is needed. */
  lazy val contactPoint: String = sys.env.getOrElse("SCYLLADB_CONTACT_POINT", start())

  def image: String = sys.env.getOrElse("SCYLLADB_IMAGE", DefaultImage)

  /**
   * What every server of the tests needs, also when several of them run on one machine. By default a server takes 50000 slots
   * for asynchronous I/O per shard. Many machines only have 65536, see fs.aio-max-nr.
   */
  val options: String = "--overprovisioned 1 --developer-mode 1 --max-networking-io-control-blocks 5000"

  /** For statements that are not part of what is tested. The driver session of the plugin is a different one. */
  lazy val session: CqlSession = {
    val Array(host, port) = contactPoint.split(":")
    CqlSession
      .builder()
      .addContactPoint(new InetSocketAddress(host, port.toInt))
      .withLocalDatacenter("datacenter1")
      .withConfigLoader(
        DriverConfigLoader
          .programmaticBuilder()
          .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofSeconds(60))
          .withDuration(DefaultDriverOption.CONNECTION_CONNECT_TIMEOUT, Duration.ofSeconds(30))
          .withDuration(DefaultDriverOption.CONNECTION_INIT_QUERY_TIMEOUT, Duration.ofSeconds(30))
          .withDuration(DefaultDriverOption.HEARTBEAT_TIMEOUT, Duration.ofSeconds(30))
          .withBoolean(DefaultDriverOption.CONNECTION_ADVANCED_SHARD_AWARENESS_ENABLED, false)
          .build()
      )
      .build()
  }

  // Testcontainers removes the container when the JVM exits.
  private def start(): String = {
    val container = newContainer()
    container.start()
    s"${container.getHost}:${container.getMappedPort(9042)}"
  }

  def newContainer(): GenericContainer[?] = {
    val container = new GenericContainer(DockerImageName.parse(image))
    container.addExposedPort(9042)
    container.setCommand(s"--smp 2 --memory 2G $options")
    container.setWaitStrategy(
      Wait.forLogMessage(".*Starting listening for CQL clients.*", 1).withStartupTimeout(Duration.ofMinutes(3))
    )
    container
  }
}
