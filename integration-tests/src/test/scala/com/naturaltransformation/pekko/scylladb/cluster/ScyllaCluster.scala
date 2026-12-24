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

package com.naturaltransformation.pekko.scylladb.cluster

import java.net.InetSocketAddress
import java.time.Duration

import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.addresstranslation.AddressTranslator
import com.datastax.oss.driver.api.core.config.DriverOption
import com.datastax.oss.driver.api.core.context.DriverContext
import com.typesafe.config.{Config, ConfigFactory}

import com.naturaltransformation.pekko.scylladb.ScyllaDb

import org.scalatest.concurrent.Eventually
import org.scalatest.time.{Millis, Seconds, Span}
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.containers.{GenericContainer, Network}
import org.testcontainers.utility.DockerImageName

/**
 * A cluster of three nodes in three racks. With a replication factor of 3, every node has a replica of all data.
 *
 * Nothing happens before `start` is called. Always call `close`, also when the start has failed.
 */
final class ScyllaCluster extends AutoCloseable with Eventually {

  private val network = Network
    .builder()
    .createNetworkCmdModifier(command => command.withLabels(ScyllaCluster.Labels.asJava))
    .build()

  val nodes: Vector[ScyllaNode] =
    Vector.tabulate(3)(n => new ScyllaNode(network, name = s"node${n + 1}", seed = "node1", rack = s"rack${n + 1}"))

  // Be patient. A node can need more than a minute to start when the machine is busy.
  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(180, Seconds), interval = Span(500, Millis))

  /** Starts the nodes one after the other, because a node can only join when the others are up. */
  def start(): Unit = {
    nodes.foreach(_.create())
    awaitAllUp()
  }

  /**
   * Waits until every node knows that all nodes are up. Until then it can refuse requests, because it thinks that there
   * are not enough replicas.
   */
  def awaitAllUp(): Unit = eventually {
    val seenBy = nodes.map(node => node.name -> node.nodesUp)
    assert(seenBy.forall(_._2 == nodes.size), s"Number of nodes that are up, as seen by each node: $seenBy")
  }

  /** How the driver finds the nodes. */
  def driverConfig: Config = {
    def quoted(values: Seq[String]) = values.map(value => s""""$value"""").mkString("[", ", ", "]")
    ConfigFactory.parseString(s"""
      datastax-java-driver {
        basic {
          contact-points = ${quoted(nodes.map(_.mappedAddress))}
          load-balancing-policy.local-datacenter = ${ScyllaNode.DataCenter}
        }
        advanced {
          address-translator {
            class = "${classOf[MappedPorts].getName}"
            mapped-ports = ${quoted(nodes.map(node => s"${node.address}=${node.mappedAddress}"))}
          }
          # The shard-aware port of the containers is not mapped to the same port on the host.
          connection.advanced-shard-awareness.enabled = false
        }
      }
    """)
  }

  override def close(): Unit =
    try nodes.foreach(_.close())
    finally network.close()
}

object ScyllaCluster {

  private val Switch = "SCYLLADB_CLUSTER_TESTS"

  /**
   * To find what is left when a test run has been killed:
   * `docker ps -a --filter label=pekko-scylladb-tests=cluster`, and the same with `docker network ls`.
   */
  private[cluster] val Labels: Map[String, String] = Map("pekko-scylladb-tests" -> "cluster")

  /** The cluster needs a lot of memory and time. So it must be asked for. */
  val enabled: Boolean = sys.env.get(Switch).contains("1")

  val howToEnable: String = s"These tests start three ScyllaDB nodes with Docker. Set $Switch=1 to run them."
}

/**
 * A node of the cluster. The server can be stopped without the container. So the address and the mapped port stay the
 * same, as they do in production.
 */
final class ScyllaNode private[cluster] (network: Network, val name: String, seed: String, rack: String) {

  import ScyllaNode._

  private val container = {
    val c = new GenericContainer(DockerImageName.parse(ScyllaDb.image))
    c.setNetwork(network)
    c.setNetworkAliases(List(name).asJava)
    c.withLabels(ScyllaCluster.Labels.asJava)
    c.addExposedPort(CqlPort)
    c.setCommand(
      "--smp 1 --memory 1G --overprovisioned 1 --developer-mode 1 " +
        // By default a node takes 50000 slots for asynchronous I/O. Many machines only have 65536, see fs.aio-max-nr.
        "--max-networking-io-control-blocks 5000 " +
        // Be patient, like the clients in the tests. The nodes can be slow when they share a busy machine.
        "--read-request-timeout-in-ms 10000 --write-request-timeout-in-ms 10000 " +
        s"--seeds $seed --endpoint-snitch GossipingPropertyFileSnitch --dc $DataCenter --rack $rack"
    )
    c.setWaitStrategy(
      Wait.forLogMessage(".*Starting listening for CQL clients.*", 1).withStartupTimeout(Duration.ofMinutes(5))
    )
    c
  }

  private[cluster] def create(): Unit = container.start()

  /** The address in the network of the containers. The nodes tell it to the driver. */
  def address: String =
    container.getContainerInfo.getNetworkSettings.getNetworks.asScala.values.head.getIpAddress

  /** Where the node can be reached from here. */
  def mappedAddress: String = s"${container.getHost}:${container.getMappedPort(CqlPort)}"

  /** Stops the server, like an operator does. It tells the other nodes, and closes its connections. */
  def stop(): Unit = run("supervisorctl", "stop", "scylla")

  /** Starts the server again. It is not ready yet when this returns. */
  def start(): Unit = run("supervisorctl", "start", "scylla")

  /** Kills the server. It starts again on its own after about a second. */
  def crash(): Unit = run("supervisorctl", "signal", "KILL", "scylla")

  /** The server hangs. Its connections stay open, but there are no answers. */
  def freeze(): Unit = container.getDockerClient.pauseContainerCmd(container.getContainerId).exec()

  /** The server goes on with what it was doing. */
  def unfreeze(): Unit = container.getDockerClient.unpauseContainerCmd(container.getContainerId).exec()

  /** How many nodes are up according to this one. 0 if it is not up itself. */
  private[cluster] def nodesUp: Int =
    container.execInContainer("nodetool", "status").getStdout.linesIterator.count(_.startsWith("UN "))

  private[cluster] def close(): Unit = container.stop()

  private def run(command: String*): Unit = {
    val result = container.execInContainer(command: _*)
    require(result.getExitCode == 0, s"[${command.mkString(" ")}] failed on $name: $result")
  }
}

object ScyllaNode {
  val DataCenter      = "datacenter1"
  private val CqlPort = 9042
}

/**
 * Translates the address of a container to the address where its port is mapped. The driver learns the addresses of the
 * containers from the nodes, but on macOS they can't be reached.
 *
 * The configuration has a list `mapped-ports` with entries like `172.18.0.2=localhost:32768`. Only the address counts,
 * because ScyllaDB doesn't tell the port. The driver takes that of a contact point.
 */
final class MappedPorts(context: DriverContext) extends AddressTranslator {

  private val mapped: Map[String, InetSocketAddress] =
    context.getConfig.getDefaultProfile
      .getStringList(MappedPorts.Setting)
      .asScala
      .map(_.split("[=:]"))
      .map { case Array(address, host, port) => address -> new InetSocketAddress(host, port.toInt) }
      .toMap

  override def translate(address: InetSocketAddress): InetSocketAddress =
    mapped.getOrElse(address.getAddress.getHostAddress, address)

  override def close(): Unit = ()
}

object MappedPorts {
  private object Setting extends DriverOption {
    override def getPath: String = "advanced.address-translator.mapped-ports"
  }
}
