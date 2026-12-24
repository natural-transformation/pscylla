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

import java.net.InetSocketAddress
import java.util.concurrent.CompletionException

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.AllNodesFailedException
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.TestSettings

import org.apache.pekko.ConfigurationException
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.TestKit

import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

object DiscoverySessionProviderSpec {

  // Nothing listens on the first ports. So the driver fails at once, and tells which addresses it has tried.
  private val config = ConfigFactory.parseString("""
    pekko.discovery {
      method = config
      config.services {
        scylla.endpoints       = [{ host = "127.0.0.1", port = 1 }, { host = "127.0.0.1", port = 2 }]
        without-port.endpoints = [{ host = "scylla-1" }]
        nobody.endpoints       = []
      }
    }
    datastax-java-driver.basic.contact-points = ["127.0.0.1:3"]
  """)
}

class DiscoverySessionProviderSpec
    extends TestKit(
      ActorSystem(
        "DiscoverySessionProviderSpec",
        DiscoverySessionProviderSpec.config.withFallback(ConfigFactory.load())
      )
    )
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {

  override protected def afterAll(): Unit = shutdown(system)

  /** Why a session can't be opened when it uses this service. */
  private def failure(service: String): Throwable = {
    val provider = new DefaultSessionProvider(system, TestSettings.config(s"service-discovery.name = \"$service\""))
    Await.result(provider.connect()(ExecutionContext.global).failed, 60.seconds) match {
      case wrapper: CompletionException => wrapper.getCause
      case other                        => other
    }
  }

  /** The addresses that the driver has tried, as host:port. */
  private def triedAddresses(service: String): Set[String] = failure(service) match {
    case e: AllNodesFailedException =>
      e.getAllErrors.keySet.asScala.toSet.map(_.getEndPoint.resolve()).map {
        case address: InetSocketAddress => s"${address.getHostString}:${address.getPort}"
        case other                      => fail(other.toString)
      }
    case other => fail(other)
  }

  "The contact points" must {

    "be those of the driver configuration when there is no service name" in {
      triedAddresses(service = "") shouldBe Set("127.0.0.1:3")
    }

    "be the addresses of the service when it has a name" in {
      triedAddresses("scylla") shouldBe Set("127.0.0.1:1", "127.0.0.1:2")
    }

    "have a port" in {
      failure("without-port") match {
        case e: ConfigurationException =>
          e.getMessage should include("[without-port]")
          e.getMessage should include("[scylla-1]")
        case other => fail(other)
      }
    }

    "not be those of the local host when the service has no addresses" in {
      // That is what the driver does without contact points. It could be a wrong database.
      failure("nobody").getMessage should include("[nobody]")
    }
  }
}
