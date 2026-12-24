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

import java.net.{InetAddress, ServerSocket}
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.Future
import scala.concurrent.duration.FiniteDuration

import com.typesafe.config.ConfigFactory

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.discovery.ServiceDiscovery.{Resolved, ResolvedTarget}
import org.apache.pekko.discovery.{Lookup, ServiceDiscovery}
import org.apache.pekko.testkit.TestKit

import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec

/** The first lookup gives an address where nothing listens. */
class MovingDiscovery extends ServiceDiscovery {
  override def lookup(lookup: Lookup, resolveTimeout: FiniteDuration): Future[Resolved] = {
    val port = if (MovingDiscovery.lookups.incrementAndGet() == 1) 1 else MovingDiscovery.rightPort
    Future.successful(Resolved(lookup.serviceName, List(ResolvedTarget("127.0.0.1", Some(port), address = None))))
  }
}

object MovingDiscovery {
  val lookups                  = new AtomicInteger
  @volatile var rightPort: Int = 0
}

/**
 * Pekko Discovery finds an old address first, and the right one later. This happens in Kubernetes when the database gets
 * new addresses at the moment that the application starts.
 */
class MovingDatabaseSpec extends AnyWordSpec with Matchers with Eventually {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(20, Seconds), interval = Span(100, Millis))

  "The plugin with Pekko Discovery" must {
    List(false, true).foreach { reconnectOnInit =>
      s"look for the addresses again after it could not connect, with reconnect-on-init = $reconnectOnInit" in {
        // Nobody speaks CQL here. It is enough to see that the plugin tries the right address.
        val database = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
        MovingDiscovery.lookups.set(0)
        MovingDiscovery.rightPort = database.getLocalPort
        val system = ActorSystem(
          "MovingDatabaseSpec",
          ConfigFactory
            .parseString(s"""
              pekko.loglevel = OFF
              pekko.discovery { method = moving, moving.class = "${classOf[MovingDiscovery].getName}" }
              pekko.persistence.scylladb.service-discovery.name = scylladb
              datastax-java-driver {
                basic.load-balancing-policy.local-datacenter = dc1
                advanced.reconnect-on-init = $reconnectOnInit
                advanced.reconnection-policy { base-delay = 200ms, max-delay = 500ms }
              }
            """)
            .withFallback(ConfigFactory.load())
        )
        try {
          val session = ScyllaSessionRegistry(system).sessionFor("pekko.persistence.scylladb")
          eventually {
            session.underlying() // what every request does
            MovingDiscovery.lookups.get should be > 1
          }
        } finally {
          TestKit.shutdownActorSystem(system)
          database.close()
        }
      }
    }
  }
}
