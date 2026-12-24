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

import java.util.concurrent.ConcurrentHashMap

import scala.concurrent.Future
import scala.concurrent.duration.FiniteDuration

import com.naturaltransformation.pekko.scylladb.healthcheck.ScyllaHealthCheck
import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.{ScyllaDb, ScyllaSpec}

import org.apache.pekko.ConfigurationException
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.discovery.ServiceDiscovery.{Resolved, ResolvedTarget}
import org.apache.pekko.discovery.{Lookup, ServiceDiscovery}
import org.apache.pekko.persistence.query.PersistenceQuery

/** Finds what the test wants it to find. */
class TestDiscovery extends ServiceDiscovery {
  override def lookup(lookup: Lookup, resolveTimeout: FiniteDuration): Future[Resolved] =
    Future.successful(Resolved(lookup.serviceName, List(TestDiscovery.services.get(lookup.serviceName))))
}

object TestDiscovery {
  val services = new ConcurrentHashMap[String, ResolvedTarget]

  def config(service: String): String = s"""
    pekko.discovery {
      method = test
      test.class = "${classOf[TestDiscovery].getName}"
    }
    pekko.persistence.scylladb {
      service-discovery.name = $service
      healthcheck.timeout = 20s
    }
    # The addresses that are found replace this one. Nothing listens there.
    datastax-java-driver.basic.contact-points = ["127.0.0.1:1"]
  """
}

/** The addresses of the database come from Pekko Discovery. */
class ServiceDiscoverySpec extends ScyllaSpec(TestDiscovery.config("scylladb")) {
  import TestDiscovery.services

  private val database = {
    val Array(host, port) = ScyllaDb.contactPoint.split(":"): @unchecked
    ResolvedTarget(host, Some(port.toInt), address = None)
  }

  override protected def beforeAll(): Unit = {
    services.put("scylladb", database)
    super.beforeAll()
  }

  private def withService(name: String, target: ResolvedTarget)(test: ActorSystem => Unit): Unit = {
    services.put(name, target)
    val application = newSystem(TestDiscovery.config(name))
    try test(application)
    finally shutdown(application)
  }

  "The plugin with Pekko Discovery" must {

    "use the addresses of the service" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, "a", "b")
      stop(entity)
      recover(pid).events shouldBe List("a", "b")
    }

    "look for them again after it could not connect" in {
      withService("moving", ResolvedTarget("127.0.0.1", Some(1), address = None)) { application =>
        val healthCheck = new ScyllaHealthCheck(application)
        healthCheck().futureValue shouldBe false
        services.put("moving", database)
        eventually(healthCheck().futureValue shouldBe true)
      }
    }

    "refuse a service without a port" in {
      withService("portless", ResolvedTarget("127.0.0.1", port = None, address = None)) { application =>
        val queries = PersistenceQuery(application).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)
        val failure = queries.initialize().failed.futureValue
        failure shouldBe a[ConfigurationException]
        failure.getMessage should include("service [portless] must provide a port")
      }
    }
  }
}
