/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file was part of the Apache Pekko project, which was derived from Akka.
 * It has been changed for ScyllaDB by the pekko-scylladb project, which is
 * not affiliated with the Apache Software Foundation.
 */

package com.naturaltransformation.pekko.scylladb.session

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.jdk.DurationConverters._

import com.datastax.oss.driver.api.core.CqlSession
import com.typesafe.config.{Config, ConfigValueFactory}

import org.apache.pekko.ConfigurationException
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.discovery.Discovery

/**
 * INTERNAL API
 *
 * [[https://pekko.apache.org/docs/pekko/current/discovery/index.html Pekko Discovery]] is enabled by setting
 * `service-discovery.name` in the plugin config. The addresses that it finds overwrite the
 * `basic.contact-points` of the driver configuration.
 */
private[session] object DiscoverySessionProvider {

  def connect(system: ActorSystem, config: Config)(implicit ec: ExecutionContext): Future[CqlSession] =
    contactPoints(system, config.getConfig("service-discovery")).flatMap { addresses =>
      val found = ConfigValueFactory.fromIterable(addresses.asJava)
      CqlSessionProvider.open(CqlSessionProvider.driverConfig(system, config).withValue("basic.contact-points", found))
    }

  private def contactPoints(system: ActorSystem, config: Config)(implicit ec: ExecutionContext): Future[Seq[String]] = {
    val serviceName = config.getString("name")
    Discovery(system).discovery.lookup(serviceName, config.getDuration("lookup-timeout").toScala).map { found =>
      // Without contact points the driver connects to the local host. That could be another database.
      if (found.addresses.isEmpty)
        throw new IllegalStateException(s"Pekko Discovery found no addresses for ScyllaDB service [$serviceName]")
      found.addresses.map { target =>
        val port = target.port.getOrElse(
          throw new ConfigurationException(
            s"Pekko Discovery for ScyllaDB service [$serviceName] must provide a port for [${target.host}]"
          )
        )
        s"${target.host}:$port"
      }
    }
  }
}
