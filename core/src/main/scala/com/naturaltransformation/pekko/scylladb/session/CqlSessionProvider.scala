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

import scala.concurrent.{ ExecutionContext, Future }
import scala.jdk.FutureConverters._
import scala.util.Failure

import com.datastax.oss.driver.api.core.CqlSession
import com.typesafe.config.{ Config, ConfigFactory }

import org.apache.pekko.actor.{ ActorSystem, ExtendedActorSystem }

/**
 * Opens the driver session. By default the [[DefaultSessionProvider]] builds it from configuration properties.
 * Use another implementation to reuse an existing session, or to override the session builder with other settings.
 *
 * The implementation is defined in the configuration property `session-provider`. It may optionally have a
 * constructor with an `ActorSystem` and `Config` parameter. The config parameter is the config section of the plugin.
 */
trait CqlSessionProvider {
  def connect()(implicit ec: ExecutionContext): Future[CqlSession]
}

/**
 * Builds a `CqlSession` from the given `config` via [[DriverConfigLoaderFromConfig]].
 *
 * The configuration for the driver is typically the `datastax-java-driver` section of the ActorSystem's
 * configuration, but it's possible to use other configuration. The configuration path of the driver's
 * configuration can be defined with the `datastax-java-driver-config` property in the given `config`.
 */
class DefaultSessionProvider(system: ActorSystem, config: Config) extends CqlSessionProvider {

  override def connect()(implicit ec: ExecutionContext): Future[CqlSession] =
    if (config.getString("service-discovery.name").nonEmpty) DiscoverySessionProvider.connect(system, config)
    else CqlSessionProvider.open(CqlSessionProvider.driverConfig(system, config))
}

object CqlSessionProvider {

  /** Create the `CqlSessionProvider` that is defined in the `session-provider` config property. */
  def apply(system: ExtendedActorSystem, config: Config): CqlSessionProvider = {
    val className = config.getString("session-provider")
    val params = List(classOf[ActorSystem] -> system, classOf[Config] -> config)

    def instantiate(args: List[(Class[?], AnyRef)]) =
      system.dynamicAccess.createInstanceFor[CqlSessionProvider](className, args)

    instantiate(params)
      .recoverWith { case _: NoSuchMethodException => instantiate(params.take(1)) }
      .recoverWith { case _: NoSuchMethodException => instantiate(Nil) }
      .recoverWith {
        case ex: Exception =>
          Failure(
            new IllegalArgumentException(
              s"Unable to create CqlSessionProvider instance for class [$className], " +
              "tried constructor with ActorSystem and Config, only ActorSystem, and no parameters",
              ex))
      }
      .get
  }

  /**
   * The `Config` for the driver. Its path is the `datastax-java-driver-config` property in the given `config`.
   * The `datastax-java-driver` configuration section is also used as fallback.
   */
  def driverConfig(system: ActorSystem, config: Config): Config = {
    val defaultPath = "datastax-java-driver"
    val driverConfigPath = config.getString("datastax-java-driver-config")
    val fallback =
      if (driverConfigPath == defaultPath) ConfigFactory.empty()
      else system.settings.config.getConfig(defaultPath)
    system.settings.config.getConfig(driverConfigPath).withFallback(fallback)
  }

  /** Open a session with the given driver configuration. */
  private[session] def open(driverConfig: Config): Future[CqlSession] =
    CqlSession.builder().withConfigLoader(new DriverConfigLoaderFromConfig(driverConfig)).buildAsync().asScala
}
