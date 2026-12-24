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

/*
 * Copyright (C) since 2016 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pekko.scylladb.session

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.FutureConverters._
import scala.util.Failure

import com.datastax.oss.driver.api.core.config.DriverConfigLoader
import com.datastax.oss.driver.api.core.context.DriverContext
import com.datastax.oss.driver.api.core.session.ProgrammaticArguments
import com.datastax.oss.driver.api.core.{CqlSession, CqlSessionBuilder}
import com.datastax.oss.driver.internal.core.context.InternalDriverContext
import com.typesafe.config.{Config, ConfigFactory}

import org.apache.pekko.actor.{ActorSystem, ExtendedActorSystem}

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
    else CqlSessionProvider.open(system, CqlSessionProvider.driverConfig(system, config))
}

object CqlSessionProvider {

  /** Create the `CqlSessionProvider` that is defined in the `session-provider` config property. */
  def apply(system: ExtendedActorSystem, config: Config): CqlSessionProvider = {
    val className = config.getString("session-provider")
    val params    = List(classOf[ActorSystem] -> system, classOf[Config] -> config)

    def instantiate(args: List[(Class[?], AnyRef)]) =
      system.dynamicAccess.createInstanceFor[CqlSessionProvider](className, args)

    instantiate(params).recoverWith { case _: NoSuchMethodException => instantiate(params.take(1)) }.recoverWith {
      case _: NoSuchMethodException => instantiate(Nil)
    }.recoverWith { case ex: Exception =>
      Failure(
        new IllegalArgumentException(
          s"Unable to create CqlSessionProvider instance for class [$className], " +
            "tried constructor with ActorSystem and Config, only ActorSystem, and no parameters",
          ex
        )
      )
    }.get
  }

  /**
   * The `Config` for the driver. Its path is the `datastax-java-driver-config` property in the given `config`.
   * The `datastax-java-driver` configuration section is also used as fallback.
   */
  def driverConfig(system: ActorSystem, config: Config): Config = {
    val defaultPath      = "datastax-java-driver"
    val driverConfigPath = config.getString("datastax-java-driver-config")
    val fallback         =
      if (driverConfigPath == defaultPath) ConfigFactory.empty()
      else system.settings.config.getConfig(defaultPath)
    system.settings.config.getConfig(driverConfigPath).withFallback(fallback)
  }

  /** Open a session with the given driver configuration. */
  private[session] def open(system: ActorSystem, driverConfig: Config): Future[CqlSession] = {
    val builder = new ConnectingSessionBuilder
    system.whenTerminated.foreach(_ => builder.stopConnecting())(ExecutionContext.global)
    builder.withConfigLoader(new DriverConfigLoaderFromConfig(driverConfig)).buildAsync().asScala
  }
}

/**
 * INTERNAL API: opens a session that can be given up.
 *
 * With `advanced.reconnect-on-init` the driver tries to connect for ever. Nobody has a session yet that could be closed, so
 * its threads would keep the JVM alive after the actor system has ended.
 */
private[session] final class ConnectingSessionBuilder extends CqlSessionBuilder {
  @volatile private var context: Option[InternalDriverContext] = None

  override protected def buildContext(loader: DriverConfigLoader, arguments: ProgrammaticArguments): DriverContext = {
    val built = super.buildContext(loader, arguments)
    context = Some(built.asInstanceOf[InternalDriverContext])
    built
  }

  /**
   * Lets the first connection fail if there is none yet. The driver then closes itself.
   *
   * Don't cancel the result of `buildAsync` instead. When the driver has a connection, but is not ready yet, it would go
   * on, and nobody could close the session any more.
   */
  def stopConnecting(): Unit = context.foreach(_.getTopologyMonitor.initFuture().toCompletableFuture.cancel(true))
}
