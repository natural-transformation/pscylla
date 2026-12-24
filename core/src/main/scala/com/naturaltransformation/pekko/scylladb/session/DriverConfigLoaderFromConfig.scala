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

import java.util.concurrent.{CompletableFuture, CompletionStage}

import com.datastax.oss.driver.api.core.config.{DriverConfig, DriverConfigLoader}
import com.datastax.oss.driver.api.core.context.DriverContext
import com.datastax.oss.driver.internal.core.config.typesafe.TypesafeDriverConfig
import com.typesafe.config.Config

/**
 * `DriverConfigLoader` that reads the settings of the driver from a given `Config`. The driver's default loader
 * reads `application.conf`, which is not necessarily the same as the ActorSystem's configuration.
 *
 * The [[DefaultSessionProvider]] uses this. Use it with `CqlSession.builder().withConfigLoader` when you
 * implement a custom [[CqlSessionProvider]].
 */
final class DriverConfigLoaderFromConfig(config: Config) extends DriverConfigLoader {

  private val driverConfig: DriverConfig = new TypesafeDriverConfig(config)

  override def getInitialConfig: DriverConfig = driverConfig

  override def onDriverInit(context: DriverContext): Unit = ()

  override def reload(): CompletionStage[java.lang.Boolean] = CompletableFuture.completedFuture(false)

  override def supportsReloading(): Boolean = false

  override def close(): Unit = ()
}
