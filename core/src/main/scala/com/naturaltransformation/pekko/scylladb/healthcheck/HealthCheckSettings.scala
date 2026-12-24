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
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pekko.scylladb.healthcheck

import scala.concurrent.duration._

import com.typesafe.config.Config

import org.apache.pekko.actor.NoSerializationVerificationNeeded

/** INTERNAL API */
private[scylladb] final class HealthCheckSettings(config: Config) extends NoSerializationVerificationNeeded {

  private val healthCheckConfig = config.getConfig("healthcheck")

  val pluginLocation: String = healthCheckConfig.getString("plugin-location")

  val timeout: FiniteDuration = healthCheckConfig.getDuration("timeout", MILLISECONDS).millis

  val healthCheckCql: String = healthCheckConfig.getString("health-check-cql")
}
