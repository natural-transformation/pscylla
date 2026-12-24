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

import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

import com.naturaltransformation.pekko.scylladb.journal.JournalStatus
import com.naturaltransformation.pekko.scylladb.{PluginContext, PluginSettings}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.event.Logging
import org.apache.pekko.pattern.timeout

/**
 * Checks that the database answers, and that the journal has not stopped because of an unexpected error.
 *
 * It can be used with the health checks of Pekko Management. Add it to `pekko.management.health-checks`.
 */
final class ScyllaHealthCheck(system: ActorSystem) extends (() => Future[Boolean]) {

  private val log      = Logging(system, classOf[ScyllaHealthCheck])
  private val settings = PluginSettings(system).healthCheckSettings
  private val plugin   = new PluginContext(system, settings.pluginLocation)

  private implicit val ec: ExecutionContext =
    system.dispatchers.lookup(s"${settings.pluginLocation}.journal.plugin-dispatcher")

  override def apply(): Future[Boolean] =
    if (JournalStatus(system).hasStopped(plugin.configPath)) {
      log.warning("Failed health check, because the journal has stopped. The ActorSystem must be restarted.")
      Future.successful(false)
    } else
      timeout(settings.timeout, system.scheduler)(plugin.session.selectOne(settings.healthCheckCql))
        .map(_ => true)
        .recover { case NonFatal(e) =>
          log.warning("Failed to execute health check due to: {}", e)
          false
        }
}
