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

import java.util.concurrent.ConcurrentHashMap

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.CqlSession

import org.apache.pekko.Done
import org.apache.pekko.actor.{ExtendedActorSystem, Extension, ExtensionId, ExtensionIdProvider}
import org.apache.pekko.event.Logging

/**
 * INTERNAL API
 *
 * This registry makes it possible to share sessions between multiple use sites in the same `ActorSystem`.
 * The journal, the queries and the snapshot store of one plugin configuration share one session.
 */
private[scylladb] object ScyllaSessionRegistry extends ExtensionId[ScyllaSessionRegistry] with ExtensionIdProvider {

  override def createExtension(system: ExtendedActorSystem): ScyllaSessionRegistry =
    new ScyllaSessionRegistry(system)

  override def lookup: ExtensionId[ScyllaSessionRegistry] = this
}

private[scylladb] final class ScyllaSessionRegistry(system: ExtendedActorSystem) extends Extension {

  private val log      = Logging(system, classOf[ScyllaSession])
  private val sessions = new ConcurrentHashMap[String, ScyllaSession]

  /**
   * Get an existing session or start a new one with the given settings.
   *
   * Sessions in the session registry are closed after actor system termination. Don't close them yourself.
   *
   * @param configPath the path of the plugin configuration, e.g. `pekko.persistence.scylladb`
   */
  def sessionFor(configPath: String): ScyllaSession =
    sessionFor(configPath, _ => Future.successful(Done))

  /**
   * Get an existing session or start a new one with the given settings.
   *
   * The `init` function is performed when the session is opened, before any other statement. If `sessionFor`
   * is called from multiple places with different `init` functions, only the first one is used.
   */
  def sessionFor(configPath: String, init: CqlSession => Future[Done]): ScyllaSession =
    sessions.computeIfAbsent(configPath, _ => createSession(configPath, init))

  private def createSession(configPath: String, init: CqlSession => Future[Done]): ScyllaSession = {
    val config                        = system.settings.config.getConfig(configPath)
    val provider                      = CqlSessionProvider(system, config)
    implicit val ec: ExecutionContext = system.dispatchers.lookup(config.getString("session-dispatcher"))

    def connect(): Future[CqlSession] = {
      log.debug("Opening ScyllaDB session [{}]", configPath)
      // Both functions may also throw. Handle that in the same way as a failed Future.
      val opened = Future.delegate(provider.connect()).flatMap { session =>
        // A later attempt opens a new session, so don't leak this one.
        Future.delegate(init(session)).map(_ => session).recoverWith { case e =>
          session.closeAsync()
          Future.failed(e)
        }
      }
      opened.failed.foreach(e => log.error(e, "Failed to open ScyllaDB session [{}]", configPath))
      opened
    }

    new ScyllaSession(() => connect())(system, ec)
  }

  // The dispatchers of the actor system are gone by then, so use the global one.
  system.whenTerminated.foreach { _ =>
    sessions.values().asScala.foreach(_.close(ExecutionContext.global))
  }(ExecutionContext.global)
}
