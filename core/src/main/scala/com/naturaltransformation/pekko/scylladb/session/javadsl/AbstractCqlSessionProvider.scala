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

package com.naturaltransformation.pekko.scylladb.session.javadsl

import java.util.concurrent.{ CompletionStage, Executor }

import scala.concurrent.{ ExecutionContext, Future }
import scala.jdk.FutureConverters._

import com.datastax.oss.driver.api.core.CqlSession

import com.naturaltransformation.pekko.scylladb.session.CqlSessionProvider

/**
 * Java API: base class for implementing a `CqlSessionProvider` in Java, using an `Executor` and returning a
 * `CompletionStage`. Configure your implementation with the `session-provider` property.
 */
abstract class AbstractCqlSessionProvider extends CqlSessionProvider {

  /**
   * Create the `CqlSession`.
   *
   * @param executor executor to use for asynchronous callbacks
   */
  def connect(executor: Executor): CompletionStage[CqlSession]

  final override def connect()(implicit ec: ExecutionContext): Future[CqlSession] =
    connect((task: Runnable) => ec.execute(task)).asScala
}
