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

package com.naturaltransformation.pekko.scylladb.session.javadsl

import java.util.concurrent.CompletionStage
import java.util.{List => JList, Optional}

import scala.annotation.varargs
import scala.concurrent.ExecutionContext
import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._
import scala.jdk.OptionConverters._

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.{PreparedStatement, Row, Statement}

import com.naturaltransformation.pekko.scylladb.session.{ScyllaSession => ScalaSession}

import org.apache.pekko.stream.javadsl.Source
import org.apache.pekko.{Done, NotUsed}

/** Java API: Data Access Object for ScyllaDB. See the Scala `ScyllaSession` for what the methods do. */
final class ScyllaSession(delegate: ScalaSession) {

  private implicit val ec: ExecutionContext = ExecutionContext.parasitic

  /** The session of the underlying driver. Be careful to not use blocking calls. */
  def underlying(): CompletionStage[CqlSession] = delegate.underlying().asJava

  def executeDDL(stmt: String): CompletionStage[Done] = delegate.executeDDL(stmt).asJava

  def prepare(stmt: String): CompletionStage[PreparedStatement] = delegate.prepare(stmt).asJava

  def executeWrite(stmt: Statement[?]): CompletionStage[Done] = delegate.executeWrite(stmt).asJava

  @varargs
  def executeWrite(stmt: String, bindValues: AnyRef*): CompletionStage[Done] =
    delegate.executeWrite(stmt, bindValues: _*).asJava

  def select(stmt: Statement[?]): Source[Row, NotUsed] = delegate.select(stmt).asJava

  @varargs
  def select(stmt: String, bindValues: AnyRef*): Source[Row, NotUsed] = delegate.select(stmt, bindValues: _*).asJava

  def selectAll(stmt: Statement[?]): CompletionStage[JList[Row]] = delegate.selectAll(stmt).map(_.asJava).asJava

  @varargs
  def selectAll(stmt: String, bindValues: AnyRef*): CompletionStage[JList[Row]] =
    delegate.selectAll(stmt, bindValues: _*).map(_.asJava).asJava

  def selectOne(stmt: Statement[?]): CompletionStage[Optional[Row]] = delegate.selectOne(stmt).map(_.toJava).asJava

  @varargs
  def selectOne(stmt: String, bindValues: AnyRef*): CompletionStage[Optional[Row]] =
    delegate.selectOne(stmt, bindValues: _*).map(_.toJava).asJava
}
