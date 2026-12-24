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
import scala.util.{Failure, Success}

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, BoundStatement, PreparedStatement, Row, Statement}

import com.naturaltransformation.pekko.scylladb.FutureDone
import com.naturaltransformation.pekko.scylladb.util.RetryableFutureEval

import org.apache.pekko.actor.{ActorSystem, NoSerializationVerificationNeeded}
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.{Done, NotUsed}

/**
 * Data Access Object for ScyllaDB. The statements are expressed in
 * [[https://docs.scylladb.com/manual/stable/cql/ CQL]] syntax.
 *
 * All methods are non-blocking. The connection is opened on first use. If that fails, the next use tries again.
 *
 * Get an instance from the read journal: `queries.session`. It has the connection that the plugin uses, and it is closed
 * when the actor system ends.
 *
 * @param connect opens the driver session, and prepares it for use, for example by creating tables
 */
final class ScyllaSession private[scylladb] (connect: () => Future[CqlSession])(implicit
  system: ActorSystem,
  ec: ExecutionContext
) extends NoSerializationVerificationNeeded {

  private val connection = RetryableFutureEval(connect)

  /**
   * The session of the underlying [[https://java-driver.docs.scylladb.com/ ScyllaDB Java driver]].
   * Can be used in case you need to do something that is not provided by the API exposed by this class.
   * Be careful to not use blocking calls.
   */
  def underlying(): Future[CqlSession] = connection.futureResult()

  /**
   * Execute a command to manage database resources, like create, replace, alter, and drop tables.
   *
   * The returned `Future` is completed when the command is done, or if the statement fails.
   */
  def executeDDL(stmt: String): Future[Done] =
    underlying().flatMap(_.executeAsync(stmt).asScala).map(_ => Done)

  /** Create a `PreparedStatement` that can be bound and used in `executeWrite` or `select` multiple times. */
  def prepare(stmt: String): Future[PreparedStatement] =
    underlying().flatMap(_.prepareAsync(stmt).asScala)

  /** INTERNAL API: prepares the statement on first use. After a failure the next use tries again. */
  private[scylladb] def prepareOnce(stmt: String): RetryableFutureEval[PreparedStatement] =
    RetryableFutureEval(() => prepare(stmt))

  /**
   * Execute one statement, or a batch of statements. First you must `prepare` the statement and bind its parameters.
   *
   * The returned `Future` is completed when the statement has been successfully executed, or if it fails.
   */
  def executeWrite(stmt: Statement[?]): Future[Done] =
    firstPage(stmt).map(_ => Done)

  /** Prepare, bind and execute one statement in one go. */
  def executeWrite(stmt: String, bindValues: AnyRef*): Future[Done] =
    bind(stmt, bindValues).flatMap(b => executeWrite(b))

  /**
   * Execute a select statement. First you must `prepare` the statement and bind its parameters.
   *
   * Note that you have to connect a `Sink` that consumes the messages from this `Source` and then `run` the stream.
   */
  def select(stmt: Statement[?]): Source[Row, NotUsed] =
    Pages.rows(() => firstPage(stmt))

  /** Prepare, bind and execute a select statement in one go. */
  def select(stmt: String, bindValues: AnyRef*): Source[Row, NotUsed] =
    Pages.rows(() => bind(stmt, bindValues).flatMap(firstPage(_)))

  /**
   * Execute a select statement and collect all rows. Only use this method when you know that the result
   * is small, e.g. includes a `LIMIT` clause. Otherwise you should use the `select` method that returns a `Source`.
   */
  def selectAll(stmt: Statement[?]): Future[Seq[Row]] =
    select(stmt).runWith(Sink.seq)(Materializer.matFromSystem(system))

  /** Prepare, bind and execute a select statement in one go, and collect all rows. Only for small results. */
  def selectAll(stmt: String, bindValues: AnyRef*): Future[Seq[Row]] =
    bind(stmt, bindValues).flatMap(b => selectAll(b))

  /** Execute a select statement. The returned `Future` is completed with the first row, if any. */
  def selectOne(stmt: Statement[?]): Future[Option[Row]] =
    firstPage(stmt).flatMap(Pages.firstRow)

  /** Prepare, bind and execute a select statement in one go. Returns the first row, if any. */
  def selectOne(stmt: String, bindValues: AnyRef*): Future[Option[Row]] =
    bind(stmt, bindValues).flatMap(b => selectOne(b))

  /**
   * INTERNAL API: closes the underlying session, if it was opened. The journal, the snapshot store and the queries can't
   * work after that.
   *
   * @param executionContext when used after actor system termination, a different execution context must be provided
   */
  private[scylladb] def close(executionContext: ExecutionContext): Future[Done] =
    connection.current.fold(FutureDone) { connecting =>
      connecting.transformWith {
        case Success(session) => session.closeAsync().asScala.map(_ => Done)(executionContext)
        case Failure(_)       => FutureDone // it could not be opened
      }(executionContext)
    }

  /** INTERNAL API: the first page of the result. Read the other pages with [[Pages]]. */
  private[scylladb] def firstPage(stmt: Statement[?]): Future[AsyncResultSet] =
    underlying().flatMap(session => session.executeAsync(stmt).asScala)

  private def bind(stmt: String, bindValues: Seq[AnyRef]): Future[BoundStatement] =
    prepare(stmt).map(_.bind(bindValues: _*))
}
