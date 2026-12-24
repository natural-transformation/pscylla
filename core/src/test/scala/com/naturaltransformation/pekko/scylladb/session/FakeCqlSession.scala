/*
 * Copyright 2026 Natural Transformation BV
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.naturaltransformation.pekko.scylladb.session

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.Future
import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql._
import com.datastax.oss.driver.api.core.metadata.Metadata

import com.naturaltransformation.pekko.scylladb.FakeDb

/** A statement with its values. They are given by position or by the name of the column. */
final case class FakeStatement(cql: String, values: List[Any] = Nil, columns: Map[String, Any] = Map.empty)

/** What was sent to the server in one go. Only a batch can have more than one statement. */
final case class FakeRequest(
  statements: List[FakeStatement],
  profile: Option[String] = None,
  batch: Option[BatchType] = None,
  timestamp: Option[Long] = None
)

/**
 * A driver session without a database. It remembers what it was asked to do.
 *
 * Only the methods that the plugin uses work. The others throw an `UnsupportedOperationException`.
 *
 * @param answer gives the result of a request. By default that is a result without rows.
 */
final class FakeCqlSession(answer: FakeRequest => Future[AsyncResultSet] = _ => Future.successful(FakeDb.pages(Nil))) {
  import FakeCqlSession._

  private val prepareCalls = new ConcurrentLinkedQueue[String]
  private val requestCalls = new ConcurrentLinkedQueue[FakeRequest]
  private val closeCalls   = new AtomicInteger

  // The driver uses its configuration when this is null.
  @volatile private var schemaMetadata: Option[Boolean] = None

  /** Fails the statements that are prepared from now on. */
  @volatile var failPrepare: Option[Throwable] = None

  def prepared: List[String]                 = prepareCalls.asScala.toList
  def requests: List[FakeRequest]            = requestCalls.asScala.toList
  def timesClosed: Int                       = closeCalls.get
  def schemaMetadataEnabled: Option[Boolean] = schemaMetadata

  /** All statements that were sent, also those in batches. */
  def statements: List[FakeStatement] = requests.flatMap(_.statements)

  val session: CqlSession = proxy[CqlSession](classOf[CqlSession]) {
    case ("executeAsync", List(cql: String))             => send(FakeRequest(List(FakeStatement(cql))))
    case ("executeAsync", List(statement: Statement[?])) => send(requestOf(statement))
    case ("prepareAsync", List(cql: String))             =>
      prepareCalls.add(cql)
      failPrepare.fold(Future.successful(preparedStatement(cql)))(Future.failed(_)).asJava
    // The creation of tables waits until all nodes know them. There are no nodes here.
    case ("getMetadata", Nil) =>
      proxy[Metadata](classOf[Metadata]) { case ("getNodes", Nil) => java.util.Collections.emptyMap() }
    case ("closeAsync", Nil) =>
      closeCalls.incrementAndGet()
      Future.successful(null).asJava
    case ("setSchemaMetadataEnabled", List(enabled)) =>
      schemaMetadata = Option(enabled).map(_ == java.lang.Boolean.TRUE)
      Future.successful(null).asJava
  }

  private def send(request: FakeRequest): AnyRef = {
    requestCalls.add(request)
    answer(request).asJava
  }
}

object FakeCqlSession {

  /** What a [[FakeCqlSession]] needs to know about its own bound statements. */
  trait HasRequest {
    def request: FakeRequest
  }

  private def requestOf(statement: Statement[?]): FakeRequest = statement match {
    case bound: HasRequest       => bound.request
    case simple: SimpleStatement =>
      FakeRequest(
        List(FakeStatement(simple.getQuery, simple.getPositionalValues.asScala.toList)),
        Option(simple.getExecutionProfileName)
      )
    case batch: BatchStatement =>
      FakeRequest(
        batch.asScala.toList.flatMap(requestOf(_).statements),
        Option(batch.getExecutionProfileName),
        Some(batch.getBatchType)
      )
    case other => throw new UnsupportedOperationException(other.getClass.getName)
  }

  private def preparedStatement(cql: String): PreparedStatement =
    proxy[PreparedStatement](classOf[PreparedStatement]) { case ("bind", List(values: Array[AnyRef])) =>
      boundStatement(FakeRequest(List(FakeStatement(cql, values.toList))))
    }

  /** Like the one of the driver this is immutable. A setter returns a new statement. */
  private def boundStatement(request: FakeRequest): BoundStatement =
    proxy[BoundStatement](classOf[BoundStatement], classOf[HasRequest]) {
      case ("request", Nil) => request
      // A batch looks at these when a statement is added.
      case ("getConsistencyLevel" | "getSerialConsistencyLevel", Nil) => null
      case ("setExecutionProfileName", List(name: String))            => boundStatement(request.copy(profile = Some(name)))
      case ("setQueryTimestamp", List(time: java.lang.Long))          =>
        boundStatement(request.copy(timestamp = Some(time.longValue)))
      case ("setTimeout" | "setIdempotent", List(_))                                       => boundStatement(request)
      case ("setToNull", List(column: String))                                             => withValue(request, column, null)
      case (setter, (column: String) :: value :: _) if setter.matches("set[A-Z][A-Za-z]+") =>
        withValue(request, column, value)
    }

  private def withValue(request: FakeRequest, column: String, value: Any): BoundStatement =
    boundStatement(request.copy(statements = request.statements.map { statement =>
      statement.copy(columns = statement.columns.updated(column, value))
    }))

  /** Implements interfaces with a function that gets the name and the arguments of the called method. */
  private def proxy[T](interfaces: Class[?]*)(call: PartialFunction[(String, List[AnyRef]), AnyRef]): T = {
    val handler: InvocationHandler = (self: Any, method: Method, args: Array[AnyRef]) =>
      (method.getName, Option(args).fold(List.empty[AnyRef])(_.toList)) match {
        case ("toString", Nil)       => s"fake ${interfaces.head.getSimpleName}"
        case ("hashCode", Nil)       => Int.box(System.identityHashCode(self))
        case ("equals", List(other)) => Boolean.box(self.asInstanceOf[AnyRef] eq other)
        case other                   => call.applyOrElse(other, unsupported)
      }
    Proxy.newProxyInstance(getClass.getClassLoader, interfaces.toArray, handler).asInstanceOf[T]
  }

  private def unsupported(call: (String, List[AnyRef])): Nothing =
    throw new UnsupportedOperationException(call.toString)
}
