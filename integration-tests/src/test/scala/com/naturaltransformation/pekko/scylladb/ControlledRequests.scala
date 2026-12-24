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

package com.naturaltransformation.pekko.scylladb

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import java.util.concurrent.{CompletableFuture, CompletionStage, ConcurrentHashMap, TimeUnit}

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.cql._
import com.datastax.oss.driver.api.core.{CqlSession, DriverTimeoutException}
import com.typesafe.config.Config

import com.naturaltransformation.pekko.scylladb.session.DefaultSessionProvider

import org.apache.pekko.actor.ActorSystem

import org.scalatest.{Outcome, TestSuite}

/**
 * Lets a suite decide when its requests are sent to the server, and when their answers arrive. So a test can force a
 * certain order of requests, and doesn't depend on the speed of the machine. Requests can also fail.
 *
 * Add [[ControlledRequests.config]] to the configuration of the suite. All its actor systems use the same rule.
 */
trait ControlledRequests extends TestSuite { this: ScyllaSpec =>
  import ControlledRequests._

  /** Uses a rule during a test. Requests for which it isn't defined are sent as usual. */
  def withRule[T](rule: Rule)(test: => T): T = {
    rules.put(system.name, rule)
    try test
    finally rules.remove(system.name)
  }

  // A test that has failed can leave messages behind. They must not disturb the next one.
  override protected def withFixture(test: NoArgTest): Outcome = {
    receiveWhile(max = 5.seconds, idle = 100.millis) { case _ => () }
    super.withFixture(test)
  }
}

object ControlledRequests {

  /** Sends a request. */
  type Send = () => CompletionStage[AsyncResultSet]

  /** Changes how a request is sent, given its CQL and the statement. */
  type Rule = PartialFunction[(String, Statement[?]), Send => Send]

  /** Something that has happened. */
  type Signal = CompletableFuture[Unit]

  // The systems of a suite have its name. Suites run at the same time, so each of them needs a rule of its own.
  private val rules = new ConcurrentHashMap[String, Rule]

  val config: String =
    s"""pekko.persistence.scylladb.session-provider = "${classOf[ControlledSessionProvider].getName}"\n"""

  def signal(): Signal = new CompletableFuture[Unit]

  /** Tells when the request has been executed. */
  def tell(done: Signal): Send => Send = send =>
    () =>
      send().thenApply { (rs: AsyncResultSet) =>
        done.complete(())
        rs
      }

  def sendAfter(start: Signal): Send => Send = send => () => start.thenCompose((_: Unit) => send())

  def sendLater(delay: FiniteDuration): Send => Send = send =>
    () => {
      val later = CompletableFuture.delayedExecutor(delay.toMillis, TimeUnit.MILLISECONDS)
      CompletableFuture.supplyAsync(() => (), later).thenCompose((_: Unit) => send())
    }

  /** The request is sent right away, but the plugin has to wait for the answer. */
  def answerAfter(arrive: Signal): Send => Send = send =>
    () => send().thenCombine(arrive, (rs: AsyncResultSet, _: Unit) => rs)

  /** The request is not sent. The plugin gets the error of the driver for a request without an answer. */
  val noAnswer: Send => Send =
    _ => () => CompletableFuture.failedFuture(new DriverTimeoutException("Query timed out after PT11S"))

  private def cqlOf(statement: Statement[?]): String = statement match {
    case bound: BoundStatement   => bound.getPreparedStatement.getQuery
    case simple: SimpleStatement => simple.getQuery
    case batch: BatchStatement   => batch.asScala.toList.map(cqlOf(_)).mkString("; ")
    case _                       => ""
  }

  /** The normal driver session, but the requests follow the rule of the suite. */
  private[scylladb] class ControlledSessionProvider(system: ActorSystem, config: Config)
      extends DefaultSessionProvider(system, config) {

    override def connect()(implicit ec: ExecutionContext): Future[CqlSession] = super.connect().map(control)

    private def control(session: CqlSession): CqlSession = {
      def invoke(method: Method, args: Array[AnyRef]): AnyRef =
        try method.invoke(session, args: _*)
        catch { case e: InvocationTargetException => throw e.getCause }

      val handler: InvocationHandler = (_: Any, method: Method, args: Array[AnyRef]) =>
        (method.getName, Option(args).fold(List.empty[AnyRef])(_.toList)) match {
          case ("executeAsync", List(statement: Statement[?])) =>
            val send: Send = () => invoke(method, args).asInstanceOf[CompletionStage[AsyncResultSet]]
            Option(rules.get(system.name)).flatMap(_.lift(cqlOf(statement) -> statement)).fold(send)(_(send))()
          case (_, values) => invoke(method, values.toArray)
        }
      Proxy.newProxyInstance(getClass.getClassLoader, Array(classOf[CqlSession]), handler).asInstanceOf[CqlSession]
    }
  }
}
