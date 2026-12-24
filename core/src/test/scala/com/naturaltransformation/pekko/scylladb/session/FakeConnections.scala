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

import java.util.concurrent.ConcurrentLinkedQueue

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.AsyncResultSet
import com.typesafe.config.{Config, ConfigFactory}

import com.naturaltransformation.pekko.scylladb.FakeDb

import org.apache.pekko.actor.{ActorSystem, ExtendedActorSystem, Extension, ExtensionId}

/** The connections that an actor system has opened with the [[FakeSessionProvider]]. */
final class FakeConnections extends Extension {
  private val drivers = new ConcurrentLinkedQueue[FakeCqlSession]

  /** Opening a connection waits for this. */
  @volatile var ready: Future[Any] = Future.unit

  /** Opening a connection throws this. */
  @volatile var broken: Option[Throwable] = None

  /** Gives the results of all requests. */
  @volatile var answer: FakeRequest => Future[AsyncResultSet] = _ => Future.successful(FakeDb.pages(Nil))

  def all: List[FakeCqlSession] = drivers.asScala.toList

  def open()(implicit ec: ExecutionContext): Future[CqlSession] = {
    broken.foreach(throw _)
    val driver = new FakeCqlSession(request => answer(request))
    drivers.add(driver)
    ready.map(_ => driver.session)
  }
}

object FakeConnections extends ExtensionId[FakeConnections] {
  override def createExtension(system: ExtendedActorSystem): FakeConnections = new FakeConnections

  /** An actor system with this configuration doesn't need a database. */
  val config: Config =
    ConfigFactory.parseString(
      s"pekko.persistence.scylladb.session-provider = \"${classOf[FakeSessionProvider].getName}\""
    )
}

final class FakeSessionProvider(system: ActorSystem) extends CqlSessionProvider {
  override def connect()(implicit ec: ExecutionContext): Future[CqlSession] = FakeConnections(system).open()
}
