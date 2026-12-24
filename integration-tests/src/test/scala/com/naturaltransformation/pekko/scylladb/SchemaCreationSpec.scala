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
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.concurrent.{blocking, ExecutionContext, Future}

import com.datastax.oss.driver.api.core.{CqlSession, DriverTimeoutException}
import com.typesafe.config.Config

import com.naturaltransformation.pekko.scylladb.journal.ObservedEntity
import com.naturaltransformation.pekko.scylladb.journal.ObservedEntity.RecoveryFailed
import com.naturaltransformation.pekko.scylladb.session.{CqlSessionProvider, DefaultSessionProvider}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.TestProbe

import org.scalatest.time.{Seconds, Span}

/** Creating keyspaces and tables when it doesn't go smoothly. */
class SchemaCreationSpec extends SchemaSuite {

  "Nodes that start at the same time without keyspaces and tables" must {
    "all work in the end, whichever of them creates what" in {
      withNodes(5) { (_, nodes) =>
        Future
          .traverse(nodes)(node => Future(blocking(eventuallyUse(node))))
          .futureValue(timeout(Span(180, Seconds)))
      }
    }
  }

  "A node" must {

    "create all tables, also when the driver doesn't wait long enough for some of them" in {
      val provider = classOf[ImpatientSessionProvider].getName
      withNodes(1, s"""pekko.persistence.scylladb.session-provider = "$provider"""") { (_, nodes) =>
        eventuallyUse(nodes.head)
      }
    }
  }

  "Without automatic creation the plugin" must {

    "fail as long as there are no tables, and work as soon as they are there" in {
      val overrides = """
        pekko.persistence.scylladb {
          journal { keyspace-autocreate = off, tables-autocreate = off }
          snapshot { keyspace-autocreate = off, tables-autocreate = off }
        }
      """
      withNodes(1, overrides) { (name, nodes) =>
        val node     = nodes.head
        val observer = TestProbe()(node)
        node.actorOf(ObservedEntity.props(newPid(), observer.ref))
        observer.expectMsgType[RecoveryFailed](60.seconds)
        cql("SELECT * FROM system_schema.keyspaces WHERE keyspace_name = ?", name) shouldBe empty

        // This is how an administrator gets the statements.
        val schema = new ScyllaSchema(node)
        cql(schema.createJournalKeyspaceStatement)
        schema.createJournalTablesStatements.foreach(cql(_))
        cql(schema.createSnapshotKeyspaceStatement)
        schema.createSnapshotTablesStatements.foreach(cql(_))
        // The node doesn't have to be restarted.
        eventuallyUse(node)
      }
    }
  }
}

/** Every third statement that creates something fails, as if the server was too slow. */
class ImpatientSessionProvider(system: ActorSystem, config: Config) extends CqlSessionProvider {

  private val created = new AtomicInteger

  override def connect()(implicit ec: ExecutionContext): Future[CqlSession] =
    new DefaultSessionProvider(system, config).connect().map(impatient)

  private def impatient(session: CqlSession): CqlSession = {
    val handler: InvocationHandler = (_: Any, method: Method, args: Array[AnyRef]) =>
      args match {
        case Array(statement: String) if statement.startsWith("CREATE") && created.incrementAndGet() % 3 == 0 =>
          CompletableFuture.failedFuture(new DriverTimeoutException("the test doesn't want to wait"))
        case _ =>
          try method.invoke(session, args: _*)
          catch { case e: InvocationTargetException => throw e.getCause }
      }
    Proxy.newProxyInstance(getClass.getClassLoader, Array(classOf[CqlSession]), handler).asInstanceOf[CqlSession]
  }
}
