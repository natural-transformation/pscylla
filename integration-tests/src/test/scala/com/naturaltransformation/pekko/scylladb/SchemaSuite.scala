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

import scala.concurrent.Await
import scala.concurrent.duration._

import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.journal.{JournalSuite, ObservedEntity}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.persistence.SaveSnapshotSuccess
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.testkit.TestProbe

import org.scalatest.time.{Seconds, Span}

/** Base class of the suites about creating keyspaces and tables. */
abstract class SchemaSuite extends JournalSuite {

  /** Leaves out the tables of optional features. A busy server needs long to create a table. */
  val fewTables: String = """
    pekko.persistence.scylladb.events-by-tag.enabled = off
    pekko.persistence.scylladb.journal.support-all-persistence-ids = off
  """

  /** Runs a test with one or more nodes that use new keyspaces. Removes everything afterwards. */
  def withNodes(count: Int, overrides: String = "")(test: (String, Seq[ActorSystem]) => Unit): Unit = {
    val newKeyspace = TestConfig.uniqueKeyspace(getClass)
    val config      = ConfigFactory
      .parseString(overrides)
      .withFallback(TestConfig.forKeyspace(newKeyspace))
      .withFallback(ConfigFactory.load())
    val nodes = Seq.fill(count)(ActorSystem(getClass.getSimpleName, config))
    try test(newKeyspace, nodes)
    finally {
      nodes.foreach(_.terminate())
      nodes.foreach(node => Await.ready(node.whenTerminated, 60.seconds))
      patiently(TestConfig.dropKeyspace(newKeyspace))
    }
  }

  /** Tries again as long as the server needs too much time for a change of the schema. */
  private def patiently[T](change: => T): T =
    eventually(timeout(Span(150, Seconds)), interval(Span(1, Seconds)))(change)

  /**
   * Waits until a node can use the plugin. Its first attempts may fail when the server needs very long to create
   * everything. In the end it has to work.
   */
  def eventuallyUse(node: ActorSystem): Unit = patiently(use(node))

  /** Persists events and a snapshot. That needs the tables for events, tags and snapshots. */
  private def use(node: ActorSystem): Unit = {
    val probe  = TestProbe()(node)
    val entity = node.actorOf(ObservedEntity.props(newPid(), probe.ref))
    entity.tell(TestEntity.PersistAll(List("one", Tagged("two", Set("tag")))), probe.ref)
    entity.tell(TestEntity.TakeSnapshot, probe.ref)
    // If the actor fails, it tells the probe about that instead.
    probe.expectMsg(60.seconds, TestEntity.Persisted)
    probe.expectMsgType[SaveSnapshotSuccess](60.seconds)
    node.stop(entity)
  }
}
