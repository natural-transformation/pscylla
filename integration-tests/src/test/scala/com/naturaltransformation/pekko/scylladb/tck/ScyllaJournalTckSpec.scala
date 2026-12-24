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

package com.naturaltransformation.pekko.scylladb.tck

import scala.concurrent.Await
import scala.concurrent.duration._

import com.typesafe.config.{Config, ConfigFactory}

import com.naturaltransformation.pekko.scylladb.TestConfig
import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.persistence.CapabilityFlag
import org.apache.pekko.persistence.journal.{JournalPerfSpec, JournalSpec}
import org.apache.pekko.persistence.query.PersistenceQuery

/** Runs the compatibility tests of Pekko Persistence. */
abstract class JournalTck(keyspace: String, overrides: String)
    extends JournalSpec(JournalTck.config(keyspace, overrides)) {

  // Rejecting an event would leave a gap in the sequence numbers. The journal fails the write instead.
  override protected def supportsRejectingNonSerializableObjects: CapabilityFlag = false

  override protected def supportsSerialization: CapabilityFlag = true

  override protected def supportsMetadata: CapabilityFlag = true

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    JournalTck.createTables(system)
  }

  override protected def afterAll(): Unit = {
    super.afterAll()
    TestConfig.dropKeyspace(keyspace)
  }
}

object JournalTck {

  /** The first test waits not longer than for any other write. On a busy server creating the tables takes much longer. */
  def createTables(system: ActorSystem): Unit =
    Await.result(
      PersistenceQuery(system).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier).initialize(),
      5.minutes
    )

  def config(keyspace: String, overrides: String): Config =
    ConfigFactory
      .parseString(overrides)
      .withFallback(TestConfig.forKeyspace(keyspace))
      .withFallback(ConfigFactory.load())
}

/** With tablets, which is the default. */
class ScyllaJournalTckSpec extends JournalTck(TestConfig.uniqueKeyspace(classOf[ScyllaJournalTckSpec]), "")

/** With vnodes instead of tablets. */
class ScyllaJournalVnodesTckSpec
    extends JournalTck(
      TestConfig.uniqueKeyspace(classOf[ScyllaJournalVnodesTckSpec]),
      """
      pekko.persistence.scylladb.journal.tablets = off
      pekko.persistence.scylladb.snapshot.tablets = off
      """
    )

/** With partitions so small that every write is close to a partition boundary. */
class ScyllaJournalSmallPartitionsTckSpec
    extends JournalTck(
      TestConfig.uniqueKeyspace(classOf[ScyllaJournalSmallPartitionsTckSpec]),
      "pekko.persistence.scylladb.journal.target-partition-size = 3"
    )

/** Without the tables of optional features. */
class ScyllaJournalMinimalTckSpec
    extends JournalTck(
      TestConfig.uniqueKeyspace(classOf[ScyllaJournalMinimalTckSpec]),
      """
      pekko.persistence.scylladb.events-by-tag.enabled = off
      pekko.persistence.scylladb.journal.support-all-persistence-ids = off
      """
    )

class ScyllaJournalPerfTckSpec private (keyspace: String)
    extends JournalPerfSpec(JournalTck.config(keyspace, "pekko.loglevel = INFO")) {

  def this() = this(TestConfig.uniqueKeyspace(classOf[ScyllaJournalPerfTckSpec]))

  override protected def supportsRejectingNonSerializableObjects: CapabilityFlag = false

  // This is a check that nothing is terribly slow. It is not a benchmark.
  override def eventsCount: Int = 500

  override def awaitDurationMillis: Long = 60.seconds.toMillis

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    JournalTck.createTables(system)
  }

  override protected def afterAll(): Unit = {
    super.afterAll()
    TestConfig.dropKeyspace(keyspace)
  }
}
