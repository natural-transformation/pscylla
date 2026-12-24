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

package com.naturaltransformation.pekko.scylladb.journal

import com.datastax.oss.driver.api.core.cql.Row

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TestEntity}

import org.apache.pekko.actor.ActorRef
import org.apache.pekko.persistence.SaveSnapshotSuccess

import org.scalatest.time.{Minutes, Span}

object JournalSuite {

  /** For suites that don't use tags. It saves three tables. A busy server needs some seconds for each of them. */
  val withoutTags: String = "pekko.persistence.scylladb.events-by-tag.enabled = off\n"
}

/**
 * Base class of the suites about the journal.
 *
 * Most tests name an event after its sequence number. So a wrong event, a wrong order and a wrong number are all easy
 * to see.
 */
abstract class JournalSuite(overrides: String = "") extends ScyllaSpec(overrides) {

  override protected def beforeAll(): Unit = {
    // ScyllaDB changes the schema one statement at a time. When many suites start on a busy server, the last one has to
    // wait for some minutes.
    queries.initialize().futureValue(timeout(Span(5, Minutes)))
    super.beforeAll()
  }

  def event(sequenceNr: Long): String = s"e-$sequenceNr"

  def events(sequenceNrs: Seq[Int]): List[String] = sequenceNrs.map(nr => event(nr.toLong)).toList

  /** What a persistent actor sees that replays all events. */
  def allReplayed(count: Int): TestEntity.State = TestEntity.State(events(1 to count), count, count.toLong)

  /** Persists the events in one atomic write. */
  def persistAll(entity: ActorRef, newEvents: Seq[Any]): Unit = {
    entity ! TestEntity.PersistAll(newEvents)
    expectMsg(TestEntity.Persisted)
  }

  /** Persists the events without waiting for each of them. */
  def persistAsync(entity: ActorRef, newEvents: Seq[Any]): Unit = {
    entity ! TestEntity.PersistAsync(newEvents)
    expectMsg(TestEntity.Persisted)
  }

  def takeSnapshot(entity: ActorRef): Unit = {
    entity ! TestEntity.TakeSnapshot
    expectMsgType[SaveSnapshotSuccess]
  }

  // ---- what is in the database ----

  /** The rows of a persistence id in the messages table, ordered by sequence number. */
  def rowsOf(pid: String): List[Row] =
    cql(s"SELECT * FROM $keyspace.messages WHERE persistence_id = ? ALLOW FILTERING", pid)
      .sortBy(_.getLong("sequence_nr"))

  /** The sequence numbers in each partition of a persistence id. */
  def partitionsOf(pid: String): Map[Long, List[Long]] =
    rowsOf(pid).groupMap(_.getLong("partition_nr"))(_.getLong("sequence_nr"))
}
