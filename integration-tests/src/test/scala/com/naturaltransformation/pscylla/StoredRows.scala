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

package com.naturaltransformation.pscylla

import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pscylla.cleanup.{Cleanup, CleanupSettings}
import com.naturaltransformation.pscylla.query.scaladsl.ScyllaReadJournal

import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.persistence.SaveSnapshotSuccess
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.PersistenceQuery

import org.scalatest.time.{Seconds, Span}

/** Tables of the plugin as a whole, for tests of the tools that delete and rebuild them. */
trait StoredRows { this: ScyllaSpec =>

  /** All tables that the plugin has created, by their name without keyspace. */
  private lazy val tables: Map[String, String] =
    List(keyspace, s"${keyspace}_s").flatMap { name =>
      cql("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?", name)
        .map(_.getString("table_name"))
        .map(table => table -> s"$name.$table")
    }.toMap

  /** All rows of a persistence id, by table. Tables without such rows are left out. */
  def stored(pid: String): Map[String, List[String]] =
    tables.map { case (name, table) =>
      name -> cql(s"SELECT * FROM $table")
        .filter(_.getString("persistence_id") == pid)
        .map(_.getFormattedContents)
        .sorted
    }.filter { case (_, rows) => rows.nonEmpty }

  /** The sequence numbers of the rows in the messages table, in order. */
  def storedSequenceNrs(pid: String): List[Long] =
    cql(s"SELECT persistence_id, sequence_nr FROM $keyspace.messages")
      .filter(_.getString("persistence_id") == pid)
      .map(_.getLong("sequence_nr"))
      .sorted

  /** The events that a query of the tag finds, for one persistence id, and their numbers within the tag. */
  def taggedEvents(pid: String, tag: String): List[(Long, Long)] =
    cql(s"SELECT persistence_id, tag_name, sequence_nr, tag_pid_sequence_nr FROM $keyspace.tag_views")
      .filter(row => row.getString("persistence_id") == pid && row.getString("tag_name") == tag)
      .map(row => row.getLong("sequence_nr") -> row.getLong("tag_pid_sequence_nr"))
      .sorted

  /**
   * Waits until the journal has saved how far the tags have been written. It does that some time after the events, and
   * a tool that runs at the same moment would be confused.
   */
  def awaitTagProgress(pid: String, tag: String, sequenceNr: Long): Unit =
    eventually(tagProgress(pid, tag) shouldBe Some(sequenceNr))

  /** The last event that is counted in the saved progress of a tag. None if there is no progress. */
  def tagProgress(pid: String, tag: String): Option[Long] =
    cql(
      s"SELECT sequence_nr FROM $keyspace.tag_write_progress WHERE persistence_id = ? AND tag = ?",
      pid,
      tag
    ).headOption
      .map(_.getLong("sequence_nr"))

  /** Marks what must not be used any more. None if nothing has been deleted. */
  def deletedTo(pid: String): Option[Long] =
    cql(s"SELECT deleted_to FROM $keyspace.metadata WHERE persistence_id = ?", pid).headOption
      .map(_.getLong("deleted_to"))

  /** Empties the table of all persistence ids. TRUNCATE would do the same, but it keeps the whole server busy. */
  def deleteAllPersistenceIds(): Unit =
    cql(s"SELECT persistence_id FROM $keyspace.all_persistence_ids").map(_.getString("persistence_id")).foreach { pid =>
      cql(s"DELETE FROM $keyspace.all_persistence_ids WHERE persistence_id = ?", pid)
    }

  /** The cleanup tool with the configured settings and some others. It is not a dry run, unless you want one. */
  def newCleanup(overrides: String = "", in: ActorSystem = system): Cleanup = {
    val config = ConfigFactory
      .parseString(overrides)
      .withFallback(ConfigFactory.parseString("dry-run = off, operation-timeout = 60s"))
      .withFallback(in.settings.config.getConfig("pekko.persistence.scylladb.cleanup"))
    new Cleanup(in, new CleanupSettings(config))
  }

  /**
   * Another node of the application, which is ready for use. The plugin creates the tables when it is used for the first
   * time. On a busy server that can take longer than a persistent actor waits.
   */
  def newReadySystem(overrides: String): ActorSystem = {
    val node = newSystem(overrides)
    initialize(node, ScyllaReadJournal.Identifier)
    node
  }

  /** Waits until a plugin has created its tables. */
  def initialize(node: ActorSystem, queryPluginId: String): Unit =
    PersistenceQuery(node)
      .readJournalFor[ScyllaReadJournal](queryPluginId)
      .initialize()
      .futureValue(timeout(Span(120, Seconds)))

  /** Runs a persistent actor, and stops it. It must not run at the same time as the tools. */
  def withEntity(pid: String)(use: ActorRef => Unit): Unit = {
    val entity = start(pid)
    use(entity)
    stop(entity)
  }

  def takeSnapshot(entity: ActorRef): Unit = {
    entity ! TestEntity.TakeSnapshot
    expectMsgType[SaveSnapshotSuccess]
  }

  /** Events with the names e-1, e-2 and so on, which have the given tags. */
  def tagged(from: Int, to: Int, tags: String*): Seq[Any] =
    (from to to).map(n => if (tags.isEmpty) s"e-$n" else Tagged(s"e-$n", tags.toSet))
}
