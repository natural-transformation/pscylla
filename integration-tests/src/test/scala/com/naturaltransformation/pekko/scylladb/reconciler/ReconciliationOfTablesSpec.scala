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

package com.naturaltransformation.pekko.scylladb.reconciler

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, BatchStatement, BatchType, SimpleStatement}
import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.{ScyllaDb, ScyllaSpec, StoredRows}

import org.apache.pekko.actor.{ActorIdentity, ActorRef, ActorSystem, Identify}
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.testkit.TestProbe

import org.scalatest.time.{Minutes, Span}

/** The parts of the reconciliation that change whole tables. Partitions and pages are small, so that there are many. */
class ReconciliationOfTablesSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb {
        journal {
          target-partition-size = 5
          # Tombstones must not be collected during a test.
          tombstone-gc-mode = timeout
        }
        # The journal writes tag_scanning some time after the events. That must not happen after a delete here.
        events-by-tag.scanning-flush-interval = 1h
      }
      datastax-java-driver.profiles.pekko-persistence-scylladb-profile.basic.request.page-size = 4
    """)
    with StoredRows {

  private lazy val reconciliation = new Reconciliation(system)

  private def persistenceIds: Seq[String] = queries.currentPersistenceIds().runWith(Sink.seq).futureValue

  private def allTags: Seq[String] = reconciliation.allTags().runWith(Sink.seq).futureValue

  private def newEntity(tags: String*): String = {
    val pid = newPid()
    withEntity(pid)(persist(_, tagged(1, 12, tags: _*): _*))
    tags.foreach(awaitTagProgress(pid, _, 12))
    pid
  }

  /** Deletes rows that don't exist, one by one. Every delete leaves a tombstone, and they come before the events. */
  private def writeTombstones(pid: String, partition: Long): Unit = {
    val delete = ScyllaDb.session.prepare(
      s"DELETE FROM $keyspace.messages WHERE persistence_id = ? AND partition_nr = ? AND sequence_nr = ? AND timestamp = ?"
    )
    (-25000 to -1)
      .map(nr => delete.bind(pid, Long.box(partition), Long.box(nr), Uuids.timeBased()))
      .grouped(500)
      .foreach(group => ScyllaDb.session.execute(BatchStatement.newInstance(BatchType.UNLOGGED).addAll(group.asJava)))
  }

  /** The number of rows in each page, when the persistence ids of all events are read. */
  private def pageSizes: List[Int] = {
    def sizes(page: AsyncResultSet): List[Int] =
      page.remaining() :: (if (page.hasMorePages) sizes(page.fetchNextPage().toCompletableFuture.join()) else Nil)
    val query = SimpleStatement.newInstance(s"SELECT DISTINCT persistence_id, partition_nr FROM $keyspace.messages")
    sizes(ScyllaDb.session.executeAsync(query.setPageSize(4)).toCompletableFuture.join())
  }

  /**
   * The driver may wait only one millisecond for the statements of this tool. TRUNCATE takes seconds, or even minutes on a
   * busy server. So the tool must wait longer than the driver does by default.
   */
  private def truncateTagView(): Unit = {
    val impatient = newSystem("""
      datastax-java-driver.profiles.impatient.basic.request.timeout = 1ms
      pekko.persistence.scylladb.reconciler.write-profile = impatient
    """)
    try new Reconciliation(impatient).truncateTagView().futureValue(timeout(Span(5, Minutes)))
    finally shutdown(impatient)
  }

  "truncateTagView" must {

    "remove the events of all tags, which can then be written again" in {
      val (tag1, tag2) = (newTag(), newTag())
      val pid1         = newEntity(tag1)
      val pid2         = newEntity(tag1, tag2)

      truncateTagView()
      List(pid1, pid2).foreach { pid =>
        stored(pid).keySet shouldBe Set("messages", "all_persistence_ids")
        reconciliation.tagsForPersistenceId(pid).futureValue shouldBe empty
      }
      allTags shouldBe empty
      currentEventsOfTag(tag1) shouldBe empty

      reconciliation.rebuildTagViewForPersistenceIds(pid1).futureValue
      currentEventsOfTag(tag1) should have size 12
      reconciliation.rebuildTagViewForPersistenceIds(pid2).futureValue
      currentEventsOfTag(tag1) should have size 24
      currentEventsOfTag(tag2) should have size 12
      eventually(allTags should contain theSameElementsAs List(tag1, tag2))
    }
  }

  "rebuildAllPersistenceIds" must {

    "add those that were written while the feature was off" in {
      val known = newEntity()

      val withoutPersistenceIds = newSystem("pekko.persistence.scylladb.journal.support-all-persistence-ids = off")
      val unknown               =
        try
          List.fill(9) {
            val pid    = newPid()
            val entity = start(pid, in = withoutPersistenceIds)
            persist(entity, tagged(1, 12): _*)
            stop(entity)
            pid
          }
        finally shutdown(withoutPersistenceIds)
      persistenceIds should contain noElementsOf unknown

      reconciliation.rebuildAllPersistenceIds().futureValue
      val all = persistenceIds
      all should contain allElementsOf (known :: unknown)
      all.distinct shouldBe all
    }

    "find those that come after many deleted events" in {
      val pids = List.fill(20)(newEntity())
      // Into the partition that comes first when the whole table is read.
      val first = cql(s"SELECT DISTINCT persistence_id, partition_nr FROM $keyspace.messages").head
      writeTombstones(first.getString("persistence_id"), first.getLong("partition_nr"))
      // ScyllaDB returns an empty page, although all rows come after it. Or else this tests nothing.
      pageSizes.head shouldBe 0

      deleteAllPersistenceIds()
      reconciliation.rebuildAllPersistenceIds().futureValue
      persistenceIds should contain allElementsOf pids
    }
  }

  "The actor that writes the tags" must {

    def writersIn(system: ActorSystem): Seq[ActorRef] = {
      val probe = TestProbe()(system)
      system.actorSelection("/system/pekko-scylladb-reconciliation-*").tell(Identify("writers"), probe.ref)
      // An answer without a reference means that there is none.
      probe.receiveWhile(300.millis) { case ActorIdentity(_, writer) => writer }.flatten
    }

    "stop when everything has been written" in {
      val pid = newEntity(newTag())
      (1 to 3).foreach(_ => reconciliation.rebuildTagViewForPersistenceIds(pid).futureValue)
      eventually(writersIn(system) shouldBe empty)
    }

    "stop when writing fails" in {
      val withoutTables = newSystem("""
        pekko.persistence.scylladb.journal {
          keyspace = does_not_exist
          keyspace-autocreate = off
          tables-autocreate = off
        }
      """)
      try {
        new Reconciliation(withoutTables).rebuildTagViewForPersistenceIds("a").failed.futureValue
        eventually(writersIn(withoutTables) shouldBe empty)
      } finally shutdown(withoutTables)
    }
  }
}
