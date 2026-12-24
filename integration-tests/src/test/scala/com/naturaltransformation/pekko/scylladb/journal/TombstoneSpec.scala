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

import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.cql.{BatchStatement, BatchType}
import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.{ScyllaDb, ScyllaSpec}

/**
 * ScyllaDB returns empty pages when it reads many tombstones, although there are more rows after them. The limit is 10000
 * tombstones (`query_tombstone_page_limit`).
 *
 * The tombstones must not be collected by the server during the test. That is why the garbage collection mode is timeout.
 * On a cluster with several replicas they are kept anyway, at least until the table is repaired.
 */
class TombstoneSpec extends ScyllaSpec("""
      pekko.persistence.scylladb.journal {
        tombstone-gc-mode = timeout
        target-partition-size = 100
      }
    """) {

  private val tombstones = 12000

  /** Deletes rows that don't exist, one by one. Every delete leaves a tombstone. */
  private def writeTombstones(pid: String, partition: Long, from: Long): Unit = {
    val delete = ScyllaDb.session.prepare(
      s"DELETE FROM $keyspace.messages WHERE persistence_id = ? AND partition_nr = ? AND sequence_nr = ? AND timestamp = ?"
    )
    (from until from + tombstones)
      .map(nr => delete.bind(pid, Long.box(partition), Long.box(nr), Uuids.timeBased()))
      .grouped(500)
      .foreach(group => ScyllaDb.session.execute(BatchStatement.newInstance(BatchType.UNLOGGED).addAll(group.asJava)))
  }

  private def firstPageIsEmpty(pid: String, partition: Long): Boolean = {
    val statement = s"SELECT * FROM $keyspace.messages WHERE persistence_id = '$pid' AND partition_nr = $partition"
    val firstPage = ScyllaDb.session.executeAsync(statement).toCompletableFuture.join()
    firstPage.remaining() == 0 && firstPage.hasMorePages
  }

  "A partition with many tombstones" must {

    "not hide the events after them from a recovery" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, "a", "b", "c")
      stop(entity)
      // The first row of a partition comes after the rows with lower sequence numbers.
      writeTombstones(pid, partition = 0, from = -tombstones.toLong)
      firstPageIsEmpty(pid, partition = 0) shouldBe true // or else this tests nothing

      recover(pid).events shouldBe List("a", "b", "c")
      currentEvents(pid) shouldBe List("a", "b", "c")
    }

    "not keep a query or a recovery busy forever when the next partition has nothing else" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, (1 to 100).map(n => s"e-$n"): _*)
      stop(entity)
      writeTombstones(pid, partition = 1, from = 101)
      firstPageIsEmpty(pid, partition = 1) shouldBe true

      val state = recover(pid)
      state.events should have size 100
      state.lastSequenceNr shouldBe 100
      currentEvents(pid) should have size 100
    }

    "not hide the highest sequence number" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, (1 to 5).map(n => s"e-$n"): _*)
      stop(entity)
      writeTombstones(pid, partition = 0, from = 6)

      recover(pid).lastSequenceNr shouldBe 5
    }
  }
}
