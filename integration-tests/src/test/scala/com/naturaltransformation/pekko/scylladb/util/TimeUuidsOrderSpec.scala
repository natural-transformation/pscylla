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

package com.naturaltransformation.pekko.scylladb.util

import java.util.UUID

import scala.jdk.CollectionConverters._
import scala.util.Random

import com.datastax.oss.driver.api.core.cql.{BatchStatement, BatchType}

import com.naturaltransformation.pekko.scylladb.{ScyllaDb, TestConfig}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

/**
 * Compares TimeUuids.ordering with the order of a timeuuid column.
 *
 * Offsets of tags are such uuids. A query would skip events, or return them twice, if the plugin had another idea of
 * which one comes first.
 */
class TimeUuidsOrderSpec extends AnyWordSpec with Matchers with BeforeAndAfterAll {

  private val keyspace = TestConfig.uniqueKeyspace(getClass)
  private val session  = ScyllaDb.session

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    session.execute(
      s"CREATE KEYSPACE $keyspace WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
    )
    session.execute(s"CREATE TABLE $keyspace.uuids (test text, id timeuuid, PRIMARY KEY (test, id))")
  }

  override protected def afterAll(): Unit = {
    session.execute(s"DROP KEYSPACE $keyspace")
    super.afterAll()
  }

  /** The uuids as the server sorts them. */
  private def sortedByServer(test: String, uuids: Seq[UUID]): List[UUID] = {
    val insert = session.prepare(s"INSERT INTO $keyspace.uuids (test, id) VALUES (?, ?)")
    uuids.map(insert.bind(test, _)).grouped(100).foreach { group =>
      session.execute(BatchStatement.newInstance(BatchType.UNLOGGED).addAll(group.asJava))
    }
    session.execute(s"SELECT id FROM $keyspace.uuids WHERE test = '$test'").all().asScala.map(_.getUuid("id")).toList
  }

  /** A uuid of version 1. The time consists of three parts, and the lowest one comes first. */
  private def uuid(time: Long, otherBytes: Long): UUID = {
    val timeLow  = time & 0xffffffffL
    val timeMid  = (time >>> 32) & 0xffffL
    val timeHigh = (time >>> 48) & 0x0fffL
    new UUID((timeLow << 32) | (timeMid << 16) | 0x1000L | timeHigh, otherBytes)
  }

  private val now = 139000000000000000L

  /** Most bytes are close to where the sign of a byte changes, because that is where mistakes show. */
  private def otherBytes(random: Random): Long =
    if (random.nextInt(4) == 0) random.nextLong()
    else
      List
        .fill(8)(List(0x00, 0x01, 0x7f, 0x80, 0xff)(random.nextInt(5)))
        .foldLeft(0L)((bytes, byte) => (bytes << 8) | byte)

  "TimeUuids.ordering" must {

    "be the order of the server for uuids with the same time" in {
      val random = new Random(1)
      val uuids  = List.fill(2000)(uuid(now, otherBytes(random))).distinct
      sortedByServer("same time", uuids) shouldBe uuids.sorted(TimeUuids.ordering)
    }

    "be the order of the server for uuids with different times" in {
      val random = new Random(2)
      // A difference in each of the three parts of the time, and small differences.
      val times =
        List(now, now + 1, now - 1, now + (1L << 31), now + (1L << 32), now + (1L << 47), now + (1L << 48), 0L)
      val uuids = List.fill(2000)(uuid(times(random.nextInt(times.size)), otherBytes(random))).distinct
      sortedByServer("different times", uuids) shouldBe uuids.sorted(TimeUuids.ordering)
    }

    "not be the order of UUID.compareTo, or else this tests nothing" in {
      val random = new Random(1)
      val uuids  = List.fill(100)(uuid(now, otherBytes(random)))
      uuids.sorted(TimeUuids.ordering) should not be uuids.sorted
    }
  }
}
