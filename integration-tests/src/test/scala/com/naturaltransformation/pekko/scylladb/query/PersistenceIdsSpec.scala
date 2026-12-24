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

package com.naturaltransformation.pekko.scylladb.query

import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, StoredRows}

import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.stream.testkit.TestSubscriber
import org.apache.pekko.stream.testkit.scaladsl.TestSink

/** Queries of all persistence ids. The pages are small, so that there are always several. */
class PersistenceIdsSpec
    extends ScyllaSpec("""
      pekko.persistence.scylladb.query.refresh-interval = 300ms
      datastax-java-driver.profiles.pekko-persistence-scylladb-profile.basic.request.page-size = 5
    """)
    with StoredRows {

  /** The queries return what the other tests have written too. So the tests look only at those with their own prefix. */
  private def newPrefix(): String = s"${newPid()}-"

  private def write(pids: String*): Unit = pids.foreach { pid =>
    val entity = start(pid)
    persist(entity, "a", "b")
    stop(entity)
  }

  private def current(prefix: String): Seq[String] =
    queries.currentPersistenceIds().filter(_.startsWith(prefix)).runWith(Sink.seq).futureValue

  private def live(prefix: String): TestSubscriber.Probe[String] =
    queries.persistenceIds().filter(_.startsWith(prefix)).runWith(TestSink[String]())

  "currentPersistenceIds" must {

    "return the persistence ids of all pages once, and complete" in {
      val prefix = newPrefix()
      val pids   = (1 to 23).map(n => s"$prefix$n")
      write(pids: _*)
      current(prefix) should contain theSameElementsAs pids
    }

    "accept all characters in a persistence id" in {
      val prefix = newPrefix()
      val pids   = List("a|b", "'; DROP TABLE x", "ünï¢ødé-漢字-😀", "with space", "x" * 1000).map(prefix + _)
      write(pids: _*)
      current(prefix) should contain theSameElementsAs pids
    }

    "not contain a persistence id without events" in {
      val pid = newPrefix()
      recover(pid)
      current(pid) shouldBe Nil
    }
  }

  "persistenceIds" must {

    "first return the existing ones, and then the new ones" in {
      val prefix   = newPrefix()
      val existing = (1 to 12).map(n => s"${prefix}existing-$n")
      val added    = (1 to 12).map(n => s"${prefix}new-$n")
      write(existing: _*)

      val probe = live(prefix)
      probe.request(100)
      probe.expectNextN(existing.size.toLong) should contain theSameElementsAs existing
      write(added: _*)
      probe.expectNextN(added.size.toLong) should contain theSameElementsAs added

      // New events of a known persistence id are not interesting. Wait for more than one poll.
      write(existing.head)
      probe.expectNoMessage(700.millis)
      probe.cancel()
    }

    "wait for the first one when there are none" in {
      deleteAllPersistenceIds()
      val probe = queries.persistenceIds().runWith(TestSink[String]())
      probe.request(10)
      probe.expectNoMessage(300.millis)
      val pid = newPid()
      write(pid)
      probe.expectNext(pid)
      probe.cancel()
    }

    "not return more than what has been requested" in {
      val prefix = newPrefix()
      val pids   = (1 to 7).map(n => s"$prefix$n")
      write(pids: _*)

      val probe = live(prefix)
      probe.request(2)
      val first = probe.expectNextN(2)
      probe.expectNoMessage(300.millis)
      probe.request(100)
      (first ++ probe.expectNextN(5)) should contain theSameElementsAs pids
      probe.cancel()
    }
  }
}

class PersistenceIdsDisabledSpec extends ScyllaSpec("""
      pekko.persistence.scylladb.journal.support-all-persistence-ids = off
    """) {

  private def expectDisabled(query: Source[String, ?]): Unit = {
    val failure = query.runWith(Sink.seq).failed.futureValue
    failure shouldBe an[IllegalStateException]
    failure.getMessage should include("support-all-persistence-ids=off")
  }

  "Queries of all persistence ids" must {

    "fail when the journal doesn't keep them" in {
      val pid = newPid()
      persist(start(pid), "a")
      expectDisabled(queries.currentPersistenceIds())
      expectDisabled(queries.persistenceIds())
      // Everything else works without the table.
      recover(newPid()).events shouldBe Nil
      cql("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?", keyspace)
        .map(_.getString("table_name")) should not contain "all_persistence_ids"
    }
  }
}
