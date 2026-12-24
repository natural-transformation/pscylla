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

package com.naturaltransformation.pekko.scylladb.schema

import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.{ScyllaSchema, ScyllaSpec, StoredRows, TestEntity}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.persistence.DeleteMessagesSuccess
import org.apache.pekko.persistence.query.PersistenceQuery

object ScyllaSchemaSpec {
  val config: String = """
    pekko.persistence.scylladb {
      journal {
        keyspace-autocreate = off
        tables-autocreate = off
      }
      snapshot {
        keyspace-autocreate = off
        tables-autocreate = off
      }
    }
    # Otherwise the driver waits for a second after every statement that changes the schema.
    datastax-java-driver.advanced.metadata.schema.enabled = off
  """
}

/** The plugin with tables that it has not created itself. That is how it should be used in production. */
class ScyllaSchemaSpec extends ScyllaSpec(ScyllaSchemaSpec.config) with StoredRows {

  /** Runs the statements one by one, as a script would do it. */
  private def createSchema(system: ActorSystem): Unit = {
    val schema     = new ScyllaSchema(system)
    val session    = PersistenceQuery(system).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier).session
    val statements = (schema.createJournalKeyspaceStatement +: schema.createJournalTablesStatements) ++
      (schema.createSnapshotKeyspaceStatement +: schema.createSnapshotTablesStatements)
    statements.foreach(session.executeDDL(_).futureValue)
  }

  override protected def beforeAll(): Unit = {
    createSchema(system)
    super.beforeAll()
  }

  /** Uses all tables. */
  private def useEverything(in: ActorSystem): Unit = {
    val (pid, tag) = (newPid(), newTag())
    val entity     = start(pid, in = in)
    persist(entity, tagged(1, 3, tag): _*)
    takeSnapshot(entity)
    entity ! TestEntity.DeleteTo(2)
    expectMsgType[DeleteMessagesSuccess]
    persist(entity, tagged(4, 4, tag): _*)
    stop(entity)

    val recovered = start(pid, in = in)
    stateOf(recovered) shouldBe TestEntity.State(List("e-1", "e-2", "e-3", "e-4"), replayed = 1, lastSequenceNr = 4)
    stop(recovered)
  }

  private def keyspaceExists(name: String): Boolean =
    cql("SELECT * FROM system_schema.keyspaces WHERE keyspace_name = ?", name).nonEmpty

  "The statements of ScyllaSchema" must {

    "create everything that the plugin needs" in {
      useEverything(in = system)
      val pid = newPid()
      withEntity(pid)(persist(_, tagged(1, 2, "tag"): _*))
      currentEvents(pid) shouldBe List("e-1", "e-2")
      currentEventsOfTag("tag") shouldBe List("e-1", "e-2")
    }

    "do nothing when everything exists" in {
      val pid = newPid()
      withEntity(pid)(persist(_, "a"))
      createSchema(system)
      recover(pid).events shouldBe List("a")
    }

    "work with names of your own, also in quotes" in {
      val quoted = s"${keyspace}_Quoted"
      val other  = newSystem(s"""
        pekko.persistence.scylladb {
          journal {
            keyspace = "\\"$quoted\\""
            table = "\\"Events\\""
            metadata-table = my_metadata
            all-persistence-ids-table = my_ids
          }
          events-by-tag.table = "\\"byTag\\""
          snapshot {
            keyspace = "\\"$quoted\\""
            table = my_snapshots
          }
        }
      """)
      try {
        createSchema(other)
        keyspaceExists(quoted) shouldBe true
        useEverything(in = other)
      } finally {
        shutdown(other)
        cql(s"""DROP KEYSPACE IF EXISTS "$quoted"""")
      }
    }
  }

  "The plugin" must {

    "not create anything when that is switched off" in {
      val missing = s"${keyspace}_missing"
      val other   = newSystem(s"""
        pekko.persistence.scylladb.journal.keyspace = $missing
        pekko.persistence.scylladb.snapshot.keyspace = $missing
      """)
      try {
        expectTerminated(watch(other.actorOf(TestEntity.props(newPid()))), 30.seconds)
        keyspaceExists(missing) shouldBe false
      } finally shutdown(other)
    }
  }
}
