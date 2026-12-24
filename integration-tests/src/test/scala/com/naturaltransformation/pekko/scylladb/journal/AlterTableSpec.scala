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

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TestEntity}

import org.apache.pekko.persistence.SaveSnapshotSuccess
import org.apache.pekko.persistence.journal.Tagged

/** Tables can get new columns while the application is running, for example during an upgrade. */
class AlterTableSpec extends ScyllaSpec {

  "A running plugin" must {

    "not be disturbed by columns that are added to its tables" in {
      val (pid, tag) = (newPid(), newTag())
      val entity     = start(pid)
      persist(entity, Tagged("a", Set(tag)), Tagged("b", Set(tag)))
      entity ! TestEntity.TakeSnapshot
      expectMsgType[SaveSnapshotSuccess]
      persist(entity, Tagged("c", Set(tag)))
      // Use every statement once, so that all of them have been prepared.
      recover(pid).events shouldBe List("a", "b", "c")
      currentEvents(pid) shouldBe List("a", "b", "c")
      currentEventsOfTag(tag) shouldBe List("a", "b", "c")

      // Columns are returned in the order of their names. These come before the ones that are read.
      cql(s"ALTER TABLE $keyspace.messages ADD aaa text")
      cql(s"ALTER TABLE $keyspace.tag_views ADD aaa text")
      cql(s"ALTER TABLE $keyspace.tag_write_progress ADD aaa text")
      cql(s"ALTER TABLE ${keyspace}_s.snapshots ADD aaa text")

      persist(entity, Tagged("d", Set(tag)))
      stop(entity)
      recover(pid) shouldBe TestEntity.State(List("a", "b", "c", "d"), replayed = 2, lastSequenceNr = 4)
      currentEvents(pid) shouldBe List("a", "b", "c", "d")
      currentEventsOfTag(tag) shouldBe List("a", "b", "c", "d")
    }
  }
}
