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

package com.naturaltransformation.pekko.scylladb.snapshot

import scala.concurrent.ExecutionContext

import com.naturaltransformation.pekko.scylladb.PluginContext
import com.naturaltransformation.pekko.scylladb.journal.JournalSuite

import org.apache.pekko.persistence.{SnapshotMetadata, SnapshotSelectionCriteria}

class SnapshotMetadataSpec extends JournalSuite(JournalSuite.withoutTags) {
  private implicit def ec: ExecutionContext = system.dispatcher

  "A snapshot without metadata" must {
    "not get the metadata of the one that it replaces" in {
      val plugin    = new PluginContext(system, "pekko.persistence.scylladb")
      val snapshots = new SnapshotTable(system, plugin.session, plugin.settings.snapshotSettings)
      val pid       = newPid()
      snapshots.save(SnapshotMetadata(pid, 1, 1000).withMetadata("of the first one"), "first").futureValue
      snapshots.save(SnapshotMetadata(pid, 1, 2000), "second").futureValue

      val found  = snapshots.select(pid, SnapshotSelectionCriteria.Latest, 3).futureValue
      val loaded = snapshots.load(found.head).futureValue.get
      loaded.snapshot shouldBe "second"
      loaded.metadata.metadata shouldBe None
    }
  }
}

class OptionalSnapshotSpec
    extends JournalSuite(
      JournalSuite.withoutTags + "pekko.persistence.scylladb.snapshot.snapshot-is-optional = true"
    )
    with SnapshotRows {

  "A recovery with snapshot-is-optional" must {
    "replay all events when no snapshot can be loaded" in {
      val pid    = newPid()
      val entity = start(pid)
      persist(entity, events(1 to 2): _*)
      takeSnapshot(entity)
      persist(entity, events(3 to 4): _*)
      takeSnapshot(entity)
      stop(entity)
      // There is no serializer with this id.
      List(2L, 4L).foreach { nr =>
        cql(s"UPDATE $snapshotTable SET ser_id = 9999 WHERE persistence_id = ? AND sequence_nr = ?", pid, nr)
      }
      recover(pid) shouldBe allReplayed(4)
    }
  }
}
