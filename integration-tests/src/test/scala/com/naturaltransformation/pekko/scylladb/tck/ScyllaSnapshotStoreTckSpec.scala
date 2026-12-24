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

import com.naturaltransformation.pekko.scylladb.TestConfig

import org.apache.pekko.persistence.CapabilityFlag
import org.apache.pekko.persistence.snapshot.SnapshotStoreSpec

/** Runs the compatibility tests of Pekko Persistence. */
class ScyllaSnapshotStoreTckSpec private (keyspace: String) extends SnapshotStoreSpec(JournalTck.config(keyspace, "")) {

  def this() = this(TestConfig.uniqueKeyspace(classOf[ScyllaSnapshotStoreTckSpec]))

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
