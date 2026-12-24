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

import java.nio.ByteBuffer

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.Hour
import com.naturaltransformation.pekko.scylladb.serialization.SerializedPayload

/** Events that are ready to be written to the messages table. */
object TestWrites {

  def payload(text: String): SerializedPayload =
    SerializedPayload(ByteBuffer.wrap(text.getBytes("UTF-8")), "manifest", 17)

  def event(sequenceNr: Long): Serialized = {
    val uuid = Uuids.timeBased()
    Serialized(
      persistenceId = "p",
      sequenceNr,
      payload(s"event $sequenceNr"),
      tags = Set.empty,
      eventAdapterManifest = "adapter",
      writerUuid = "writer",
      meta = None,
      uuid,
      TimeBucket(uuid, Hour)
    )
  }

  /** Writes of the given sizes. The sequence numbers continue from one write to the next. */
  def ofSizes(sizes: Seq[Int], firstSequenceNr: Long = 1): List[SerializedAtomicWrite] = {
    val starts = sizes.scanLeft(firstSequenceNr)(_ + _)
    starts.zip(sizes).map { case (first, size) => SerializedAtomicWrite((first until first + size).map(event)) }.toList
  }
}
