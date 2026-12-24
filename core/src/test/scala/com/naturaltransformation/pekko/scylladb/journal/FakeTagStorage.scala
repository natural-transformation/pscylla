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
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue

import scala.concurrent.{Future, Promise}

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb._
import com.naturaltransformation.pekko.scylladb.serialization.SerializedPayload

import org.apache.pekko.Done
import org.apache.pekko.actor.ActorRef

/**
 * The tables of events by tag, without a database.
 *
 * It tells a probe about every write when the write starts. The test decides when and how the write ends.
 */
final class FakeTagStorage(probe: ActorRef) extends TagStorage {
  import FakeTagStorage._

  val eventWrites    = new Results
  val progressWrites = new Results
  val scanningWrites = new Results

  override def writeEvents(tag: Tag, events: Seq[NumberedEvent]): Future[Done] = {
    tell(EventsWrite.of(tag, events))
    eventWrites.next()
  }

  override def writeProgress(tag: Tag, progress: TagProgress, offset: UUID): Future[Done] = {
    tell(ProgressWrite(tag, progress.copy(written = 0), offset))
    progressWrites.next()
  }

  override def writeScanning(persistenceId: PersistenceId, sequenceNr: SequenceNr): Future[Done] = {
    tell(ScanningWrite(persistenceId, sequenceNr))
    scanningWrites.next()
  }

  private def tell(write: Any): Unit = probe.tell(write, ActorRef.noSender)
}

object FakeTagStorage {

  /** A batch of events, each with its number within the tag. */
  final case class EventsWrite(tag: Tag, events: Seq[(PersistenceId, SequenceNr, TagPidSequenceNr)])

  /** Without its timestamp. [[TagNumbersSpec]] and [[TagProgressSpec]] check that. */
  final case class ProgressWrite(tag: Tag, progress: TagProgress, offset: UUID)

  final case class ScanningWrite(persistenceId: PersistenceId, sequenceNr: SequenceNr)

  object EventsWrite {
    def of(tag: Tag, events: Seq[NumberedEvent]): EventsWrite =
      EventsWrite(tag, events.map(e => (e.event.persistenceId, e.event.sequenceNr, e.number)))
  }

  /** How the next writes to a table end. Those for which the test has not decided anything succeed right away. */
  final class Results {
    private val results = new ConcurrentLinkedQueue[Future[Done]]

    /** The write is in progress until the test completes the promise. */
    def hold(): Promise[Done] = {
      val result = Promise[Done]()
      results.add(result.future)
      result
    }

    def fail(reason: Throwable): Unit = results.add(Future.failed(reason))

    private[FakeTagStorage] def next(): Future[Done] = Option(results.poll()).getOrElse(FutureDone)
  }

  /** The time bucket of all events, unless a test wants another one. */
  val Today: TimeBucket = TimeBucket(Uuids.timeBased(), Day)

  /** @param offset also decides about the order in which the events of different persistence ids are written */
  def event(
    persistenceId: PersistenceId,
    sequenceNr: SequenceNr,
    bucket: TimeBucket = Today,
    tags: Set[Tag] = Set.empty,
    offset: UUID = Uuids.timeBased()
  ): Serialized = {
    val payload = SerializedPayload(ByteBuffer.wrap(Array.emptyByteArray), serManifest = "", serId = 1)
    Serialized(persistenceId, sequenceNr, payload, tags, "", "", meta = None, offset, bucket)
  }

  /** @param time the clock of the node that has written the event, as unix timestamp in milliseconds */
  def eventAt(
    time: Long,
    persistenceId: PersistenceId,
    sequenceNr: SequenceNr,
    bucketSize: BucketSize = Day
  ): Serialized =
    event(persistenceId, sequenceNr, TimeBucket(time, bucketSize), offset = Uuids.startOf(time))
}
