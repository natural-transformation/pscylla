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

package com.naturaltransformation.pekko.scylladb

import java.time.format.DateTimeFormatter
import java.time.{LocalDateTime, ZoneOffset}
import java.util.UUID

import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.journal._
import com.naturaltransformation.pekko.scylladb.query.TagViewRow

import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.persistence.PersistentRepr
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.{EventEnvelope, NoOffset, Offset}
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.stream.testkit.TestSubscriber
import org.apache.pekko.stream.testkit.scaladsl.TestSink

object TagFixtures {

  /** Timeouts for a busy machine. A tag write that takes too long would stop the persistent actor. */
  val Patient: String = """
    pekko.persistence.scylladb.events-by-tag {
      tag-write-timeout = 25s
      gap-timeout = 60s
      # Find delayed events, however late they are.
      back-track.period = max
    }
  """

  private val WithoutAutocreate: String = """
    pekko.persistence.scylladb {
      journal { keyspace-autocreate = off, tables-autocreate = off }
      snapshot { keyspace-autocreate = off, tables-autocreate = off }
    }
  """

  /** Queries without offset start this long ago. */
  def startingFrom(hoursAgo: Int): String = {
    val start = LocalDateTime.now(ZoneOffset.UTC).minusHours(hoursAgo.toLong)
    val time  = DateTimeFormatter.ofPattern("yyyyMMdd'T'HH:mm").format(start)
    s"""
    pekko.persistence.scylladb.events-by-tag.first-time-bucket = "$time"
    """
  }
}

/**
 * For tests of events by tag.
 *
 * It reads and writes the tables without a persistent actor. That is how tests get events that are delayed or missing,
 * and how they check what is really stored.
 */
trait TagFixtures { this: ScyllaSpec =>

  private implicit def ec: ExecutionContext = system.dispatcher

  private lazy val plugin        = new PluginContext(system, PluginSettings.DefaultConfigPath)
  private lazy val bucketSize    = plugin.settings.eventsByTagSettings.bucketSize
  private lazy val serialization = new EventSerialization(system, bucketSize, async = false)
  private lazy val messages      = new EventWriter(plugin.session, plugin.statements, plugin.settings.journalSettings)
  private lazy val tagTables     = {
    import plugin.settings.{eventsByTagSettings, journalSettings}
    new TagTables(
      system,
      plugin.session,
      plugin.statements,
      eventsByTagSettings,
      journalSettings.writeProfile,
      journalSettings.readProfile
    )
  }

  /** The same as `newSystem`, but it doesn't try to create the tables again. That is slow when the server is busy. */
  def anotherNode(overrides: String = ""): ActorSystem = newSystem(TagFixtures.WithoutAutocreate + overrides)

  // ---- with persistent actors ----

  /** Persists the events one by one. All of them get the same tags. */
  def persistTagged(entity: ActorRef, tags: Set[String], events: Any*): Unit =
    persist(entity, events.map(Tagged(_, tags)): _*)

  // ---- without persistent actors ----

  /** An offset with the given time, as a node would create it. Use every millisecond only once. */
  def offsetAt(unixTime: Long): UUID =
    new UUID(Uuids.startOf(unixTime).getMostSignificantBits, Uuids.timeBased().getLeastSignificantBits)

  /** A time about ten seconds ago. The ten seconds after it are in one time bucket. */
  def recently: Long = {
    val start = System.currentTimeMillis() - 10000
    math.min(start, TimeBucket(start, bucketSize).next().key - 10000)
  }

  /** The text that [[newEvent]] uses as event. */
  def textOf(pid: String, sequenceNr: Long): String = s"$pid/$sequenceNr"

  /** An event that is not stored yet. */
  def newEvent(
    pid: String,
    sequenceNr: Long,
    tags: Set[String],
    offset: UUID = Uuids.timeBased(),
    metadata: Option[Any] = None
  ): Serialized =
    serialize(pid, sequenceNr, tags, offset, metadata).futureValue

  /** Many events with offsets in the same order. Use this for more than a few, because it is faster. */
  def newEvents(pid: String, sequenceNrs: Seq[Long])(tagsOf: Long => Set[String]): Seq[Serialized] =
    Future.traverse(sequenceNrs)(nr => serialize(pid, nr, tagsOf(nr), Uuids.timeBased(), metadata = None)).futureValue

  private def serialize(
    pid: String,
    sequenceNr: Long,
    tags: Set[String],
    offset: UUID,
    metadata: Option[Any]
  ): Future[Serialized] = {
    val event = PersistentRepr(textOf(pid, sequenceNr), sequenceNr, pid, writerUuid = "test")
    serialization.serialize(metadata.fold(event)(event.withMetadata), tags, offset)
  }

  /** Stores events of one persistence id in the messages table only, as if the node stopped before the tag write. */
  def writeMessages(events: Seq[Serialized]): Unit =
    messages.write(events.map(event => SerializedAtomicWrite(List(event)))).futureValue

  /** Stores an event in the tag_views table only. The number is its position within the tag and the persistence id. */
  def writeTagView(tag: String, number: Long, event: Serialized): Unit =
    writeTagViews(tag, event -> number)

  /** Stores several events of the same time bucket at once. A query sees all of them or none. */
  def writeTagViews(tag: String, numbered: (Serialized, Long)*): Unit =
    tagTables.writeEvents(tag, numbered.map { case (event, number) => NumberedEvent(event, number) }).futureValue

  // ---- what is stored ----

  /** How many events of the persistence id are in the messages table. */
  def storedMessages(pid: String): Int =
    cql(s"SELECT sequence_nr FROM $keyspace.messages WHERE persistence_id = ? ALLOW FILTERING", pid).size

  /** The rows of the tag_views table, in the order of their numbers. */
  def tagViewRows(tag: String, pid: String): List[TagViewRow] =
    cql(s"SELECT * FROM $keyspace.tag_views WHERE tag_name = ? AND persistence_id = ? ALLOW FILTERING", tag, pid)
      .map(TagViewRow(_))
      .sortBy(row => (row.tagPidSequenceNr, row.sequenceNr))

  /** Number within the tag, and sequence number, of the events in the tag_views table. Compare it with [[numbered]]. */
  def tagNumbers(tag: String, pid: String): List[(Long, Long)] =
    tagViewRows(tag, pid).map(row => row.tagPidSequenceNr -> row.sequenceNr)

  /** What [[tagNumbers]] must be for events with these sequence numbers: 1, 2, 3 and so on, without gaps. */
  def numbered(sequenceNrs: Seq[Long]): List[(Long, Long)] =
    sequenceNrs.toList.zipWithIndex.map { case (sequenceNr, index) => (index + 1L) -> sequenceNr }

  /** Where the next recovery starts to look for missing tag writes. */
  def scannedTo(pid: String): Option[Long] =
    cql(s"SELECT sequence_nr FROM $keyspace.tag_scanning WHERE persistence_id = ?", pid)
      .map(_.getLong("sequence_nr"))
      .headOption

  // ---- loss of data ----

  /** Removes the tag writes after the given number, as if they never happened. Nothing is left of them with 0. */
  def loseTagWrites(tag: String, pid: String, after: Long = 0): Unit = {
    val (kept, lost) = tagViewRows(tag, pid).partition(_.tagPidSequenceNr <= after)
    lost.foreach { row =>
      tagTables
        .deleteEvent(tag, row.offset, pid)
        .futureValue
    }
    kept.lastOption match {
      case Some(last) =>
        // The highest timestamp wins, and this is not the last progress.
        val now      = (System.currentTimeMillis() + 1) * 1000
        val progress = TagProgress(pid, last.sequenceNr, last.tagPidSequenceNr, written = now)
        tagTables.writeProgress(tag, progress, last.offset).futureValue
      case None => loseTagProgress(tag, pid)
    }
  }

  /** The events are still in the tag_views table, but it is not known any more that they have been written. */
  def loseTagProgress(tag: String, pid: String): Unit =
    tagTables.deleteProgress(tag, pid).futureValue

  // ---- queries ----

  def currentEnvelopes(tag: String, offset: Offset = NoOffset): Seq[EventEnvelope] =
    queries.currentEventsByTag(tag, offset).runWith(Sink.seq).futureValue

  /** Runs a query during the test, and stops it afterwards. */
  def withProbe[E, T](source: Source[E, Any], in: ActorSystem = system)(test: TestSubscriber.Probe[E] => T): T = {
    val probe = source.runWith(TestSink[E]()(in))(Materializer.matFromSystem(in))
    try test(probe)
    finally probe.cancel()
  }
}
