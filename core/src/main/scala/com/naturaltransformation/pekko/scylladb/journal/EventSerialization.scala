/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file was part of the Apache Pekko project, which was derived from Akka.
 * It has been changed for ScyllaDB by the pekko-scylladb project, which is
 * not affiliated with the Apache Software Foundation.
 */

/*
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pekko.scylladb.journal

import java.util.UUID

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.cql.Row

import com.naturaltransformation.pekko.scylladb.serialization.{PayloadSerialization, SerializedPayload}
import com.naturaltransformation.pekko.scylladb.{BucketSize, SequenceNr, Tag}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.persistence.PersistentRepr
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.TimeBasedUUID

/** INTERNAL API: an event along with its tags and offset. */
private[scylladb] final case class TaggedPersistentRepr(pr: PersistentRepr, tags: Set[Tag], offset: UUID) {
  def sequenceNr: SequenceNr = pr.sequenceNr
}

/**
 * INTERNAL API: converts events to and from the rows of the messages and tag_views tables.
 *
 * @param async whether to deserialize events on another thread, see `deserialization-parallelism`
 */
private[scylladb] final class EventSerialization(system: ActorSystem, bucketSize: BucketSize, async: Boolean)(implicit
  ec: ExecutionContext
) {

  private val payloads = new PayloadSerialization(system)

  /**
   * @param uuid time of the event. It is the offset in queries, and decides about the time bucket.
   */
  def serialize(event: PersistentRepr, uuid: UUID): Future[Serialized] = {
    val (payload, tags) = event.payload match {
      case Tagged(untagged, ts) => (untagged, ts)
      case untagged             => (untagged, Set.empty[String])
    }
    serialize(event.withPayload(payload), tags, uuid)
  }

  def serialize(event: PersistentRepr, tags: Set[Tag], uuid: UUID): Future[Serialized] =
    payloads.serialize(event.payload).map { payload =>
      Serialized(
        event.persistenceId,
        event.sequenceNr,
        payload,
        tags,
        event.manifest,
        event.writerUuid,
        payloads.serializeMetadata(event.metadata),
        uuid,
        TimeBucket(uuid, bucketSize)
      )
    }

  /** Reads a row of the messages table, or of the tag_views table. */
  def persistentRepr(row: Row): Future[PersistentRepr] =
    if (row.isNull("event")) Future.failed(withoutValue(row))
    else
      payloads.deserialize(payloadOf(row), async).map { payload =>
        val event = PersistentRepr(
          payload,
          sequenceNr = row.getLong("sequence_nr"),
          persistenceId = row.getString("persistence_id"),
          manifest = row.getString("event_manifest"), // manifest for event adapters
          deleted = false,
          sender = null,
          writerUuid = row.getString("writer_uuid")
        )
        payloads.readMetadata(row).fold(event)(event.withMetadata)
      }

  def persistentReprAndOffset(row: Row): Future[(PersistentRepr, TimeBasedUUID)] =
    persistentRepr(row).map(_ -> TimeBasedUUID(row.getUuid("timestamp")))

  def taggedPersistentRepr(row: Row): Future[TaggedPersistentRepr] =
    persistentRepr(row).map(TaggedPersistentRepr(_, tagsOf(row), row.getUuid("timestamp")))

  /** Doesn't deserialize events without tags. */
  def onlyTagged(row: Row): Future[Option[TaggedPersistentRepr]] =
    if (tagsOf(row).isEmpty) Future.successful(None)
    else taggedPersistentRepr(row).map(Some(_))

  /** Reads a row of the messages table without deserializing the event. */
  def raw(row: Row): Serialized = {
    val uuid = row.getUuid("timestamp")
    Serialized(
      row.getString("persistence_id"),
      row.getLong("sequence_nr"),
      payloadOf(row),
      tagsOf(row),
      row.getString("event_manifest"),
      row.getString("writer_uuid"),
      PayloadSerialization.metadataOf(row),
      uuid,
      TimeBucket(uuid, bucketSize)
    )
  }

  private def withoutValue(row: Row): Throwable =
    new IllegalStateException(
      s"The event of [${row.getString("persistence_id")}] with sequence number [${row.getLong("sequence_nr")}] has no " +
        "value in the column event. Akka Persistence Cassandra before version 0.10 stored events in another column, " +
        "which this plugin doesn't read. See docs/migration.md."
    )

  private def payloadOf(row: Row): SerializedPayload =
    SerializedPayload(row.getByteBuffer("event"), row.getString("ser_manifest"), row.getInt("ser_id"))

  private def tagsOf(row: Row): Set[Tag] = row.getSet("tags", classOf[String]).asScala.toSet
}
