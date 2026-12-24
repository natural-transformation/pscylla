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

package com.naturaltransformation.pekko.scylladb.serialization

import java.nio.ByteBuffer

import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal
import scala.util.{Failure, Success}

import com.datastax.oss.driver.api.core.cql.{BoundStatement, Row}
import com.datastax.oss.protocol.internal.util.Bytes

import org.apache.pekko.actor.{ActorSystem, ExtendedActorSystem}
import org.apache.pekko.event.Logging
import org.apache.pekko.persistence.SerializedEvent
import org.apache.pekko.serialization.{AsyncSerializer, Serialization, SerializationExtension, Serializers}

/** INTERNAL API: an event, snapshot or metadata in the form that is stored. */
private[scylladb] final case class SerializedPayload(bytes: ByteBuffer, serManifest: String, serId: Int) {
  // never log the bytes
  override def toString: String = s"SerializedPayload($serManifest, $serId)"
}

/** INTERNAL API: serializes events, snapshots and their metadata with the serializers of the actor system. */
private[scylladb] final class PayloadSerialization(system: ActorSystem) {

  private val log           = Logging(system, classOf[PayloadSerialization])
  private val serialization = SerializationExtension(system)

  def serialize(payload: Any)(implicit ec: ExecutionContext): Future[SerializedPayload] =
    payload match {
      case event: SerializedEvent =>
        // already serialized, store the wrapped event's serialization information as is
        Future.successful(SerializedPayload(ByteBuffer.wrap(event.bytes), event.serializerManifest, event.serializerId))
      case _ =>
        try {
          val value      = payload.asInstanceOf[AnyRef]
          val serializer = serialization.findSerializerFor(value)
          val manifest   = Serializers.manifestFor(serializer, value)
          val bytes      = serializer match {
            case async: AsyncSerializer => withTransportInformation(async.toBinaryAsync(value))
            // Serialization.serialize adds transport info
            case _ => Future(serialization.serialize(value).get)
          }
          bytes.map(b => SerializedPayload(ByteBuffer.wrap(b), manifest, serializer.identifier))
        } catch {
          case NonFatal(e) => Future.failed(e)
        }
    }

  /** @param async whether to deserialize on another thread */
  def deserialize(payload: SerializedPayload, async: Boolean)(implicit ec: ExecutionContext): Future[AnyRef] =
    try {
      // Read the bytes here, because a ByteBuffer is not thread safe.
      val bytes = Bytes.getArray(payload.bytes)
      // Serialization.deserialize adds transport info
      def deserialized: AnyRef = serialization.deserialize(bytes, payload.serId, payload.serManifest).get
      serialization.serializerByIdentity.get(payload.serId) match {
        case Some(serializer: AsyncSerializer) =>
          withTransportInformation(serializer.fromBinaryAsync(bytes, payload.serManifest))
        case _ if async => Future(deserialized)
        case _          => Future.successful(deserialized)
      }
    } catch {
      case NonFatal(e) => Future.failed(e)
    }

  def serializeMetadata(metadata: Option[Any]): Option[SerializedPayload] =
    metadata.map { value =>
      val ref        = value.asInstanceOf[AnyRef]
      val serializer = serialization.findSerializerFor(ref)
      SerializedPayload(
        ByteBuffer.wrap(serialization.serialize(ref).get),
        Serializers.manifestFor(serializer, ref),
        serializer.identifier
      )
    }

  /** The metadata of an event or snapshot, if it has any. Metadata that can't be deserialized is ignored. */
  def readMetadata(row: Row): Option[Any] =
    PayloadSerialization.metadataOf(row).flatMap { metadata =>
      serialization.deserialize(Bytes.getArray(metadata.bytes), metadata.serId, metadata.serManifest) match {
        case Success(value) => Some(value)
        case Failure(e)     =>
          log.warning(
            "Deserialization of metadata failed (pid: [{}], seq_nr: [{}], metadata: [{}]), ignoring metadata. Exception: {}",
            row.getString("persistence_id"),
            row.getLong("sequence_nr"),
            metadata,
            e
          )
          None
      }
    }

  private def withTransportInformation[T](f: => T): T =
    Serialization.withTransportInformation(system.asInstanceOf[ExtendedActorSystem])(() => f)
}

/** INTERNAL API: the metadata columns, which the messages, tag_views and snapshots tables have in common. */
private[scylladb] object PayloadSerialization {

  def bindMetadata(statement: BoundStatement, metadata: SerializedPayload): BoundStatement =
    statement
      .setInt("meta_ser_id", metadata.serId)
      .setString("meta_ser_manifest", metadata.serManifest)
      .setByteBuffer("meta", metadata.bytes)

  /** The serialized metadata, if the event or snapshot has any. */
  def metadataOf(row: Row): Option[SerializedPayload] =
    Option(row.getByteBuffer("meta"))
      .map(SerializedPayload(_, row.getString("meta_ser_manifest"), row.getInt("meta_ser_id")))
}
