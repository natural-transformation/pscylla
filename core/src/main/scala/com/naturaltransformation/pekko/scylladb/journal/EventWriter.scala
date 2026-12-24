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

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.cql.{BatchStatement, BatchType, BoundStatement, PreparedStatement, Statement}

import com.naturaltransformation.pekko.scylladb.{FutureDone, FutureUnit}
import com.naturaltransformation.pekko.scylladb.journal.Partitions.partitionNr
import com.naturaltransformation.pekko.scylladb.serialization.PayloadSerialization
import com.naturaltransformation.pekko.scylladb.session.ScyllaSession

import org.apache.pekko.Done

/** INTERNAL API: writes events to the messages table. */
private[scylladb] final class EventWriter(
  session: ScyllaSession,
  statements: JournalStatements,
  settings: JournalSettings
)(implicit ec: ExecutionContext) {

  private val insertMessage       = session.prepareOnce(statements.insertMessage)
  private val insertPersistenceId = session.prepareOnce(statements.insertIntoAllPersistenceIds)

  // A batch must not span more than two partitions, see Partitions. Smaller batches than a partition never do.
  private val maxBatchSize = math.min(settings.maxMessageBatchSize.toLong, settings.targetPartitionSize).toInt

  /** Prepares the statements, to be ready for the first write. */
  def initialize(): Unit = {
    insertMessage.futureResult()
    if (settings.supportAllPersistenceIds) insertPersistenceId.futureResult()
  }

  /** Writes events of one persistence id. Batches are written in order, one after the other. */
  def write(writes: Seq[SerializedAtomicWrite]): Future[Unit] =
    Partitions.group(writes, maxBatchSize).foldLeft(FutureUnit) { (previous, group) =>
      previous.flatMap(_ => writeBatch(group.flatMap(_.events)))
    }

  private def writeBatch(events: Seq[Serialized]): Future[Unit] = {
    val partition = partitionNr(events.last.sequenceNr, settings.targetPartitionSize)
    require(
      partition - partitionNr(events.head.sequenceNr, settings.targetPartitionSize) <= 1,
      "Do not support AtomicWrites that span 3 partitions. Keep AtomicWrites <= max partition size."
    )
    for {
      // The first event also goes into the all_persistence_ids table, which is used by the persistenceIds query.
      _ <- if (settings.supportAllPersistenceIds && events.head.sequenceNr == 1L)
             registerPersistenceId(events.head.persistenceId)
           else FutureDone
      ps       <- insertMessage.futureResult()
      statement = events.map(bind(ps, partition, _)) match {
                    case Seq(single) => single.setExecutionProfileName(settings.writeProfile): Statement[?]
                    // All rows are in the same partition, so an unlogged batch is atomic.
                    case several =>
                      BatchStatement
                        .newInstance(BatchType.UNLOGGED, several: _*)
                        .setExecutionProfileName(settings.writeProfile)
                  }
      _ <- session.executeWrite(statement)
    } yield ()
  }

  /** Adds a persistence id to the all_persistence_ids table. */
  private def registerPersistenceId(persistenceId: String): Future[Done] =
    insertPersistenceId.futureResult().flatMap { ps =>
      session.executeWrite(ps.bind(persistenceId).setExecutionProfileName(settings.writeProfile))
    }

  private def bind(ps: PreparedStatement, partition: Long, event: Serialized): BoundStatement = {
    val required = ps
      .bind()
      .setString("persistence_id", event.persistenceId)
      .setLong("partition_nr", partition)
      .setLong("sequence_nr", event.sequenceNr)
      .setUuid("timestamp", event.timeUuid)
      // Keeping as text for backward compatibility
      .setString("timebucket", event.timeBucket.key.toString)
      .setString("writer_uuid", event.writerUuid)
      .setInt("ser_id", event.event.serId)
      .setString("ser_manifest", event.event.serManifest)
      .setString("event_manifest", event.eventAdapterManifest)
      .setByteBuffer("event", event.event.bytes)
    val withTags =
      if (event.tags.isEmpty) required else required.setSet("tags", event.tags.asJava, classOf[String])
    event.meta.fold(withTags)(PayloadSerialization.bindMetadata(withTags, _))
  }
}
