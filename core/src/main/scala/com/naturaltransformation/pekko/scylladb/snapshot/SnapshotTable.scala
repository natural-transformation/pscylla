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

package com.naturaltransformation.pekko.scylladb.snapshot

import java.lang.{Integer => JInt, Long => JLong}

import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.cql.{BatchStatement, BatchType, BoundStatement, Row, Statement}

import com.naturaltransformation.pekko.scylladb.serialization.{PayloadSerialization, SerializedPayload}
import com.naturaltransformation.pekko.scylladb.session.ScyllaSession

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.persistence.{SelectedSnapshot, SnapshotMetadata, SnapshotSelectionCriteria}
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.{Done, NotUsed}

/** INTERNAL API: reads and writes the snapshots table. */
private[scylladb] final class SnapshotTable(system: ActorSystem, session: ScyllaSession, settings: SnapshotSettings)(
  implicit ec: ExecutionContext
) {

  private implicit val materializer: Materializer = Materializer.matFromSystem(system)
  private val statements                          = new SnapshotStatements(settings)
  private val payloads                            = new PayloadSerialization(system)

  private val insertSnapshot          = session.prepareOnce(statements.insertSnapshot)
  private val selectSnapshot          = session.prepareOnce(statements.selectSnapshot)
  private val selectMetadata          = session.prepareOnce(statements.selectMetadata)
  private val selectMetadataWithLimit = session.prepareOnce(statements.selectMetadataWithLimit)
  private val deleteSnapshot          = session.prepareOnce(statements.deleteSnapshot)
  private val deleteSnapshotsBetween  = session.prepareOnce(statements.deleteSnapshotsBetween)

  // Many deletes in one batch exceed the maximum size of a batch.
  private val maxDeletesInBatch = 100

  /** Prepares the statements, to be ready for the first request. */
  def initialize(): Unit =
    List(insertSnapshot, selectSnapshot, selectMetadataWithLimit, deleteSnapshot, deleteSnapshotsBetween)
      .foreach(_.futureResult())

  /** Saves a snapshot. It replaces an existing one with the same sequence number. */
  def save(metadata: SnapshotMetadata, snapshot: Any): Future[Done] =
    for {
      payload <- payloads.serialize(snapshot)
      ps      <- insertSnapshot.futureResult()
      required = ps
                   .bind()
                   .setString("persistence_id", metadata.persistenceId)
                   .setLong("sequence_nr", metadata.sequenceNr)
                   .setLong("timestamp", metadata.timestamp)
                   .setInt("ser_id", payload.serId)
                   .setString("ser_manifest", payload.serManifest)
                   .setByteBuffer("snapshot_data", payload.bytes)
      statement = payloads
                    .serializeMetadata(metadata.metadata)
                    .fold(required)(PayloadSerialization.bindMetadata(required, _))
      _ <- execute(statement)
    } yield Done

  /** The snapshot itself. It can be missing, because the metadata and the snapshot are read one after the other. */
  def load(metadata: SnapshotMetadata): Future[Option[SelectedSnapshot]] =
    for {
      ps  <- selectSnapshot.futureResult()
      row <- session.selectOne(
               ps.bind(metadata.persistenceId, metadata.sequenceNr: JLong).setExecutionProfileName(settings.readProfile)
             )
      snapshot <- row.fold(Future.successful(Option.empty[SelectedSnapshot]))(deserialize(metadata, _).map(Some(_)))
    } yield snapshot

  /** Metadata of the snapshots that match the criteria, the latest first. */
  def select(persistenceId: String, criteria: SnapshotSelectionCriteria, limit: Int): Future[Seq[SnapshotMetadata]] =
    if (hasTimestamp(criteria)) selectAll(persistenceId, criteria).take(limit.toLong).runWith(Sink.seq)
    else
      for {
        ps   <- selectMetadataWithLimit.futureResult()
        rows <- session.selectAll(
                  ps.bind(persistenceId, criteria.maxSequenceNr: JLong, criteria.minSequenceNr: JLong, limit: JInt)
                    .setExecutionProfileName(settings.readProfile)
                )
      } yield rows.map(metadataOf)

  /** Same as `select`, without a limit. */
  def selectAll(persistenceId: String, criteria: SnapshotSelectionCriteria): Source[SnapshotMetadata, NotUsed] =
    Source
      .future(selectMetadata.futureResult())
      .flatMapConcat { ps =>
        session.select(
          ps.bind(persistenceId, criteria.maxSequenceNr: JLong, criteria.minSequenceNr: JLong)
            .setExecutionProfileName(settings.readProfile)
        )
      }
      .map(metadataOf)
      // The query has already selected by sequence number. The timestamp is not part of the key.
      .filter(md => md.timestamp >= criteria.minTimestamp && md.timestamp <= criteria.maxTimestamp)

  def delete(metadata: SnapshotMetadata): Future[Done] = bindDelete(metadata).flatMap(execute(_))

  def delete(persistenceId: String, criteria: SnapshotSelectionCriteria): Future[Done] =
    if (hasTimestamp(criteria))
      selectAll(persistenceId, criteria)
        .mapAsync(1)(bindDelete)
        .grouped(maxDeletesInBatch)
        .mapAsync(1)(deletes => execute(BatchStatement.newInstance(BatchType.UNLOGGED, deletes: _*)))
        .runWith(Sink.ignore)
    else
      deleteSnapshotsBetween.futureResult().flatMap { ps =>
        execute(ps.bind(persistenceId, criteria.minSequenceNr: JLong, criteria.maxSequenceNr: JLong))
      }

  private def bindDelete(metadata: SnapshotMetadata): Future[BoundStatement] =
    deleteSnapshot.futureResult().map(_.bind(metadata.persistenceId, metadata.sequenceNr: JLong))

  private def hasTimestamp(criteria: SnapshotSelectionCriteria): Boolean =
    criteria.minTimestamp > 0L || criteria.maxTimestamp < Long.MaxValue

  private def metadataOf(row: Row): SnapshotMetadata =
    SnapshotMetadata(row.getString("persistence_id"), row.getLong("sequence_nr"), row.getLong("timestamp"))

  private def deserialize(metadata: SnapshotMetadata, row: Row): Future[SelectedSnapshot] =
    if (row.isNull("snapshot_data"))
      Future.failed(
        new IllegalStateException(
          s"The snapshot of [${metadata.persistenceId}] with sequence number [${metadata.sequenceNr}] has no value in " +
            "the column snapshot_data. Versions of the Cassandra plugin before 1.0 stored snapshots in another column, " +
            "which this plugin doesn't read. See docs/migration.md."
        )
      )
    else {
      val payload =
        SerializedPayload(row.getByteBuffer("snapshot_data"), row.getString("ser_manifest"), row.getInt("ser_id"))
      payloads.deserialize(payload, async = false).map { snapshot =>
        SelectedSnapshot(payloads.readMetadata(row).fold(metadata)(metadata.withMetadata), snapshot)
      }
    }

  private def execute[T <: Statement[T]](statement: Statement[T]): Future[Done] =
    session.executeWrite(statement.setExecutionProfileName(settings.writeProfile))
}
