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

package com.naturaltransformation.pekko.scylladb.cleanup.javadsl

import java.util.concurrent.CompletionStage
import java.util.{List => JList, Optional}

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._
import scala.jdk.OptionConverters._

import com.naturaltransformation.pekko.scylladb.cleanup.{Cleanup => ScalaCleanup, CleanupSettings}

import org.apache.pekko.Done
import org.apache.pekko.actor.ClassicActorSystemProvider
import org.apache.pekko.persistence.SnapshotMetadata

/**
 * Java API: Tool for deleting all events and/or snapshots for a given list of `persistenceIds` without using
 * persistent actors. It's important that the actors with corresponding `persistenceId` are not running
 * at the same time as using the tool.
 *
 * See the Scala API [[com.naturaltransformation.pekko.scylladb.cleanup.Cleanup]] for what the methods do.
 */
final class Cleanup private (delegate: ScalaCleanup) {

  def this(systemProvider: ClassicActorSystemProvider, settings: CleanupSettings) =
    this(new ScalaCleanup(systemProvider, settings))

  def this(systemProvider: ClassicActorSystemProvider) = this(new ScalaCleanup(systemProvider))

  /** For another plugin. `configPath` is the path of the plugin configuration, for example `second-scylladb-plugin`. */
  def this(systemProvider: ClassicActorSystemProvider, configPath: String) =
    this(new ScalaCleanup(systemProvider, configPath))

  /** @return metadata of the oldest snapshot that is kept, or empty if there are no snapshots */
  def deleteBeforeSnapshot(
    persistenceId: String,
    snapshotsToKeep: Int,
    keepAfterUnixTimestamp: Long
  ): CompletionStage[Optional[SnapshotMetadata]] =
    toJava(delegate.deleteBeforeSnapshot(persistenceId, snapshotsToKeep, keepAfterUnixTimestamp))

  /** @return metadata of the oldest snapshot that is kept, or empty if there are no snapshots */
  def deleteBeforeSnapshot(
    persistenceId: String,
    maxSnapshotsToKeep: Int
  ): CompletionStage[Optional[SnapshotMetadata]] =
    toJava(delegate.deleteBeforeSnapshot(persistenceId, maxSnapshotsToKeep))

  def deleteAllSnapshots(persistenceId: String): CompletionStage[Done] =
    delegate.deleteAllSnapshots(persistenceId).asJava

  def deleteAllSnapshots(persistenceIds: JList[String]): CompletionStage[Done] =
    delegate.deleteAllSnapshots(persistenceIds.asScala.toList).asJava

  def deleteEventsTo(persistenceId: String, toSequenceNr: Long): CompletionStage[Done] =
    delegate.deleteEventsTo(persistenceId, toSequenceNr).asJava

  def deleteAllEvents(persistenceId: String, neverUsePersistenceIdAgain: Boolean): CompletionStage[Done] =
    delegate.deleteAllEvents(persistenceId, neverUsePersistenceIdAgain).asJava

  def deleteAllEvents(persistenceIds: JList[String], neverUsePersistenceIdAgain: Boolean): CompletionStage[Done] =
    delegate.deleteAllEvents(persistenceIds.asScala.toList, neverUsePersistenceIdAgain).asJava

  def deleteAllTaggedEvents(persistenceId: String): CompletionStage[Done] =
    delegate.deleteAllTaggedEvents(persistenceId).asJava

  def deleteAllTaggedEvents(persistenceIds: JList[String]): CompletionStage[Done] =
    delegate.deleteAllTaggedEvents(persistenceIds.asScala.toList).asJava

  def cleanupBeforeSnapshot(persistenceId: String, nrSnapshotsToKeep: Int): CompletionStage[Done] =
    delegate.cleanupBeforeSnapshot(persistenceId, nrSnapshotsToKeep).asJava

  def cleanupBeforeSnapshot(persistenceId: String, nrSnapshotsToKeep: Int, keepAfter: Long): CompletionStage[Done] =
    delegate.cleanupBeforeSnapshot(persistenceId, nrSnapshotsToKeep, keepAfter).asJava

  def cleanupBeforeSnapshot(persistenceIds: JList[String], nrSnapshotsToKeep: Int): CompletionStage[Done] =
    delegate.cleanupBeforeSnapshot(persistenceIds.asScala.toList, nrSnapshotsToKeep).asJava

  def cleanupBeforeSnapshot(
    persistenceIds: JList[String],
    nrSnapshotsToKeep: Int,
    keepAfter: Long
  ): CompletionStage[Done] =
    delegate.cleanupBeforeSnapshot(persistenceIds.asScala.toList, nrSnapshotsToKeep, keepAfter).asJava

  def deleteAll(persistenceId: String, neverUsePersistenceIdAgain: Boolean): CompletionStage[Done] =
    delegate.deleteAll(persistenceId, neverUsePersistenceIdAgain).asJava

  def deleteAll(persistenceIds: JList[String], neverUsePersistenceIdAgain: Boolean): CompletionStage[Done] =
    delegate.deleteAll(persistenceIds.asScala.toList, neverUsePersistenceIdAgain).asJava

  private def toJava(oldest: Future[Option[SnapshotMetadata]]): CompletionStage[Optional[SnapshotMetadata]] =
    oldest.map(_.toJava)(ExecutionContext.parasitic).asJava
}
