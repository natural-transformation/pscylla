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

package com.naturaltransformation.pekko.scylladb.reconciler.javadsl

import java.util.concurrent.CompletionStage
import java.util.{Set => JSet}

import scala.concurrent.ExecutionContext
import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._

import com.naturaltransformation.pekko.scylladb.reconciler.{
  Reconciliation => ScalaReconciliation,
  ReconciliationSettings
}

import org.apache.pekko.actor.ClassicActorSystemProvider
import org.apache.pekko.stream.javadsl.Source
import org.apache.pekko.{Done, NotUsed}

/**
 * Java API: For reconciling with tag_views table with the messages table. Can be used to fix data issues causes
 * by split brains or persistence ids running in multiple locations.
 *
 * Should not be run at the same time as an application.
 *
 * See the Scala API [[com.naturaltransformation.pekko.scylladb.reconciler.Reconciliation]] for what the methods do.
 */
final class Reconciliation private (delegate: ScalaReconciliation) {

  def this(systemProvider: ClassicActorSystemProvider, settings: ReconciliationSettings) =
    this(new ScalaReconciliation(systemProvider, settings))

  def this(systemProvider: ClassicActorSystemProvider) = this(new ScalaReconciliation(systemProvider))

  /** For another plugin. `configPath` is the path of the plugin configuration, for example `second-scylladb-plugin`. */
  def this(systemProvider: ClassicActorSystemProvider, configPath: String) =
    this(new ScalaReconciliation(systemProvider, configPath))

  def deleteTagViewForPersistenceIds(persistenceIds: JSet[String], tag: String): CompletionStage[Done] =
    delegate.deleteTagViewForPersistenceIds(persistenceIds.asScala.toSet, tag).asJava

  def rebuildTagViewForPersistenceIds(persistenceId: String): CompletionStage[Done] =
    delegate.rebuildTagViewForPersistenceIds(persistenceId).asJava

  def allTags(): Source[String, NotUsed] = delegate.allTags().asJava

  def tagsForPersistenceId(persistenceId: String): CompletionStage[JSet[String]] =
    delegate.tagsForPersistenceId(persistenceId).map(_.asJava)(ExecutionContext.parasitic).asJava

  def truncateTagView(): CompletionStage[Done] = delegate.truncateTagView().asJava

  def rebuildAllPersistenceIds(): CompletionStage[Done] = delegate.rebuildAllPersistenceIds().asJava
}
