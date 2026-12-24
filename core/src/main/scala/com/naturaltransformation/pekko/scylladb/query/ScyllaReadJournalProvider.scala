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

package com.naturaltransformation.pekko.scylladb.query

import com.typesafe.config.Config

import org.apache.pekko.actor.ExtendedActorSystem
import org.apache.pekko.persistence.query.ReadJournalProvider

/** The plugin class of the queries, see the `query` section of the configuration. */
final class ScyllaReadJournalProvider(system: ExtendedActorSystem, config: Config, configPath: String)
    extends ReadJournalProvider {

  private val scalaJournal = new scaladsl.ScyllaReadJournal(system, configPath)
  private val javaJournal  = new javadsl.ScyllaReadJournal(scalaJournal)

  override def scaladslReadJournal(): scaladsl.ScyllaReadJournal = scalaJournal

  override def javadslReadJournal(): javadsl.ScyllaReadJournal = javaJournal
}
