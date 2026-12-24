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

/*
 * Replication.apply and parseFactor are based on getReplicationStrategy in PluginSettings.scala
 * of the Apache Pekko project, which was derived from Akka. They have been changed for ScyllaDB.
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pekko.scylladb.schema

import java.util.Locale

import scala.util.Try

import com.typesafe.config.Config

import com.naturaltransformation.pekko.scylladb.getListFromConfig

/**
 * INTERNAL API: name of a keyspace, and how to create it when `keyspace-autocreate` is on.
 *
 * @param tablets whether the keyspace uses tablets. `None` leaves it to the server.
 */
private[scylladb] final case class KeyspaceSettings(
  name: String,
  autoCreate: Boolean,
  replication: Replication,
  tablets: Option[Boolean]
) {

  def createStatement: String = {
    val tabletsOption = tablets.fold("")(enabled => s"\n  AND tablets = {'enabled': $enabled}")
    s"CREATE KEYSPACE IF NOT EXISTS $name\n  WITH replication = ${replication.cql}$tabletsOption"
  }
}

private[scylladb] object KeyspaceSettings {

  /** Reads the keyspace settings from the `journal` or `snapshot` section. */
  def apply(config: Config): KeyspaceSettings = {
    val replication = Replication(config)
    KeyspaceSettings(
      Cql.validIdentifier("keyspace", config.getString("keyspace")),
      config.getBoolean("keyspace-autocreate"),
      replication,
      tabletsFor(replication, config.getString("tablets"))
    )
  }

  private def tabletsFor(replication: Replication, setting: String): Option[Boolean] = {
    val requested = setting.toLowerCase(Locale.ROOT) match {
      case "default"       => None
      case "on" | "true"   => Some(true)
      case "off" | "false" => Some(false)
      case other           => throw new IllegalArgumentException(s"tablets must be default, on or off, but was [$other]")
    }
    replication match {
      // ScyllaDB uses tablets by default, and rejects SimpleStrategy for them. So turn them off.
      case _: Replication.Simple =>
        require(!requested.contains(true), "SimpleStrategy doesn't support tablets. Use NetworkTopologyStrategy.")
        Some(false)
      case _ => requested
    }
  }
}

/** INTERNAL API: the replication option of a keyspace. */
private[scylladb] sealed trait Replication {
  def cql: String
}

private[scylladb] object Replication {

  /** For tests on a single node. Has no notion of data centers and racks, and doesn't work with tablets. */
  final case class Simple(factor: Int) extends Replication {
    override def cql: String = Cql.map(List("class" -> "'SimpleStrategy'", "replication_factor" -> factor.toString))
  }

  /** The same number of replicas in every data center. */
  final case class EveryDataCenter(factor: Int) extends Replication {
    override def cql: String =
      Cql.map(List("class" -> "'NetworkTopologyStrategy'", "replication_factor" -> factor.toString))
  }

  /** A number of replicas for each data center. */
  final case class PerDataCenter(factors: Seq[(String, Int)]) extends Replication {
    override def cql: String =
      Cql.map(("class" -> "'NetworkTopologyStrategy'") +: factors.map { case (dc, factor) => dc -> factor.toString })
  }

  def apply(config: Config): Replication = {
    val factor = config.getInt("replication-factor")
    config.getString("replication-strategy").toLowerCase(Locale.ROOT) match {
      case "simplestrategy"          => Simple(factor)
      case "networktopologystrategy" =>
        getListFromConfig(config, "data-center-replication-factors") match {
          case Nil     => EveryDataCenter(factor)
          case factors => PerDataCenter(factors.map(parseFactor))
        }
      case other => throw new IllegalArgumentException(s"Replication strategy [$other] is unknown and not supported.")
    }
  }

  private def parseFactor(text: String): (String, Int) =
    text.split(":").map(_.trim) match {
      case Array(dataCenter, factor) if dataCenter.nonEmpty && Try(factor.toInt).isSuccess => dataCenter -> factor.toInt
      case _                                                                               =>
        throw new IllegalArgumentException(
          s"A data-center-replication-factor must have the form dataCenterName:replicationFactor, but was [$text]."
        )
    }
}
