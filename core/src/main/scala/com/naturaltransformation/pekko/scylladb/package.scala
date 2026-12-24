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

package com.naturaltransformation.pekko

import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneOffset}
import java.util.UUID

import scala.concurrent.Future
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.uuid.Uuids
import com.typesafe.config.{Config, ConfigValueType}

import org.apache.pekko.Done

package object scylladb {

  private[scylladb] type Tag           = String
  private[scylladb] type PersistenceId = String
  private[scylladb] type SequenceNr    = Long

  /** Numbers the events of one persistence id within one tag. It starts at 1 and has no gaps. */
  private[scylladb] type TagPidSequenceNr = Long

  private[scylladb] val FutureDone: Future[Done] = Future.successful(Done)

  private[scylladb] val FutureUnit: Future[Unit] = Future.unit

  private val timestampFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss:SSS").withZone(ZoneOffset.UTC)

  private[scylladb] def formatOffset(uuid: UUID): String = s"$uuid (${formatUnixTime(Uuids.unixTimestamp(uuid))})"

  private[scylladb] def formatUnixTime(unixTime: Long): String =
    timestampFormatter.format(Instant.ofEpochMilli(unixTime))

  /** Reads a list that is written as a config list, or as a comma-separated string. */
  private[scylladb] def getListFromConfig(config: Config, key: String): List[String] =
    config.getValue(key).valueType() match {
      // case ConfigValueType.OBJECT is needed to handle dot notation (x.0=y x.1=z) due to Typesafe Config implementation quirk.
      // https://github.com/lightbend/config/blob/master/config/src/main/java/com/typesafe/config/impl/DefaultTransformer.java#L83
      case ConfigValueType.LIST | ConfigValueType.OBJECT => config.getStringList(key).asScala.toList
      case ConfigValueType.STRING                        => config.getString(key).split(",").map(_.trim).filter(_.nonEmpty).toList
      case _                                             => throw new IllegalArgumentException(s"$key should be a List, Object or String")
    }
}
