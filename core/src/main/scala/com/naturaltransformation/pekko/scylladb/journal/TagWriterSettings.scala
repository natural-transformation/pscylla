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

import scala.concurrent.duration.{Duration, FiniteDuration}

/**
 * INTERNAL API: settings of the actors that write the tag_views table.
 *
 * @param maxBufferSize how many events one tag writer may buffer, or 0 for no limit
 * @param pubsubNotification how often to announce new events of a tag. Not finite when that is switched off.
 */
private[scylladb] final case class TagWriterSettings(
  maxBatchSize: Int,
  maxBufferSize: Int,
  flushInterval: FiniteDuration,
  scanningFlushInterval: FiniteDuration,
  stopTagWriterWhenIdle: FiniteDuration,
  pubsubNotification: Duration
)
