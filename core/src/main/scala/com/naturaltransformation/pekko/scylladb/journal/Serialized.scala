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

import com.naturaltransformation.pekko.scylladb.serialization.SerializedPayload

/** INTERNAL API: an event in its serialized form, with everything that is stored along with it. */
private[scylladb] final case class Serialized(
  persistenceId: String,
  sequenceNr: Long,
  event: SerializedPayload,
  tags: Set[String],
  eventAdapterManifest: String,
  writerUuid: String,
  meta: Option[SerializedPayload],
  timeUuid: UUID,
  timeBucket: TimeBucket
) {
  // never log the payload
  override def toString: String = s"Serialized($persistenceId, $sequenceNr, $timeBucket)"
}

/** INTERNAL API: events that must be written together. */
private[scylladb] final case class SerializedAtomicWrite(events: Seq[Serialized])
