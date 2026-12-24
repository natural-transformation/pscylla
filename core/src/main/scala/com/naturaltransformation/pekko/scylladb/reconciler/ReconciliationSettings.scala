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

package com.naturaltransformation.pekko.scylladb.reconciler

import com.typesafe.config.Config

final class ReconciliationSettings(config: Config) {
  val readProfile: String    = config.getString("read-profile")
  val writeProfile: String   = config.getString("write-profile")
  val pluginLocation: String = config.getString("plugin-location")
}
