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

package com.naturaltransformation.pekko.scylladb

import scala.concurrent.{ExecutionContext, Future}

import com.datastax.oss.driver.api.core.CqlSession

import com.naturaltransformation.pekko.scylladb.session.CqlSessionProvider

/** A database that never answers. Use it to test timeouts, because a real one answers too fast now and then. */
class SilentSessionProvider extends CqlSessionProvider {
  override def connect()(implicit ec: ExecutionContext): Future[CqlSession] = Future.never
}

object SilentSessionProvider {
  val config: String = s"""pekko.persistence.scylladb.session-provider = "${classOf[SilentSessionProvider].getName}""""
}
