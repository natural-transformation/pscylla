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

package com.naturaltransformation.pekko.scylladb.session

import java.util.concurrent.CompletionException

import scala.annotation.tailrec

import com.datastax.oss.driver.api.core.servererrors.InvalidQueryException

/**
 * INTERNAL API: matches the failure of a statement that uses a table which doesn't exist.
 *
 * The tables of a feature that is switched off might not exist. But they do if it was switched on before, and then the
 * tools must not leave rows behind in them. So the tools try it, and ignore this failure.
 */
private[scylladb] object MissingTable {

  @tailrec
  def unapply(failure: Throwable): Boolean = failure match {
    case e: CompletionException if e.getCause != null => unapply(e.getCause)
    // ScyllaDB has no error code of its own for this.
    case e: InvalidQueryException => e.getMessage.contains("unconfigured table")
    case _                        => false
  }
}

/** INTERNAL API: recognizes the failure of a statement because its keyspace doesn't exist. */
private[scylladb] object MissingKeyspace {

  @tailrec
  def unapply(failure: Throwable): Boolean = failure match {
    case e: CompletionException if e.getCause != null => unapply(e.getCause)
    case e: InvalidQueryException                     => e.getMessage.matches("Keyspace .* does not exist")
    case _                                            => false
  }
}
