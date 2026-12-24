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

package com.naturaltransformation.pekko.scylladb.query

import com.datastax.oss.driver.api.core.cql.Row

import org.scalacheck.Gen

/** ScyllaDB decides where a result is cut into pages. */
object RandomPages {

  /** Cuts rows into pages at random places. Pages can be empty, also the first and the last ones. */
  val cuts: Gen[Seq[Row] => List[Seq[Row]]] =
    Gen.listOf(Gen.choose(0, 4)).map { sizes => (rows: Seq[Row]) =>
      val (pages, rest) = sizes.foldLeft((List.empty[Seq[Row]], rows)) { case ((done, left), size) =>
        (done :+ left.take(size), left.drop(size))
      }
      pages :+ rest
    }
}
