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

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, Row}

import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Source

/**
 * INTERNAL API
 *
 * Reads result sets page by page.
 *
 * ScyllaDB can return an empty page while more pages follow. It cuts a page after it has read a number of
 * tombstones (`query_tombstone_page_limit`), even when it has not found a live row yet. So an empty page
 * does not mean the end of the result. Only `hasMorePages` tells that.
 */
private[scylladb] object Pages {

  /** True when this page has no rows left and no page follows. */
  def isExhausted(rs: AsyncResultSet): Boolean =
    rs.remaining() == 0 && !rs.hasMorePages

  /** The first row of the result, on whatever page it is. */
  def firstRow(rs: AsyncResultSet)(implicit ec: ExecutionContext): Future[Option[Row]] =
    Option(rs.one()) match {
      case None if rs.hasMorePages => rs.fetchNextPage().asScala.flatMap(firstRow)
      case row                     => Future.successful(row)
    }

  /**
   * The rows of all pages. A page is only fetched when downstream asks for more rows.
   *
   * @param read fetches a page. It may do that more than once, to try again after a failure.
   */
  def rows(
    firstPage: () => Future[AsyncResultSet],
    read: (() => Future[AsyncResultSet]) => Future[AsyncResultSet] = _.apply()
  )(implicit ec: ExecutionContext): Source[Row, NotUsed] =
    Source
      .unfoldAsync(Option(firstPage)) {
        case None        => Future.successful(None)
        case Some(fetch) =>
          read(fetch).map { rs =>
            val nextPage = Option.when(rs.hasMorePages)(() => rs.fetchNextPage().asScala)
            Some(nextPage -> rs.currentPage().asScala.toVector)
          }
      }
      .mapConcat(identity)
}
