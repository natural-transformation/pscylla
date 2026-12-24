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

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.{CompletableFuture, CompletionStage}

import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, ColumnDefinitions, ExecutionInfo, Row}

/**
 * Rows and pages without a database.
 *
 * ScyllaDB decides where it cuts a result into pages, and pages can be empty. Tests can't make a real server do that at
 * a given place. With these they can.
 */
object FakeDb {

  /** A row with the given columns. Only the getters by column name work. */
  def row(columns: (String, Any)*): Row = {
    val values                     = columns.toMap
    val handler: InvocationHandler = (_: Any, method: Method, args: Array[AnyRef]) =>
      method.getName match {
        case "toString"                                         => values.toString
        case "hashCode"                                         => Int.box(values.hashCode)
        case "equals"                                           => Boolean.box(false)
        case "isNull"                                           => Boolean.box(values.get(args(0).toString).forall(_ == null))
        case getter if getter.startsWith("get") && args != null =>
          values.getOrElse(args(0).toString, null) match {
            case null if getter == "getLong" => Long.box(0L)
            case null if getter == "getInt"  => Int.box(0)
            case null if getter == "getSet"  => Set.empty.asJava
            case set: Set[?]                 => set.asJava
            case value                       => value.asInstanceOf[AnyRef]
          }
        case other => throw new UnsupportedOperationException(other)
      }
    Proxy.newProxyInstance(getClass.getClassLoader, Array(classOf[Row]), handler).asInstanceOf[Row]
  }

  /** A result with the given pages. It behaves like that of the driver, which gives out every row only once. */
  def pages(first: Seq[Row], others: Seq[Row]*): AsyncResultSet = new FakePages(first, others.toList)

  /** The first page is fine, but fetching the second one fails. */
  def failingAfter(first: Seq[Row], failure: Throwable): AsyncResultSet =
    new FakePages(first, List(Nil)) {
      override def fetchNextPage(): CompletionStage[AsyncResultSet] = CompletableFuture.failedFuture(failure)
    }

  /** The first page is fine. Fetching the second one fails a number of times, and then it works. */
  def failingPages(first: Seq[Row], failure: Throwable, failures: Int, second: Seq[Row]): AsyncResultSet =
    new FakePages(first, List(second)) {
      private var left = failures

      override def fetchNextPage(): CompletionStage[AsyncResultSet] =
        if (left == 0) super.fetchNextPage()
        else {
          left -= 1
          CompletableFuture.failedFuture(failure)
        }
    }

  private class FakePages(page: Seq[Row], others: List[Seq[Row]]) extends AsyncResultSet {
    private var left = page.toList

    private val iterator: java.util.Iterator[Row] = new java.util.Iterator[Row] {
      override def hasNext: Boolean = left.nonEmpty
      override def next(): Row      = {
        val row = left.head
        left = left.tail
        row
      }
    }

    override def remaining(): Int                                 = left.size
    override def currentPage(): java.lang.Iterable[Row]           = () => iterator
    override def hasMorePages: Boolean                            = others.nonEmpty
    override def fetchNextPage(): CompletionStage[AsyncResultSet] = others match {
      case next :: rest => CompletableFuture.completedFuture(new FakePages(next, rest))
      case Nil          => throw new IllegalStateException("No next page. Use hasMorePages before calling this method.")
    }
    override def wasApplied(): Boolean                   = true
    override def getColumnDefinitions: ColumnDefinitions = throw new UnsupportedOperationException
    override def getExecutionInfo: ExecutionInfo         = throw new UnsupportedOperationException
  }
}
