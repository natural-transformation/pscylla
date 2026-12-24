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

package com.naturaltransformation.pekko.scylladb.query

import scala.collection.immutable.Queue
import scala.concurrent.Future
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._
import scala.util.{Failure, Success, Try}

import com.datastax.oss.driver.api.core.cql.AsyncResultSet

import org.apache.pekko.stream.stage._
import org.apache.pekko.stream.{Attributes, Outlet, SourceShape}

/** INTERNAL API */
private[scylladb] object AllPersistenceIdsStage {
  private case object Poll
}

/**
 * INTERNAL API: emits every persistence id once.
 *
 * @param refreshInterval how often to look for new ones. The stage completes when all have been emitted if it is None.
 * @param select reads the first page of the rows. There can be several rows with the same persistence id.
 */
private[scylladb] final class AllPersistenceIdsStage(
  refreshInterval: Option[FiniteDuration],
  select: () => Future[AsyncResultSet]
) extends GraphStage[SourceShape[String]] {
  import AllPersistenceIdsStage._

  private val out: Outlet[String] = Outlet("AllPersistenceIds.out")

  override val shape: SourceShape[String] = SourceShape(out)

  override def createLogic(inheritedAttributes: Attributes): GraphStageLogic =
    new TimerGraphStageLogic(shape) with OutHandler {

      private var known  = Set.empty[String]
      private var buffer = Queue.empty[String]
      // the page after the last one that has been read, if there is one
      private var nextPage: Option[() => Future[AsyncResultSet]] = None
      private var queryInProgress                                = false

      setHandler(out, this)

      private val pageCallback = getAsyncCallback[Try[AsyncResultSet]] {
        case Failure(e)    => failStage(e)
        case Success(page) =>
          queryInProgress = false
          val ids = page.currentPage().asScala.map(_.getString("persistence_id")).toList.distinct.filterNot(known)
          known ++= ids
          buffer = buffer.enqueueAll(ids)
          nextPage = Option.when(page.hasMorePages)(() => page.fetchNextPage().asScala)
          emitNext()
      }

      override def preStart(): Unit = {
        read(select)
        refreshInterval.foreach(interval => scheduleWithFixedDelay(Poll, Polling.initialDelay(interval), interval))
      }

      override protected def onTimer(timerKey: Any): Unit =
        // don't start again before the rows of the previous query have been emitted
        if (!queryInProgress && nextPage.isEmpty && buffer.isEmpty) read(select)

      override def onPull(): Unit = emitNext()

      private def emitNext(): Unit =
        buffer.dequeueOption match {
          case Some((id, rest)) if isAvailable(out) =>
            buffer = rest
            push(out, id)
          case Some(_) => // wait until downstream pulls
          case None    =>
            // The page can be empty, or have only known ids. So go on until the last page.
            if (!queryInProgress) nextPage match {
              case Some(fetch)                     => read(fetch)
              case None if refreshInterval.isEmpty => completeStage()
              case None                            => // wait for the next poll
            }
        }

      private def read(page: () => Future[AsyncResultSet]): Unit = {
        queryInProgress = true
        nextPage = None
        page().onComplete(pageCallback.invoke)(materializer.executionContext)
      }
    }
}
