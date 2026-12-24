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

import scala.annotation.tailrec
import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.FutureConverters._
import scala.util.{Failure, Success, Try}

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, Row}

import com.naturaltransformation.pekko.scylladb.journal.Partitions.partitionNr
import com.naturaltransformation.pekko.scylladb.session.Pages.isExhausted

import org.apache.pekko.stream.stage._
import org.apache.pekko.stream.{Attributes, Outlet, SourceShape}

/** INTERNAL API */
private[scylladb] object EventsByPersistenceIdStage {

  /** Why a partition is queried. It decides what to do when the query finds nothing. */
  private sealed trait Purpose

  /** The partition of the last event. More events may have been written to it since. */
  private case object SamePartition extends Purpose

  /** The partition after that of the last event. */
  private case object NextPartition extends Purpose

  /** The partition after the next one, because a write may have skipped that. */
  private case object SkippedPartition extends Purpose

  /** Search for an event that must be there, because a later one has been seen. */
  private final case class MissingEvent(partition: Long) extends Purpose

  private sealed trait QueryState
  private case object Idle extends QueryState

  /** Waiting for a page. `rowsSeen` tells whether earlier pages of the same query had rows. */
  private final case class InProgress(purpose: Purpose, rowsSeen: Boolean, startTime: Long) extends QueryState

  /** Reading a page. `rowsSeen` tells whether this page or an earlier one had rows. */
  private final case class ReadingPage(resultSet: AsyncResultSet, purpose: Purpose, rowsSeen: Boolean)
      extends QueryState

  /** @param reason how we know that the event must be there */
  private final case class MissingSeqNr(deadline: Deadline, reason: String)

  private case object Poll
  private case object RetryMissingEvent

  private val MissingEventRetryInterval = 200.millis

  // How many partitions in a row may be missing when sequence numbers may have gaps
  private val MaxMissingPartitions = 5
}

/**
 * INTERNAL API: emits the rows of the messages table for one persistence id, ordered by sequence number.
 *
 * It walks through the partitions, see [[com.naturaltransformation.pekko.scylladb.journal.Partitions]] for how events
 * are spread over them.
 *
 * @param refreshInterval how often to look for new events. The stage completes at the end of the events if it is None.
 * @param needsAll whether all events up to `toSeqNr` are known to exist, and none of them may be left out. A recovery
 *                 needs that, but not the queries.
 */
private[scylladb] final class EventsByPersistenceIdStage(
  persistenceId: String,
  fromSeqNr: Long,
  toSeqNr: Long,
  max: Long,
  refreshInterval: Option[FiniteDuration],
  reader: EventsReader,
  partitionSize: Long,
  settings: QuerySettings,
  needsAll: Boolean = false
) extends GraphStage[SourceShape[Row]] {

  import EventsByPersistenceIdStage._

  private val out: Outlet[Row]         = Outlet("EventsByPersistenceId.out")
  override val shape: SourceShape[Row] = SourceShape(out)

  override def createLogic(inheritedAttributes: Attributes): GraphStageLogic =
    new TimerGraphStageLogicWithLogging(shape) with OutHandler {

      override protected def logSource: Class[?] = classOf[EventsByPersistenceIdStage]

      private def ec: ExecutionContext = materializer.executionContext

      private var expectedSeqNr                 = 0L // initialized when deletedTo is known
      private var partition                     = 0L // where the last event was, or where the first one is expected
      private var count                         = 0L // how many sequence numbers have been emitted
      private var missing: Option[MissingSeqNr] = None
      private var state: QueryState             = Idle

      setHandler(out, this)

      override def preStart(): Unit =
        onResult(reader.deletedTo(persistenceId)) { deletedTo =>
          // lowest possible seqNr is 1
          startFrom(math.max(deletedTo + 1, math.max(fromSeqNr, 1)))
          // Start polling here, so that a poll can't come before the first query.
          if (!reachedEnd)
            refreshInterval.foreach(interval => scheduleWithFixedDelay(Poll, Polling.initialDelay(interval), interval))
        }

      private def startFrom(sequenceNr: Long): Unit = {
        expectedSeqNr = sequenceNr
        partition = partitionNr(expectedSeqNr, partitionSize)
        if (reachedEnd) completeStage() else query(SamePartition)
      }

      override def onPull(): Unit = continue()

      override protected def onTimer(timerKey: Any): Unit = timerKey match {
        case Poll              => if (state == Idle && missing.isEmpty) query(SamePartition)
        case RetryMissingEvent => searchMissingEvent()
        case other             => throw new IllegalStateException("Unexpected timerKey: " + other)
      }

      private def query(purpose: Purpose): Unit = {
        val (pnr, to) = purpose match {
          case SamePartition        => (partition, toSeqNr)
          case NextPartition        => (partition + 1, toSeqNr)
          case SkippedPartition     => (partition + 2, toSeqNr)
          case MissingEvent(tryPnr) => (tryPnr, expectedSeqNr)
        }
        log.debug("[{}] Query {} from seqNr [{}] in partition [{}]", persistenceId, purpose, expectedSeqNr, pnr)
        state = InProgress(purpose, rowsSeen = false, System.nanoTime())
        onResult(reader.events(persistenceId, pnr, expectedSeqNr, to))(newPage)
      }

      private def newPage(page: AsyncResultSet): Unit = state match {
        case InProgress(purpose, rowsSeen, startTime) =>
          log.debug("[{}] Query took [{}] ms", persistenceId, (System.nanoTime() - startTime).nanos.toMillis)
          // A page without rows doesn't mean that there are none, see Pages.
          state = ReadingPage(page, purpose, rowsSeen || page.remaining() > 0)
          continue()
        case other => throw new IllegalStateException(s"New page when in unexpected state $other")
      }

      /** Goes on with the current page, until downstream has an event or a new query has been started. */
      @tailrec private def continue(): Unit = state match {
        case ReadingPage(page, purpose, rowsSeen) if isExhausted(page)     => queryFinished(purpose, rowsSeen)
        case ReadingPage(page, purpose, rowsSeen) if page.remaining() == 0 => fetchNextPage(page, purpose, rowsSeen)
        case ReadingPage(page, _, _) if isAvailable(out)                   =>
          val row        = page.one()
          val sequenceNr = row.getLong("sequence_nr")
          // An event with the same sequence number as the last one still belongs to it, see emit.
          if (sequenceNr >= expectedSeqNr && reachedEnd) completeStage()
          else if (sequenceNr > expectedSeqNr && settings.gapFreeSequenceNumbers)
            startMissingEventSearch(s"saw unexpected seqNr [$sequenceNr]")
          else {
            emit(row, sequenceNr)
            // Not for more events, but to be ahead of the next pull when this page or query is finished.
            continue()
          }
        case _ => // continue when a page arrives, or when downstream pulls
      }

      private def fetchNextPage(page: AsyncResultSet, purpose: Purpose, rowsSeen: Boolean): Unit = {
        log.debug("[{}] Fetch next page from seqNr [{}]", persistenceId, expectedSeqNr)
        state = InProgress(purpose, rowsSeen, System.nanoTime())
        onResult(page.fetchNextPage().asScala)(newPage)
      }

      private def emit(row: Row, sequenceNr: Long): Unit = {
        // There can be several events with the same sequence number, when two actors with the same persistence id were
        // running. Emit them all. The replay filter of Pekko decides what to do with them.
        // Another reason is a write that arrives long after it has failed, for example because a node of ScyllaDB was
        // hanging. The persistent actor has started again by then, and has used the sequence number for another event.
        // The replay filter must get both, or else it can't drop the wrong one. So count them as one event.
        if (sequenceNr >= expectedSeqNr) count += 1
        expectedSeqNr = sequenceNr + 1
        partition = row.getLong("partition_nr")
        push(out, row)
        if (missing.isDefined) {
          log.debug("[{}] Found missing seqNr [{}]", persistenceId, sequenceNr)
          missing = None
        }
      }

      private def queryFinished(purpose: Purpose, rowsSeen: Boolean): Unit = purpose match {
        case _ if reachedEnd                                                       => completeStage()
        case MissingEvent(_) if missing.isEmpty                                    => query(SamePartition) // it has been found
        case MissingEvent(pnr) if pnr == partitionNr(expectedSeqNr, partitionSize) =>
          // The event can also be in the partition after its own.
          query(MissingEvent(pnr + 1))
        case MissingEvent(_) =>
          state = Idle
          scheduleOnce(RetryMissingEvent, MissingEventRetryInterval)
        case _ if rowsSeen                              => query(NextPartition)
        case SamePartition                              => query(NextPartition)
        case NextPartition if mayHaveSkippedPartition() => query(SkippedPartition)
        case NextPartition | SkippedPartition           =>
          if (settings.gapFreeSequenceNumbers) noMoreEvents()
          else searchPartitionAfterGap(partition + 1, MaxMissingPartitions)
      }

      // A write that starts at the first sequence nr of partition `p + 1` and ends in `p + 2` leaves `p + 1` with no
      // rows at all. That is only possible when the next expected sequence nr is the first one of `p + 1`, so only
      // then is `p + 2` worth a query when `p + 1` turns out to be empty.
      private def mayHaveSkippedPartition(): Boolean =
        partitionNr(expectedSeqNr, partitionSize) == partition + 1 && (expectedSeqNr - 1) % partitionSize == 0

      private def noMoreEvents(): Unit =
        if (refreshInterval.isDefined) state = Idle
        else if (needsAll && settings.gapFreeSequenceNumbers)
          startMissingEventSearch(s"the events up to seqNr [$toSeqNr] must exist")
        else completeStage()

      /** Whole partitions can be missing, for example when old events have been removed by hand. */
      private def searchPartitionAfterGap(candidate: Long, remaining: Int): Unit =
        if (remaining == 0) noMoreEvents()
        else {
          state = InProgress(NextPartition, rowsSeen = false, System.nanoTime())
          onResult(reader.hasEvents(persistenceId, candidate)) { found =>
            if (found) {
              log.warning(
                "[{}] Gap found! Expected seqNr [{}], continuing in partition [{}]",
                persistenceId,
                expectedSeqNr,
                candidate
              )
              partition = candidate
              query(SamePartition)
            } else searchPartitionAfterGap(candidate + 1, remaining - 1)
          }
        }

      private def startMissingEventSearch(reason: String): Unit = {
        log.debug("[{}] Missing seqNr [{}], {}", persistenceId, expectedSeqNr, reason)
        missing = Some(MissingSeqNr(Deadline.now + settings.eventsByPersistenceIdEventTimeout, reason))
        // Forget about any other rows in this result set until we find the missing sequence nr
        searchMissingEvent()
      }

      private def searchMissingEvent(): Unit = missing match {
        case Some(MissingSeqNr(deadline, reason)) if deadline.isOverdue() =>
          failStage(
            new IllegalStateException(
              s"Sequence number [$expectedSeqNr] still missing after " +
                s"[${settings.eventsByPersistenceIdEventTimeout.toCoarsest}], " +
                s"$reason for persistenceId [$persistenceId]."
            )
          )
        case _ =>
          val inItsPartition = MissingEvent(partitionNr(expectedSeqNr, partitionSize))
          // A recovery has already replayed the events before it. Without this one the state would be wrong.
          if (needsAll) query(inItsPartition)
          else {
            state = InProgress(inItsPartition, rowsSeen = false, System.nanoTime())
            // It may have been deleted after this query had started.
            onResult(reader.deletedTo(persistenceId)) { deletedTo =>
              if (deletedTo < expectedSeqNr) query(inItsPartition)
              else {
                missing = None
                startFrom(deletedTo + 1)
              }
            }
          }
      }

      private def reachedEnd: Boolean = expectedSeqNr > toSeqNr || count >= max

      /** Handles the result in the stage, and fails the stage when the future fails. */
      private def onResult[T](future: Future[T])(handle: T => Unit): Unit = {
        val callback = getAsyncCallback[Try[T]] {
          case Success(result) => handle(result)
          case Failure(e)      => failStage(e)
        }
        future.onComplete(callback.invoke)(ec)
      }
    }
}
