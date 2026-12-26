/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file was part of the Apache Pekko project, which was derived from Akka.
 * It has been changed for ScyllaDB by the pscylla project, which is
 * not affiliated with the Apache Software Foundation.
 */

/*
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pscylla.query

import java.util.UUID

import scala.annotation.tailrec
import scala.concurrent.Future
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}

import com.datastax.oss.driver.api.core.cql.AsyncResultSet
import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pscylla._
import com.naturaltransformation.pscylla.journal.{TagWriters, TimeBucket}
import com.naturaltransformation.pscylla.session.Pages.isExhausted
import com.naturaltransformation.pscylla.util.TimeUuids

import org.apache.pekko.cluster.pubsub.{DistributedPubSub, DistributedPubSubMediator}
import org.apache.pekko.stream.stage._
import org.apache.pekko.stream.{Attributes, Outlet, SourceShape}

/** INTERNAL API */
private[pscylla] object EventsByTagStage {

  /**
   * Where a query starts.
   *
   * @param usingOffset whether the offset was given by the user. Otherwise all events are wanted, and the first event of
   *                    every persistence id must have number 1.
   * @param positions what is known about persistence ids that have events after the offset
   */
  final case class Start(offset: UUID, usingOffset: Boolean, positions: Map[PersistenceId, TagPosition])

  private sealed trait QueryState
  private case object Idle extends QueryState

  /** Waiting for a page. It is not used if `discard` is set, because a search for missing events comes first. */
  private final case class InProgress(discard: Boolean)      extends QueryState
  private final case class ReadingPage(page: AsyncResultSet) extends QueryState

  /** Delivering the events of a search. */
  private final case class Delivering(events: List[TagViewRow]) extends QueryState

  private case object Poll
  private case object OneOffPoll

  /** Events are announced one by one, and each one is only visible after the eventual consistency delay. */
  private final case class TagNotification(slot: Long)
  private case object Cleanup
  private case object BackTrack
}

/**
 * INTERNAL API: walks the tag_views table.
 *
 * For current queries:
 * Moves to the next timebucket when there are no more events. If
 * the current time bucket is today then the query ends when it is exhausted.
 *
 * For live queries:
 * Plays all events up to this current time bucket. Scheduling a timer to poll for more.
 *
 * @param endOffset where a current query ends. Live queries don't have it.
 * @param refreshInterval how often a live query looks for new events. Current queries don't have it.
 */
private[pscylla] final class EventsByTagStage(
  tag: Tag,
  start: EventsByTagStage.Start,
  endOffset: Option[UUID],
  refreshInterval: Option[FiniteDuration],
  reader: TagViewReader,
  settings: EventsByTagSettings,
  querySettings: QuerySettings
) extends GraphStage[SourceShape[TagViewRow]] {
  import EventsByTagStage._

  private val out: Outlet[TagViewRow]         = Outlet("EventsByTag.out")
  override val shape: SourceShape[TagViewRow] = SourceShape(out)

  override def createLogic(inheritedAttributes: Attributes): GraphStageLogic =
    new TimerGraphStageLogicWithLogging(shape) with OutHandler {

      override protected def logSource: Class[?] = classOf[EventsByTagStage]

      private var state: QueryState = Idle

      // Every row up to here has been read. Delayed events may appear before it, see backTrack.
      private var fromOffset = start.offset
      // upper limit for next query. Always kept at least the eventual consistency in the past
      private var toOffset                            = currentToOffset()
      private var known                               = KnownPositions(start.positions, now())
      private var search: Option[MissingEventsSearch] = None
      private val planner                             = new SearchPlanner(start, settings)

      // Only for queries that resume in the past. See checkFirstNumber.
      private var firstInBucket: Option[Map[PersistenceId, TagPosition]] = None

      // Events have been announced when a query was in progress. That one may have read the database before they came.
      private var announced = false

      private var backTrackInProgress = false
      private var nextLongBackTrack   = settings.backtrack.longInterval.map(Deadline.now + _)

      setHandler(out, this)

      override def preStart(): Unit = {
        log.debug(
          "[{}] EventsByTag query starting with EC delay {} from [{}] to [{}]",
          tag,
          settings.eventualConsistency.toCoarsest,
          formatOffset(fromOffset),
          endOffset.map(formatOffset)
        )
        if (settings.pubsubNotification.isFinite) subscribeToNotifications()
        query()
        refreshInterval.foreach(interval => scheduleWithFixedDelay(Poll, Polling.initialDelay(interval), interval))
        settings.cleanUpPersistenceIds.foreach(interval => scheduleWithFixedDelay(Cleanup, interval, interval))
        settings.backtrack.interval.foreach(interval => scheduleWithFixedDelay(BackTrack, interval, interval))
      }

      override def onPull(): Unit = deliver()

      override protected def onTimer(timerKey: Any): Unit = timerKey match {
        case Poll | OneOffPoll | TagNotification(_) =>
          if (state == Idle) search.fold(query())(continueSearch)
          else announced = announced || timerKey.isInstanceOf[TagNotification]
        case Cleanup =>
          settings.cleanUpPersistenceIds.foreach { age =>
            val remaining = known.withoutOlderThan(age, now(), query = Uuids.unixTimestamp(fromOffset))
            // With short retention a forgotten id can occur again in this bucket. Its old first number
            // was already delivered, so scan from the new offset if the query encounters it again.
            if (age.toMillis < settings.bucketSize.durationMillis && remaining.entries.size < known.entries.size)
              firstInBucket = None
            known = remaining
          }
        case BackTrack => backTrack()
        case other     => throw new IllegalStateException("Unexpected timerKey: " + other)
      }

      // ---- the query ----

      private def currentBucket: TimeBucket = TimeBucket(fromOffset, settings.bucketSize)

      private def currentToOffset(): UUID = {
        val delayed = now() - settings.eventualConsistency.toMillis
        // A current query must wait until the eventual consistency delay has passed its end.
        endOffset.filter(Uuids.unixTimestamp(_) <= delayed).getOrElse(Uuids.endOf(delayed))
      }

      private def query(): Unit = {
        announced = false
        toOffset = currentToOffset()
        verbose(s"Query $currentBucket from ${formatOffset(fromOffset)} to ${formatOffset(toOffset)}")
        readPage(reader.events(tag, currentBucket, fromOffset, toOffset))
      }

      private def readPage(page: Future[AsyncResultSet]): Unit =
        readForQuery(page)(result => state = ReadingPage(result))

      private def readForQuery[T](request: Future[T])(use: T => Unit): Unit = {
        state = InProgress(discard = false)
        onResult(request) {
          case Success(result) =>
            state match {
              case InProgress(discard) if discard => search.foreach(continueSearch)
              case _                              =>
                use(result)
                deliver()
            }
          case Failure(e) =>
            log.warning("[{}] Query failed: {}", tag, e.getMessage)
            failStage(e)
        }
      }

      /** Goes on with the current page, until downstream has an event or a new query has been started. */
      @tailrec private def deliver(): Unit = state match {
        case ReadingPage(page) if isExhausted(page) => queryFinished()
        case ReadingPage(page) if isAvailable(out)  =>
          if (page.remaining() == 0) readPage(reader.nextPage(tag, page))
          else {
            val event = TagViewRow(page.one())
            search match {
              case Some(current) => lookAt(current, event)
              case None          => handle(event)
            }
            deliver()
          }
        case Delivering(event :: rest) if isAvailable(out) =>
          push(out, event)
          state = Delivering(rest)
          deliver()
        case Delivering(Nil) =>
          state = Idle
          query()
        case _ => // continue when a page arrives, or when downstream pulls
      }

      private def handle(event: TagViewRow): Unit =
        known.get(event.persistenceId) match {
          case Some(last) if event.tagPidSequenceNr == last.tagPidSequenceNr + 1 => emit(event)
          case Some(last) if event.tagPidSequenceNr <= last.tagPidSequenceNr     =>
            log.warning(
              "[{}] Duplicate sequence number. Expected sequence nr: {}. This will be dropped: {}",
              tag,
              last.tagPidSequenceNr + 1,
              event
            )
            fromOffset = event.offset
          case Some(last) =>
            log.info("[{}] Missing event. Expected sequence nr: {}, actual: {}", tag, last.tagPidSequenceNr + 1, event)
            startSearch(planner.before(event, Some(last), query = fromOffset))
          case None if event.tagPidSequenceNr == 1                                                          => emit(event)
          case None if start.usingOffset && currentBucket.inPast && settings.offsetScanning > Duration.Zero =>
            checkFirstNumber(event)
          case None if planner.mayBeFirst(currentBucket, known) => emit(event)
          case None                                             =>
            // This could either be that the events are before the offset, that the metadata has been dropped or that
            // they are delayed.
            log.debug("[{}] First event of persistence id doesn't have number 1. Looking for others. {}", tag, event)
            startSearch(planner.before(event, last = None, query = fromOffset))
        }

      /**
       * When a persistence id moves to a node whose clock is behind, number 8 can have a lower offset than number 7.
       * If a query resumes at number 6 and accepts 8 as its first event, it drops 7 as a duplicate. TagEvents looks up
       * the first numbers for the current bucket. For a query far behind, only look them up when needed, once per
       * bucket, without waiting for new events.
       */
      private def checkFirstNumber(event: TagViewRow): Unit = firstInBucket match {
        case None =>
          val reading = state
          readForQuery(reader.firstPositions(tag, fromOffset, Uuids.endOf(currentBucket.next().key - 1))) { positions =>
            firstInBucket = Some(positions)
            state = reading
            checkFirstNumber(event)
          }
        case Some(positions) =>
          positions.get(event.persistenceId) match {
            case Some(first) if first.tagPidSequenceNr < event.tagPidSequenceNr =>
              val previous = TagPosition(first.tagPidSequenceNr - 1, event.offset)
              startSearch(planner.before(event, Some(previous), query = fromOffset))
            case _ => emit(event)
          }
      }

      private def emit(event: TagViewRow): Unit = {
        verbose(s"Emitting $event")
        fromOffset = event.offset
        known = known.updated(event.persistenceId, TagPosition(event.tagPidSequenceNr, event.offset), now())
        push(out, event)
      }

      private def queryFinished(): Unit = {
        state = Idle
        search match {
          case Some(current)                                                   => searchFinishedBucket(current)
          case None if currentBucket.inPast && !currentBucket.within(toOffset) =>
            firstInBucket = None
            fromOffset = Uuids.startOf(currentBucket.next().key)
            log.debug("[{}] Moving to next bucket: {}", tag, currentBucket)
            query()
          case None if endOffset.contains(toOffset) =>
            log.debug("[{}] Current query finished and has passed the eventual consistency delay, ending.", tag)
            completeStage()
          case None if refreshInterval.isEmpty => scheduleOnce(OneOffPoll, settings.eventualConsistency)
          case None if announced               => query()
          case None                            => // wait for the next poll
        }
      }

      // ---- search for missing events ----

      /** Check the number of missing events first, because a search keeps all numbers in memory. */
      private def unlessTooMany(missing: Long)(continue: => Unit): Unit =
        if (missing > settings.maxMissingToSearch)
          failStage(new RuntimeException(s"$missing missing tagged events for tag [$tag]. Failing without search"))
        else continue

      private def startSearch(plan: SearchPlanner.Plan): Unit =
        unlessTooMany(plan.missing) {
          search = Some(plan.search())
          state match {
            // let the current query finish and then look for missing
            case _: InProgress => state = InProgress(discard = true)
            case _             => search.foreach(continueSearch)
          }
        }

      private def continueSearch(current: MissingEventsSearch): Unit = {
        log.debug("[{}] Executing query to look for missing events: {}", tag, current)
        readPage(reader.events(tag, current.bucket, current.from, current.to))
      }

      private def lookAt(current: MissingEventsSearch, event: TagViewRow): Unit =
        unlessTooMany(current.missingAfter(event)) {
          val next = current.lookAt(event)
          search = Some(next)
          if (next.isComplete) searchFinished(next)
        }

      private def searchFinishedBucket(current: MissingEventsSearch): Unit =
        current.previousBucket match {
          case Some(previous) =>
            log.debug("[{}] Missing could be in previous bucket. Querying right away.", tag)
            search = Some(previous)
            continueSearch(previous)
          case None =>
            val next = current.afterBothBuckets
            search = Some(next)
            next.outcome match {
              case Some(MissingEventsSearch.Finished) =>
                searchFinished(next)
                deliver()
              case Some(MissingEventsSearch.Failed) =>
                failStage(new MissingTaggedEventException(tag, next.required, next.from, next.to))
              case None => waitForMissingEvents(next.deadline.timeLeft)
            }
        }

      private def waitForMissingEvents(timeLeft: FiniteDuration): Unit = {
        log.debug("[{}] Still looking for missing events. Duration left for search: {}", tag, timeLeft.toCoarsest)
        // the new persistence-id scan time is typically much smaller than the refresh interval
        // so do not wait for the next refresh to look again
        if (timeLeft < querySettings.refreshInterval) scheduleOnce(OneOffPoll, timeLeft.max(1.milli))
        // a current query doesn't have a poll schedule one
        else if (refreshInterval.isEmpty) scheduleOnce(OneOffPoll, querySettings.refreshInterval)
      }

      private def searchFinished(finished: MissingEventsSearch): Unit = {
        if (finished.required.nonEmpty)
          log.warning(
            "[{}] Going on without events that have not been found. They may have expired, or they were deleted: {}",
            tag,
            finished.required.view.mapValues(numbers => s"${numbers.min} to ${numbers.max}").toMap
          )
        // Set the positions to those after the events that are found. This is important
        // if another back track happens before all the events are delivered
        known = known.updated(finished.positions, now())
        fromOffset = finished.continueFrom
        planner.searchFinished(finished)
        search = None
        state = Delivering(finished.result)
        log.debug("[{}] Search over. Events ready for delivery: {}", tag, finished.found.size)
      }

      // ---- events that were written with a delay ----

      /**
       * Finds events that were written after the query had passed their offset. This looks for the last event of each
       * persistence id up to the current offset. If that is after the last one that is known then it has been missed.
       */
      private def backTrack(): Unit =
        if (!backTrackInProgress) {
          backTrackInProgress = true
          val fromMillis            = Uuids.unixTimestamp(fromOffset)
          val startOfPreviousBucket = currentBucket.previous(1).key
          val startMillis           =
            if (nextLongBackTrack.exists(_.isOverdue())) {
              nextLongBackTrack = settings.backtrack.longInterval.map(Deadline.now + _)
              settings.backtrack.longPeriodMillis(fromMillis, startOfPreviousBucket)
            } else settings.backtrack.periodMillis(fromMillis, startOfPreviousBucket)
          // don't scan from before the query fromOffset
          val from = TimeUuids.max(Uuids.startOf(startMillis), start.offset)
          onResult(reader.lastPositions(tag, from, to = fromOffset)) { result =>
            backTrackInProgress = false
            result match {
              case Success(positions) => searchDelayed(positions, from)
              case Failure(e)         => log.warning("[{}] Backtrack failed, this will retried. {}", tag, e)
            }
          }
        }

      private def searchDelayed(positions: Map[PersistenceId, TagPosition], scannedFrom: UUID): Unit = {
        val delayed = known.notSeen(positions)
        if (delayed.nonEmpty && search.isEmpty) {
          log.debug("[{}] The following persistence ids have delayed events: {}. Searching for them.", tag, delayed)
          val waiting = state match {
            case Delivering(events) => events
            case _                  => Nil
          }
          startSearch(planner.delayed(delayed, known, waiting, scannedFrom, query = fromOffset))
        }
      }

      // ---- helpers ----

      /** Asks the journals of all nodes to tell when they have written events of the tag. Only works in a cluster. */
      private def subscribeToNotifications(): Unit =
        Try {
          val self = getStageActor {
            // Only useful when the event is visible before the next regular poll. Don't poll more often than every 10 ms.
            case (_, `tag`) if settings.eventualConsistency < querySettings.refreshInterval =>
              scheduleOnce(TagNotification(now() / 10), settings.eventualConsistency.max(1.milli))
            case _ =>
          }
          DistributedPubSub(materializer.system).mediator
            .tell(DistributedPubSubMediator.Subscribe(TagWriters.pubsubTopic(tag), self.ref), self.ref)
        }

      private def now(): Long = System.currentTimeMillis()

      // this is per row so put behind a flag. Per query logging is on at debug without this flag
      private def verbose(message: => String): Unit =
        if (settings.verboseDebug && log.isDebugEnabled) log.debug("[{}] {}", tag, message)

      private def onResult[T](future: Future[T])(handle: Try[T] => Unit): Unit =
        future.onComplete(getAsyncCallback[Try[T]](handle).invoke)(materializer.executionContext)
    }
}
