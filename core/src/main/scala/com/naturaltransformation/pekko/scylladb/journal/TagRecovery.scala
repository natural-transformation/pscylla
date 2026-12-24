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

import java.util.concurrent.ConcurrentHashMap

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.control.NoStackTrace

import com.datastax.oss.driver.api.core.uuid.Uuids

import com.naturaltransformation.pekko.scylladb.journal.TagWriters._
import com.naturaltransformation.pekko.scylladb.query.PersistenceIdEvents
import com.naturaltransformation.pekko.scylladb.{FutureDone, PersistenceId, SequenceNr, Tag}

import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.event.Logging
import org.apache.pekko.pattern.ask
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.{Flow, Sink}
import org.apache.pekko.util.Timeout
import org.apache.pekko.{Done, NotUsed}

/** INTERNAL API */
private[scylladb] object TagRecovery {

  /**
   * Keeps only the last one of several events with the same sequence number.
   *
   * The others are writes that have failed for the persistent actor, but arrived later. The replay filter of Pekko drops
   * them during a recovery, so they must not become events of a tag either. And the tag writers can't handle two events
   * with the same sequence number. The journal would stop.
   */
  val lastOfSameSequenceNr: Flow[Serialized, Serialized, NotUsed] =
    Flow[Serialized]
      .statefulMap(() => Option.empty[Serialized])(
        { case (previous, event) => (Some(event), previous.filter(_.sequenceNr != event.sequenceNr)) },
        last => Some(last)
      )
      .collect { case Some(event) => event }

  /** Splits the events without changing their order, so that no part has events of more than `max` time buckets. */
  def byTimeBuckets(events: Seq[Serialized], max: Int): Seq[Seq[Serialized]] = {
    val buckets = events.map(_.timeBucket)
    // How many times the time bucket has changed before each event
    val changes = buckets.zip(buckets.drop(1)).scanLeft(0) { case (count, (one, next)) =>
      if (one == next) count else count + 1
    }
    events.zip(changes).groupMap(_._2 / max)(_._1).toVector.sortBy(_._1).map(_._2)
  }

  /** Nobody waits for the recovery any more. */
  private final class ActorStoppedException(persistenceId: PersistenceId)
      extends RuntimeException(s"Persistent actor [$persistenceId] stopped during recovery")
      with NoStackTrace

  /** Without the progress, events would get numbers that have been used. */
  private final class HiddenProgressException(persistenceId: PersistenceId, tags: Set[Tag])
      extends RuntimeException(
        s"The progress of [$persistenceId] can't be saved for the tags [${tags.mkString(", ")}]. Has it been deleted with a " +
          "timestamp in the future?"
      )
}

/**
 * INTERNAL API: finds the events that are missing in the tag_views table, and writes them.
 *
 * Events are written to the messages table first. When a node stops before the tag write is done, the next recovery
 * of the persistence id repairs it.
 */
private[scylladb] final class TagRecovery(
  system: ActorSystem,
  tables: TagTables,
  events: PersistenceIdEvents,
  serialization: EventSerialization,
  tagWriters: ActorRef
)(implicit ec: ExecutionContext) {

  private val log                                 = Logging(system, classOf[TagRecovery])
  private implicit val materializer: Materializer = Materializer.matFromSystem(system)

  // used for local asks
  private implicit val timeout: Timeout = Timeout(10.seconds)

  // A tag writer does one write after the other, and many persistence ids can use the same tag.
  private val writeTimeout = Timeout(1.minute)

  // Wait until this many events have been written before reading more. That limits how much the tag writers buffer.
  private val eventsAtATime = 1000

  // Every time bucket needs a write of its own. Other persistent actors that use the same tag have to wait for them, but
  // they stop after `tag-write-timeout`. So don't let a tag writer have more than this many of them at the same time.
  private val timeBucketsAtATime = 10

  // The first row of a tag that has to win against a delete gets the next time that is a multiple of this. So recoveries that
  // follow each other quickly use the same one, also on different nodes. With the current time, a row that arrives late
  // could replace the progress of a later recovery.
  private val startInterval = 10.seconds.toMillis

  // Every attempt uses a later time. So this is enough when the clock of the node that has deleted is 3 minutes ahead.
  private val maxAttemptsToStart = 20

  // The last recovery of each persistence id, until it has ended.
  private val running = new ConcurrentHashMap[PersistenceId, Future[Done]]

  /**
   * Prepares the tag writers for a persistent actor that starts, and repairs its missing tag writes.
   *
   * This must be done before the actor persists events, also when it doesn't replay any. Otherwise new events are
   * numbered from 1 again, and queries drop them as duplicates.
   *
   * A persistent actor gives up after `recovery-event-timeout` (30 seconds). When a repair needs longer, the next recovery
   * goes on from the saved position.
   *
   * This has to be called in the order in which the persistent actors start, and `highest` can still be on its way then.
   * Otherwise the recovery of an actor that has stopped could run after the one of its successor, when its answer is slow.
   *
   * @param highest the highest sequence number that has been used, or 0 for a new persistence id
   */
  def recover(persistenceId: PersistenceId, persistentActor: ActorRef, highest: Future[SequenceNr]): Future[Done] = {
    // Nothing stops a recovery when its persistent actor stops. Two of them at the same time would write the same events
    // with different numbers. So wait for the last one. It ends soon, because its next write is refused.
    val started = System.currentTimeMillis()
    val ended   = Promise[Done]()
    val last    = Option(running.put(persistenceId, ended.future)).getOrElse(FutureDone)
    val result  = last.flatMap(_ => highest).flatMap(start(persistenceId, persistentActor, _, started)).recover {
      // This is not a failure of the database, so the circuit breaker of the journal must not count it.
      case _: TagRecovery.ActorStoppedException => Done
    }
    result.onComplete { _ =>
      running.remove(persistenceId, ended.future)
      ended.success(Done)
    }
    result
  }

  private def start(
    persistenceId: PersistenceId,
    persistentActor: ActorRef,
    highest: SequenceNr,
    started: Long
  ): Future[Done] =
    for {
      _ <- tagWriters ? PersistentActorStarting(persistenceId, persistentActor)
      // the journal can be used without an actor, for example by the typed EventWriter
      hasActor = persistentActor != system.deadLetters
      _       <- if (highest == 0) setTagProgress(persistenceId, Map.empty)
           else repair(persistenceId, highest, hasActor, started)
    } yield Done

  private def repair(
    persistenceId: PersistenceId,
    highest: SequenceNr,
    hasActor: Boolean,
    started: Long
  ): Future[Done] =
    for {
      // Read the position first. It is saved after the progress. So the progress that is read here includes everything up to
      // the position, also when the node that had the persistence id before is just saving both.
      scannedTo <- tables.readScanning(persistenceId)
      progress  <- resetTagWriters(persistenceId, highest)
      _         <- writeMissing(persistenceId, progress, scannedTo.getOrElse(1L), highest, checkActor = hasActor, started)
    } yield Done

  /** Writes all events that are missing. The persistent actor must not be running. */
  def rebuild(persistenceId: PersistenceId): Future[Done] = {
    val started = System.currentTimeMillis()
    for {
      progress <- resetTagWriters(persistenceId, highest = Long.MaxValue)
      _        <- writeMissing(persistenceId, progress, from = 1L, to = Long.MaxValue, checkActor = false, started)
    } yield Done
  }

  /** Lets the tag writers continue where the last event in the database ended. */
  private def resetTagWriters(persistenceId: PersistenceId, highest: SequenceNr): Future[Map[Tag, TagProgress]] =
    for {
      progress <- readProgress(persistenceId, highest)
      _        <- setTagProgress(persistenceId, progress)
    } yield progress

  private def readProgress(persistenceId: PersistenceId, highest: SequenceNr): Future[Map[Tag, TagProgress]] =
    tables.readProgress(persistenceId).map { saved =>
      // When ScyllaDB has lost the last events, but not the progress, the persistent actor uses their sequence numbers
      // again. The tag writers must accept these. The numbers within the tag go on, so that queries don't drop them.
      saved.map { case (tag, last) => tag -> last.copy(sequenceNr = last.sequenceNr.min(highest)) }
    }

  private def setTagProgress(persistenceId: PersistenceId, progress: Map[Tag, TagProgress]): Future[Done] =
    (tagWriters ? SetTagProgress(persistenceId, progress)).map(_ => Done)

  private def writeMissing(
    persistenceId: PersistenceId,
    progress: Map[Tag, TagProgress],
    from: SequenceNr,
    to: SequenceNr,
    checkActor: Boolean,
    started: Long
  ): Future[Done] =
    if (from > to) FutureDone
    else {
      log.debug(
        "[{}] Looking for missing tag writes from [{}] to [{}]. Progress [{}]",
        persistenceId,
        from,
        to,
        progress
      )
      events
        .current(persistenceId, from, to)(row => Future.successful(serialization.raw(row)))
        .via(TagRecovery.lastOfSameSequenceNr)
        .grouped(eventsAtATime)
        .foldAsync(progress) { (known, group) =>
          val isLast = group.size < eventsAtATime
          val first  = firstEvents(group.flatMap(withMissingTags(known, _))) -- known.keySet
          for {
            progress <- if (first.isEmpty) Future.successful(known) else startTags(persistenceId, first, to, started)
            // The next recovery doesn't look at these events again. It must know from the progress how many there are,
            // otherwise new events get the same numbers.
            missing = group.flatMap(withMissingTags(progress, _))
            _      <- write(persistenceId, missing, checkActor, awaitProgress = !isLast)
            // Save how far we are, so that the next recovery can go on from here if this one takes too long.
            _ <- if (isLast) FutureDone else tables.writeScanning(persistenceId, group.last.sequenceNr)
          } yield progress
        }
        .runWith(Sink.ignore)
    }

  /**
   * Makes sure that the progress of all tags can be read, before their first event is written. Tags without progress get a
   * row with number 0.
   *
   * Progress has the time of its event, and somebody can have deleted the progress of a tag since then, to have all events
   * written again for example. After that ScyllaDB hides everything with an earlier timestamp. Nobody would notice. The next
   * recovery would start after these events, without knowing how many there are, and use their numbers again.
   *
   * @param first the first event of each tag without progress
   * @param started when this recovery was requested
   * @return the progress of all tags
   */
  private def startTags(
    persistenceId: PersistenceId,
    first: Map[Tag, Serialized],
    highest: SequenceNr,
    started: Long,
    attempt: Int = 0
  ): Future[Map[Tag, TagProgress]] = {
    def timestamp(event: Serialized): Long =
      // Just before the first event. So all nodes use the same one, and it can't replace progress when it arrives late.
      if (attempt == 0) Uuids.unixTimestamp(event.timeUuid) * 1000 - 1
      // The progress has been deleted. The clock of that node can be ahead, so try a later time after each attempt.
      else (started / startInterval + attempt) * startInterval * 1000

    for {
      _ <- Future.traverse(first.toList) { case (tag, event) =>
             tables.writeProgress(tag, TagProgress(persistenceId, 0, 0, timestamp(event)), event.timeUuid)
           }
      saved    <- readProgress(persistenceId, highest)
      hidden    = first -- saved.keySet
      progress <- if (hidden.isEmpty) setTagProgress(persistenceId, saved).map(_ => saved)
                  else if (attempt == maxAttemptsToStart)
                    Future.failed(new TagRecovery.HiddenProgressException(persistenceId, hidden.keySet))
                  else startTags(persistenceId, hidden, highest, started, attempt + 1)
    } yield progress
  }

  /** The first event of each tag. */
  private def firstEvents(events: Seq[Serialized]): Map[Tag, Serialized] =
    events.reverseIterator.flatMap(event => event.tags.map(_ -> event)).toMap

  /** The event with only those tags that it has not been written for. None if there are no such tags. */
  private def withMissingTags(progress: Map[Tag, TagProgress], event: Serialized): Option[Serialized] = {
    val missing = event.tags.filter(tag => progress.get(tag).forall(event.sequenceNr > _.sequenceNr))
    Option.when(missing.nonEmpty)(event.copy(tags = missing))
  }

  private def write(
    persistenceId: PersistenceId,
    missing: Seq[Serialized],
    checkActor: Boolean,
    awaitProgress: Boolean = false
  ): Future[Done] =
    TagRecovery.byTimeBuckets(missing, timeBucketsAtATime).foldLeft(FutureDone) { (previous, events) =>
      previous.flatMap { _ =>
        log.debug("[{}] Writing [{}] events that are missing in tag_views", persistenceId, events.size)
        tagWriters.ask(WriteEvents(events, checkActor, writeTimeout, awaitProgress))(writeTimeout).flatMap {
          case ActorNotRunning => Future.failed(new TagRecovery.ActorStoppedException(persistenceId))
          case _               => FutureDone
        }
      }
    }
}
