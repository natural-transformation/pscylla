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

package com.naturaltransformation.pekko.scylladb.journal

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}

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

  // Events of different time buckets can't be written together. So a group of events can need as many writes, one after
  // the other, and other persistence ids can use the same tag.
  private val writeTimeout = Timeout(1.minute)

  // Wait until this many events have been written before reading more. That limits how much the tag writers buffer.
  private val eventsAtATime = 1000

  /**
   * Prepares the tag writers for a persistent actor that starts, and repairs its missing tag writes.
   *
   * This must be done before the actor persists events, also when it doesn't replay any. Otherwise new events are
   * numbered from 1 again, and queries drop them as duplicates.
   *
   * The circuit breaker of the journal gives up after 10 seconds (`call-timeout`). When a repair needs longer, the actor
   * stops, and its next recovery goes on from the saved position.
   *
   * @param highest the highest sequence number that has been used, or 0 for a new persistence id
   */
  def recover(persistenceId: PersistenceId, persistentActor: ActorRef, highest: SequenceNr): Future[Done] =
    for {
      _ <- tagWriters ? PersistentActorStarting(persistenceId, persistentActor)
      // the journal can be used without an actor, for example by the typed EventWriter
      hasActor = persistentActor != system.deadLetters
      _       <- if (highest == 0) setTagProgress(persistenceId, Map.empty) else repair(persistenceId, highest, hasActor)
    } yield Done

  private def repair(persistenceId: PersistenceId, highest: SequenceNr, hasActor: Boolean): Future[Done] =
    for {
      progress  <- resetTagWriters(persistenceId)
      scannedTo <- tables.readScanning(persistenceId)
      _         <- writeMissing(persistenceId, progress, scannedTo.getOrElse(1L), highest, checkActor = hasActor)
    } yield Done

  /** Writes all events that are missing. The persistent actor must not be running. */
  def rebuild(persistenceId: PersistenceId): Future[Done] =
    for {
      progress <- resetTagWriters(persistenceId)
      _        <- writeMissing(persistenceId, progress, from = 1L, to = Long.MaxValue, checkActor = false)
    } yield Done

  /** Lets the tag writers continue where the last event in the database ended. */
  private def resetTagWriters(persistenceId: PersistenceId): Future[Map[Tag, TagProgress]] =
    for {
      progress <- tables.readProgress(persistenceId)
      _        <- setTagProgress(persistenceId, progress)
    } yield progress

  private def setTagProgress(persistenceId: PersistenceId, progress: Map[Tag, TagProgress]): Future[Done] =
    (tagWriters ? SetTagProgress(persistenceId, progress)).map(_ => Done)

  private def writeMissing(
    persistenceId: PersistenceId,
    progress: Map[Tag, TagProgress],
    from: SequenceNr,
    to: SequenceNr,
    checkActor: Boolean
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
        .mapAsync(1) { group =>
          val missing = group.flatMap(withMissingTags(progress, _))
          if (group.size < eventsAtATime) write(persistenceId, missing, checkActor)
          else
            for {
              // The next recovery doesn't look at these events again. It must know from the progress how many there are,
              // otherwise new events get the same numbers.
              _ <- write(persistenceId, missing, checkActor, awaitProgress = true)
              // Save how far we are, so that the next recovery can go on from here if this one takes too long.
              _ <- tables.writeScanning(persistenceId, group.last.sequenceNr)
            } yield Done
        }
        .runWith(Sink.ignore)
    }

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
    if (missing.isEmpty) FutureDone
    else {
      log.debug("[{}] Writing [{}] events that are missing in tag_views", persistenceId, missing.size)
      tagWriters.ask(WriteEvents(missing, checkActor, writeTimeout, awaitProgress))(writeTimeout).flatMap {
        case ActorNotRunning =>
          Future.failed(new IllegalStateException(s"Persistent actor [$persistenceId] stopped during recovery"))
        case _ => FutureDone
      }
    }
}
