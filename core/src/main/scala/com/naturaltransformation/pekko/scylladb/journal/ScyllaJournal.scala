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

import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

import com.datastax.oss.driver.api.core.uuid.Uuids
import com.typesafe.config.Config

import com.naturaltransformation.pekko.scylladb.journal.TagWriters.WriteEvents
import com.naturaltransformation.pekko.scylladb.query.PersistenceIdEvents
import com.naturaltransformation.pekko.scylladb.{FutureDone, FutureUnit, PluginContext}

import org.apache.pekko.Done
import org.apache.pekko.actor.SupervisorStrategy.Stop
import org.apache.pekko.actor._
import org.apache.pekko.event.{Logging, LoggingAdapter}
import org.apache.pekko.pattern.ask
import org.apache.pekko.persistence.journal.AsyncWriteJournal
import org.apache.pekko.persistence.{AtomicWrite, PersistentRepr}
import org.apache.pekko.stream.Materializer
import org.apache.pekko.util.Timeout

/** INTERNAL API */
private[scylladb] object ScyllaJournal {
  private case object Init
  private final case class WriteFinished(persistenceId: String, write: Future[Done])
      extends NoSerializationVerificationNeeded
  private final case class DeleteFinished(persistenceId: String) extends NoSerializationVerificationNeeded
}

/**
 * INTERNAL API: the journal plugin.
 *
 * This actor only keeps track of what is in progress. The work is done by [[EventWriter]], [[EventDeletion]],
 * [[SequenceNrs]], [[TagWriters]] and [[TagRecovery]].
 */
private[scylladb] final class ScyllaJournal(cfg: Config, cfgPath: String)
    extends AsyncWriteJournal
    with NoSerializationVerificationNeeded {
  import ScyllaJournal._
  import context.system

  private implicit val ec: ExecutionContext       = context.dispatcher
  private implicit val materializer: Materializer = Materializer.matFromSystem(system)
  private val log: LoggingAdapter                 = Logging(system, classOf[ScyllaJournal])

  // shared config is one level above the journal specific
  private val plugin = new PluginContext(system, cfgPath.stripSuffix(".journal"))
  import plugin.{session, settings, statements}
  private val journalSettings = settings.journalSettings
  private val tagSettings     = settings.eventsByTagSettings

  private val serialization = new EventSerialization(
    system,
    tagSettings.bucketSize,
    async = settings.querySettings.deserializationParallelism > 1
  )

  private val sequenceNrs = new SequenceNrs(session, statements, journalSettings, journalSettings.readProfile)
  private val writer      = new EventWriter(session, statements, journalSettings)
  private val deletion    = new EventDeletion(session, statements, journalSettings, sequenceNrs, log)
  private val events      = new PersistenceIdEvents(session, statements, settings, journalSettings.readProfile)

  private val tagTables =
    new TagTables(system, session, statements, tagSettings, journalSettings.writeProfile, journalSettings.readProfile)
  private val tagWriters: Option[ActorRef] =
    Option.when(tagSettings.eventsByTagEnabled) {
      context.actorOf(
        TagWriters.props(tagSettings.tagWriterSettings, tagTables).withDispatcher(context.props.dispatcher),
        "tagWriters"
      )
    }
  private val tagRecovery: Option[TagRecovery] =
    tagWriters.map(new TagRecovery(system, tagTables, events, serialization, _))

  // readHighestSequence must be performed after pending write for a persistenceId
  // when the persistent actor is restarted.
  private var writesInProgress = Map.empty[String, Future[Done]]

  private val deletes = new DeleteQueue(delete, persistenceId => self ! DeleteFinished(persistenceId))

  private def delete(persistenceId: String, toSequenceNr: Long, limit: () => Long): Future[Unit] = {
    // A delete of all events includes those that are still being written. The others have been acknowledged before.
    val written =
      if (toSequenceNr == Long.MaxValue) writesInProgress.getOrElse(persistenceId, FutureDone) else FutureDone
    written.flatMap(_ => deletion.deleteTo(persistenceId, toSequenceNr, limit))
  }

  // For TagWriters/TagWriter children
  override def supervisorStrategy: SupervisorStrategy = OneForOneStrategy() { case e: Exception =>
    log.error(e, "ScyllaDB Journal has experienced an unexpected error and requires an ActorSystem restart.")
    JournalStatus(system).markStopped(plugin.configPath)
    if (journalSettings.coordinatedShutdownOnError)
      CoordinatedShutdown(system).run(ScyllaJournalUnexpectedError)
    context.stop(self)
    Stop
  }

  override def preStart(): Unit =
    // eager initialization, but not from constructor
    self ! Init

  override def receivePluginInternal: Receive = {
    case Init =>
      // try initialize early, to be prepared for first real request
      writer.initialize()
      sequenceNrs.initialize()
      deletion.initialize()
      events.initialize()
      if (tagSettings.eventsByTagEnabled) tagTables.initialize()

    case WriteFinished(persistenceId, write) =>
      if (writesInProgress.get(persistenceId).contains(write)) writesInProgress -= persistenceId

    case DeleteFinished(persistenceId) =>
      deletes.finished(persistenceId)
  }

  /**
   * We must NOT catch serialization exceptions here because rejections will cause holes in the sequence number series
   * and we use the sequence numbers to detect missing (delayed) events in the eventByTag query.
   *
   * All messages have the same persistenceId.
   */
  override def asyncWriteMessages(messages: Seq[AtomicWrite]): Future[Seq[Try[Unit]]] = {
    deletes.beforeWrite(messages.head.persistenceId, messages.head.lowestSequenceNr)
    // The time of an event decides about its position in queries. So assign it here, where the order is known.
    val withTimes = messages.map(_.payload.map(event => event -> Uuids.timeBased()))
    val result    = for {
      writes <- Future.traverse(withTimes) { write =>
                  Future
                    .traverse(write) { case (event, uuid) => serialization.serialize(event, uuid) }
                    .map(SerializedAtomicWrite(_))
                }
      _ <- writer.write(writes)
      _ <- writeTags(writes.flatMap(_.events))
    } yield Nil

    trackWrite(messages.head.persistenceId, result)
    result
  }

  // The tag writer keeps retrying but will drop writes for a persistent actor when it restarts
  // due to this failing
  private def writeTags(events: Seq[Serialized]): Future[Any] = {
    implicit val timeout: Timeout = Timeout(tagSettings.tagWriteTimeout)
    tagWriters.fold[Future[Any]](FutureDone)(_ ? WriteEvents(events, timeout = timeout))
  }

  private def trackWrite(persistenceId: String, write: Future[Any]): Unit = {
    val finished = write.map(_ => Done).recover { case _ => Done }
    writesInProgress = writesInProgress.updated(persistenceId, finished)
    finished.foreach(_ => self ! WriteFinished(persistenceId, finished))
  }

  /** This is only called when a persistent actor starts. Its events are replayed after this, if it wants any. */
  override def asyncReadHighestSequenceNr(persistenceId: String, fromSequenceNr: Long): Future[Long] = {
    // read it here, because the callbacks run outside of the actor
    val persistentActor = sender()
    // The previous incarnation may have deleted events that this one replays. Pekko asks for them in several batches, and
    // the first one must not have events that the next ones don't find any more.
    val deleted = deletes.finishedAfter(persistenceId, fromSequenceNr)
    val last    = for {
      _       <- writesInProgress.getOrElse(persistenceId, FutureDone)
      _       <- deleted
      highest <- sequenceNrs.highest(persistenceId, fromSequenceNr)
    } yield highest
    // Not in a callback, because recoveries have to run in the order of the requests.
    val recovered = tagRecovery.fold(FutureDone)(_.recover(persistenceId, persistentActor, last))
    for {
      _       <- recovered
      highest <- last
    } yield {
      log.debug("[{}] Highest sequence number from [{}] is [{}]", persistenceId, fromSequenceNr, highest)
      highest
    }
  }

  override def asyncReplayMessages(persistenceId: String, fromSequenceNr: Long, toSequenceNr: Long, max: Long)(
    replayCallback: PersistentRepr => Unit
  ): Future[Unit] = {
    log.debug("[{}] asyncReplayMessages from [{}] to [{}]", persistenceId, fromSequenceNr, toSequenceNr)
    events
      .replay(persistenceId, fromSequenceNr, toSequenceNr, max)(serialization.persistentRepr)
      .runForeach(replayCallback)
      .flatMap(_ => FutureUnit)
  }

  override def asyncDeleteMessagesTo(persistenceId: String, toSequenceNr: Long): Future[Unit] =
    deletes.enqueue(persistenceId, toSequenceNr)
}
