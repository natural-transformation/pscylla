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

import java.net.URLEncoder
import java.nio.charset.StandardCharsets.UTF_8

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}

import com.naturaltransformation.pekko.scylladb.journal.TagWriter._
import com.naturaltransformation.pekko.scylladb.{FutureDone, PersistenceId, SequenceNr, Tag}

import org.apache.pekko.Done
import org.apache.pekko.actor.SupervisorStrategy.Escalate
import org.apache.pekko.actor._
import org.apache.pekko.event.LoggingAdapter
import org.apache.pekko.pattern.{ask, pipe}
import org.apache.pekko.util.Timeout

/** INTERNAL API */
private[scylladb] object TagWriters {

  def props(settings: TagWriterSettings, storage: TagStorage): Props = Props(new TagWriters(settings, storage))

  /** Where new events of a tag are announced, see `pubsub-notification`. */
  def pubsubTopic(tag: Tag): String = s"pekko-scylladb.tags.$tag"

  /**
   * Writes events to the tag_views table. All should be for the same persistenceId, and in order.
   *
   * Answered with `Done` when they have been written, or with `ActorNotRunning` when they have been dropped.
   *
   * @param checkActor whether to drop the events when the persistent actor is not running any more. Its next recovery
   *                   writes them. Reconciliation runs without persistent actors, so it doesn't want this check.
   * @param timeout how long to wait for the tag writers
   * @param awaitProgress whether to answer only when the progress has been saved too, see [[TagWriter.TagWrite]]
   */
  final case class WriteEvents(
    events: Seq[Serialized],
    checkActor: Boolean = true,
    timeout: Timeout = Timeout(10.seconds),
    awaitProgress: Boolean = false
  ) extends NoSerializationVerificationNeeded
  case object ActorNotRunning

  final case class FlushAllTagWriters(timeout: Timeout)
  case object AllFlushed

  final case class SetTagProgress(persistenceId: PersistenceId, tagProgresses: Map[Tag, TagProgress])
  case object TagProcessAck

  final case class PersistentActorStarting(persistenceId: PersistenceId, persistentActor: ActorRef)
  case object PersistentActorStartingAck

  /** Sent by the tag writers. The events will be found again by scanning, so don't save that they were written. */
  final case class TagWriteFailed(reason: Throwable)

  /** Sent by the tag writers. The events have been written, but the next recovery would not know that. */
  final case class ProgressNotSaved(persistenceId: PersistenceId)

  private case object WriteTagScanningTick
  private final case class WriteTagScanningCompleted(result: Try[Done], startTime: Long, size: Int)
  private final case class PersistentActorTerminated(persistenceId: PersistenceId, ref: ActorRef)
  private final case class TagWriterTerminated(tag: Tag)

  /** All tags of these events are in the tag_views table. */
  private final case class EventsWritten(events: Seq[Serialized]) extends NoSerializationVerificationNeeded

  /** A message for a tag writer that is being stopped. */
  private final case class PassivateBufferEntry(message: Any, timeout: Timeout, response: Promise[Any])
}

/**
 * INTERNAL API
 * Manages all the tag writers.
 */
private[scylladb] class TagWriters(settings: TagWriterSettings, storage: TagStorage)
    extends Actor
    with Timers
    with ActorLogging {

  import TagWriters._

  private implicit val ec: ExecutionContext = context.dispatcher

  // eager init and val because used from Future callbacks
  override val log: LoggingAdapter = super.log

  // Escalate to the journal so it can stop
  override def supervisorStrategy: SupervisorStrategy = OneForOneStrategy() { case _: Exception =>
    Escalate
  }

  private var tagActors = Map.empty[Tag, ActorRef]
  // When TagWriter is idle it starts passivation process. Incoming messages are buffered here.
  private var passivatingTagActors = Map.empty[Tag, Vector[PassivateBufferEntry]]
  // just used for local actor asks
  private implicit val timeout: Timeout = Timeout(10.seconds)

  private var toBeWrittenScanning: Map[PersistenceId, SequenceNr] = Map.empty
  private var pendingScanning: Map[PersistenceId, SequenceNr]     = Map.empty

  // The next recovery has to look at old events of these, because their progress could not be saved. It would use a
  // number twice if it didn't. So don't save a later position until then.
  private var withoutScanning: Set[PersistenceId] = Set.empty

  private var currentPersistentActors: Map[PersistenceId, ActorRef] = Map.empty

  // schedule as a single timer and trigger again once the writes are complete
  scheduleWriteTagScanningTick()

  override def receive: Receive = {
    case FlushAllTagWriters(flushTimeout) =>
      log.debug("Flushing all tag writers [{}]", tagActors.keySet)
      val flushes = tagActors.keySet.toList.map(askTagActor(_, Flush)(flushTimeout))
      Future.sequence(flushes).map(_ => AllFlushed).pipeTo(sender())

    case WriteEvents(events, checkActor, writeTimeout, awaitProgress) =>
      if (checkActor && !events.forall(event => currentPersistentActors.contains(event.persistenceId))) {
        log.warning(
          "received events but actor not active (dropping, will be resolved when actor restarts): [{}]",
          events.headOption.map(_.persistenceId)
        )
        sender() ! ActorNotRunning
      } else {
        // the order of the events is kept within each tag
        val byTag = events.flatMap(event => event.tags.toList.map(_ -> event)).groupMap(_._1)(_._2)
        Future
          .traverse(byTag.toList) { case (tag, tagged) =>
            askTagActor(tag, TagWrite(tagged, awaitProgress))(writeTimeout)
          }
          .map { answers =>
            if (answers.contains(ActorNotRunning)) ActorNotRunning
            else {
              self ! EventsWritten(events)
              Done
            }
          }
          .pipeTo(sender())
      }

    // Not earlier than this. A tag writer drops events when their persistent actor stops, and the next recovery must
    // find them.
    case EventsWritten(events) => updatePendingScanning(events)

    case WriteTagScanningTick => writeTagScanning()

    case WriteTagScanningCompleted(result, startTime, size) =>
      scheduleWriteTagScanningTick()
      result match {
        case Success(_) =>
          log.debug(
            "Update tag scanning of [{}] pids took [{}] ms",
            size,
            (System.nanoTime() - startTime).nanos.toMillis
          )
        case Failure(e) =>
          log.warning("Writing tag scanning failed. Reason {}", e)
          forgetScanning()
      }

    case TagWriteFailed(_) => forgetScanning()

    case ProgressNotSaved(pid) =>
      withoutScanning += pid
      // Later events may have been written before this was known.
      pendingScanning -= pid
      toBeWrittenScanning -= pid

    case PersistentActorStarting(pid, persistentActor) =>
      // the journal can be used without an actor, for example in tests
      if (persistentActor != context.system.deadLetters) watchPersistentActor(pid, persistentActor)
      sender() ! PersistentActorStartingAck

    case PersistentActorTerminated(pid, ref) => persistentActorTerminated(pid, ref)

    case SetTagProgress(pid, tagProgresses) => setTagProgress(pid, tagProgresses, sender())

    case PassivateTagWriter(tag) =>
      tagActors.get(tag) match {
        case Some(tagWriter) =>
          if (!passivatingTagActors.contains(tag))
            passivatingTagActors = passivatingTagActors.updated(tag, Vector.empty)
          log.debug("Tag writer {} for tag [{}] is passivating", tagWriter, tag)
          tagWriter ! StopTagWriter
        case None =>
          log.warning(
            "Unknown tag [{}] in passivate request from {}. Please raise an issue with debug logs.",
            tag,
            sender()
          )
      }

    case CancelPassivateTagWriter(tag) =>
      passivatingTagActors.get(tag).foreach { buffer =>
        passivatingTagActors = passivatingTagActors - tag
        log.debug("Tag writer {} for tag [{}] canceled passivation.", sender(), tag)
        sendPassivateBuffer(tag, buffer)
      }

    case TagWriterTerminated(tag) => tagWriterTerminated(tag)
  }

  private def watchPersistentActor(pid: PersistenceId, persistentActor: ActorRef): Unit = {
    currentPersistentActors.get(pid).filter(_ != persistentActor).foreach { previous =>
      log.warning(
        "Persistent actor starting for pid [{}]. Old ref hasn't terminated yet: [{}]. New ref[{}]. Persistent Actors with the same PersistenceId should not run concurrently",
        pid,
        previous,
        persistentActor
      )
    }
    currentPersistentActors += (pid -> persistentActor)
    log.debug("Watching pid [{}] actor [{}]", pid, persistentActor)
    // It is watched with another message when it had another persistence id before a restart.
    context.unwatch(persistentActor)
    context.watchWith(persistentActor, PersistentActorTerminated(pid, persistentActor))
  }

  private def persistentActorTerminated(pid: PersistenceId, ref: ActorRef): Unit =
    currentPersistentActors.get(pid) match {
      case Some(currentRef) if currentRef == ref =>
        log.debug("Persistent actor terminated [{}]. Informing TagWriter actors to drop state for pid: [{}]", ref, pid)
        tagActors.values.foreach(_ ! DropState(pid))
        currentPersistentActors -= pid
      case Some(currentRef) =>
        log.debug(
          "Persistent actor terminated. However new actor ref for pid has been added. [{}]. Terminated ref: [{}] current ref: [{}]",
          pid,
          ref,
          currentRef
        )
      case None =>
        log.warning(
          "Unknown persistent actor terminated. Were multiple actors with the same PersistenceId running concurrently? Check warnings logs for this PersistenceId: [{}]. Ref: [{}]",
          pid,
          ref
        )
    }

  private def setTagProgress(pid: PersistenceId, tagProgresses: Map[Tag, TagProgress], replyTo: ActorRef): Unit = {
    // We send an empty progress in case the tag actor has buffered events
    // and has never written any tag progress for this tag/pid
    val withoutProgress = (tagActors.keySet -- tagProgresses.keySet).map(_ -> TagProgress(pid, 0, 0))
    log.debug("Pid [{}] set tag progress [{}]. Tags to reset: [{}]", pid, tagProgresses, withoutProgress)
    pendingScanning -= pid
    withoutScanning -= pid
    val acks = (tagProgresses.toList ++ withoutProgress).map { case (tag, progress) =>
      askTagActor(tag, ResetPersistenceId(tag, progress))
    }
    // if this fails (all local actor asks) the recovery will timeout
    Future.sequence(acks).foreach(_ => replyTo ! TagProcessAck)
  }

  /** Remembers the highest sequence number of each persistence id. */
  private def updatePendingScanning(events: Seq[Serialized]): Unit =
    pendingScanning = events.foldLeft(pendingScanning) { (pending, event) =>
      if (withoutScanning(event.persistenceId)) pending
      else pending.updated(event.persistenceId, math.max(event.sequenceNr, pending.getOrElse(event.persistenceId, 0L)))
    }

  /** After a failure it is not known which events have been written. Then the next recovery has to look at more events. */
  private def forgetScanning(): Unit = {
    toBeWrittenScanning = Map.empty
    pendingScanning = Map.empty
  }

  private def writeTagScanning(): Unit = {
    val updates = toBeWrittenScanning.toVector
    // current pendingScanning will be written on next tick, if no write failures
    toBeWrittenScanning = pendingScanning
    // collect new until next tick
    pendingScanning = Map.empty

    if (updates.isEmpty) scheduleWriteTagScanningTick()
    else {
      log.debug("Update tag scanning of [{}] pids, among them [{}]", updates.size, updates.take(20))
      val startTime = System.nanoTime()
      // Execute 10 async statements at a time to not introduce too much load
      updates
        .grouped(10)
        .foldLeft(FutureDone) { (previous, group) =>
          previous.flatMap { _ =>
            Future.traverse(group) { case (pid, seqNr) => storage.writeScanning(pid, seqNr) }.map(_ => Done)
          }
        }
        .onComplete(result => self ! WriteTagScanningCompleted(result, startTime, updates.size))
    }
  }

  private def scheduleWriteTagScanningTick(): Unit =
    timers.startSingleTimer(WriteTagScanningTick, WriteTagScanningTick, settings.scanningFlushInterval)

  private def tagActor(tag: Tag): ActorRef =
    tagActors.getOrElse(
      tag, {
        val ref = context.watchWith(createTagWriter(tag), TagWriterTerminated(tag))
        tagActors += (tag -> ref)
        ref
      }
    )

  // protected for testing purposes
  protected def createTagWriter(tag: Tag): ActorRef =
    context.actorOf(
      TagWriter.props(settings, storage, tag, self).withDispatcher(context.props.dispatcher),
      // The prefix is for the empty tag, because an actor needs a name.
      name = "tag-" + URLEncoder.encode(tag, UTF_8)
    )

  private def askTagActor(tag: Tag, message: Any)(implicit timeout: Timeout): Future[Any] =
    passivatingTagActors.get(tag) match {
      case Some(buffer) =>
        val entry = PassivateBufferEntry(message, timeout, Promise[Any]())
        passivatingTagActors = passivatingTagActors.updated(tag, buffer :+ entry)
        entry.response.future
      case None =>
        tagActor(tag).ask(message)
    }

  private def tagWriterTerminated(tag: Tag): Unit = {
    val buffered = passivatingTagActors.get(tag)
    if (buffered.isEmpty)
      log.warning(
        "Tag writer {} for tag [{}] terminated without passivation. Please raise an issue with debug logs.",
        tagActors.get(tag),
        tag
      )
    tagActors -= tag
    passivatingTagActors -= tag
    buffered.filter(_.nonEmpty).foreach { buffer =>
      log.debug("Starting writer for tag [{}] again, because [{}] messages were buffered.", tag, buffer.size)
      sendPassivateBuffer(tag, buffer)
    }
  }

  private def sendPassivateBuffer(tag: Tag, buffer: Vector[PassivateBufferEntry]): Unit =
    buffer.foreach(entry => entry.response.completeWith(askTagActor(tag, entry.message)(entry.timeout)))
}
