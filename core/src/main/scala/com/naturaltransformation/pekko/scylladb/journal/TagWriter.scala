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

import java.util.UUID

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.{NonFatal, NoStackTrace}
import scala.util.Try

import com.naturaltransformation.pekko.scylladb.{formatOffset, PersistenceId, SequenceNr, Tag, TagPidSequenceNr}

import org.apache.pekko.Done
import org.apache.pekko.actor._
import org.apache.pekko.cluster.pubsub.{DistributedPubSub, DistributedPubSubMediator}
import org.apache.pekko.event.LoggingAdapter
import org.apache.pekko.pattern.pipe

/**
 * INTERNAL API
 *
 * Groups writes into un-logged batches for the same partition.
 *
 * For the read stage to work correctly events must be written in order for a given
 * persistence id for a given tag.
 *
 * Prevents any concurrent writes.
 *
 * Possible improvements:
 * - Optimize sorting given they are nearly sorted
 */
private[scylladb] object TagWriter {

  def props(settings: TagWriterSettings, storage: TagStorage, tag: Tag, parent: ActorRef): Props =
    Props(new TagWriter(settings, storage, tag, parent))

  /**
   * Returned to the sender when a tag write can not be buffered because `max-buffer-size` has been
   * reached. The write is not buffered and no tag pid sequence nrs are consumed by it, so the events
   * are picked up again by tag scanning when the persistent actor next recovers.
   */
  final class TagWriterBufferFullException(val tag: Tag, val bufferSize: Int, val maxBufferSize: Int)
      extends RuntimeException(
        s"Tag write for tag [$tag] rejected, buffer is full [$bufferSize >= $maxBufferSize]. " +
          "ScyllaDB is not keeping up with tagged writes."
      )
      with NoStackTrace

  /**
   * Write events of one persistence id. Answered with `Done` when they have been written, or with `ActorNotRunning`
   * when they have been dropped because the persistent actor has stopped.
   *
   * @param awaitProgress whether to answer only when the progress has been saved too. It is a failure if that isn't
   *                      possible.
   */
  final case class TagWrite(events: Seq[Serialized], awaitProgress: Boolean = false)
      extends NoSerializationVerificationNeeded

  /** Reset tag pid sequence numbers to the given [[TagProgress]] and discard any messages for its persistence id. */
  final case class ResetPersistenceId(tag: Tag, progress: TagProgress)
      extends NoSerializationVerificationNeeded
      with NotInfluenceReceiveTimeout

  /** Sent in response to a [[ResetPersistenceId]] */
  case object ResetPersistenceIdComplete

  /** Write everything that is buffered, regardless of size. Answered with FlushComplete when that is done. */
  case object Flush
  case object FlushComplete

  // The "passivate pattern" is used to avoid loosing messages between TagWriters (parent)
  // and TagWriter when the TagWriter is stopped due to inactivity.
  // When idle for longer than configured stopTagWriterWhenIdle the TagWriter sends `PassivateTagWriter` to parent,
  // which replies with `StopTagWriter` and starts buffering incoming messages for the tag.
  // The TagWriter stops when receiving StopTagWriter if it is still ok to passivate (no state, nothing in progress).
  // TagWriters (parent) sends buffered messages if any when the TagWriter has been terminated.
  final case class PassivateTagWriter(tag: Tag)
  final case class CancelPassivateTagWriter(tag: Tag)
  case object StopTagWriter

  /** Forget a persistence id, because its actor has stopped. */
  final case class DropState(persistenceId: PersistenceId) extends NotInfluenceReceiveTimeout

  /** What a batch contains of one persistence id. */
  private[journal] final case class PidProgress(
    seqNrFrom: SequenceNr,
    seqNrTo: SequenceNr,
    tagPidSequenceNr: TagPidSequenceNr,
    offset: UUID,
    written: Long
  )

  private case object InternalFlush
  private case object FlushKey
  private final case class TagWriteDone(summary: Map[PersistenceId, PidProgress])
  private final case class TagWriteFailed(reason: Throwable)

  /** Events should be ordered by sequence nr per pid. */
  private[journal] def summarize(batch: Vector[AwaitingWrite]): Map[PersistenceId, PidProgress] =
    batch.flatMap(_.events).foldLeft(Map.empty[PersistenceId, PidProgress]) {
      case (summary, NumberedEvent(event, tagPidSequenceNr, written)) =>
        val from = summary.get(event.persistenceId) match {
          case Some(previous) if event.sequenceNr <= previous.seqNrTo =>
            throw new IllegalStateException(
              s"Expected events to be ordered by seqNr. ${event.persistenceId} " +
                s"Events: ${batch.map(w => (w.persistenceId, w.events.head.event.sequenceNr, w.timeUuid))}"
            )
          case Some(previous) => previous.seqNrFrom
          case None           => event.sequenceNr
        }
        val progress = PidProgress(from, event.sequenceNr, tagPidSequenceNr, event.timeUuid, written)
        summary.updated(event.persistenceId, progress)
    }
}

/** INTERNAL API */
private[scylladb] final class TagWriter(settings: TagWriterSettings, storage: TagStorage, tag: Tag, parent: ActorRef)
    extends Actor
    with Timers
    with ActorLogging
    with NoSerializationVerificationNeeded {

  import TagWriter._
  import context.become

  private implicit val ec: ExecutionContext = context.dispatcher

  // eager init and val because used from Future callbacks
  override val log: LoggingAdapter = super.log

  private val pubsub: Option[ActorRef] = settings.pubsubNotification match {
    case interval: FiniteDuration =>
      Try(context.actorOf(PubSubThrottler.props(DistributedPubSub(context.system).mediator, interval))).toOption
    case _ => None
  }

  // The flush interval is 0 by default. Don't use that to try again, because the database may have a problem.
  private val minRetryDelay = 100.millis

  private val minDurationBetweenWarnings = 5.seconds
  private var nextBufferWarning          = Deadline.now
  private var nextBufferFullError        = Deadline.now

  override def preStart(): Unit = {
    log.debug("Running TagWriter for [{}] with settings {}", tag, settings)
    if (settings.stopTagWriterWhenIdle > Duration.Zero)
      context.setReceiveTimeout(settings.stopTagWriterWhenIdle)
  }

  override def receive: Receive = idle(Buffer.empty(settings.maxBatchSize), TagNumbers())

  private def idle(buffer: Buffer, numbers: TagNumbers): Receive = {
    case DropState(pid) =>
      log.debug("Dropping state for pid: {}", pid)
      answerDropped(buffer, pid)
      become(idle(buffer.remove(pid), numbers.remove(pid)))

    case InternalFlush =>
      log.debug("Flushing")
      if (buffer.nonEmpty) write(buffer, numbers)

    case Flush =>
      log.debug("External flush request from [{}], buffer size [{}].", sender(), buffer.size)
      if (buffer.nonEmpty) write(buffer, numbers, awaitingFlush = List(sender()))
      else sender() ! FlushComplete

    case TagWrite(events, awaitProgress) =>
      accept(events, buffer, numbers).foreach { case (newNumbers, numbered) =>
        flushIfRequired(buffer.add(AwaitingWrite(numbered, Some(sender()), awaitProgress)), newNumbers)
      }

    case done: TagWriteDone =>
      log.error("Received Done when in idle state. This is a bug. Please report with DEBUG logs: {}", done)

    case ResetPersistenceId(_, progress) =>
      log.debug("Resetting pid {}. TagProgress {}", progress.persistenceId, progress)
      answerDropped(buffer, progress.persistenceId)
      become(idle(buffer.remove(progress.persistenceId), numbers.reset(progress)))
      sender() ! ResetPersistenceIdComplete

    case _: ReceiveTimeout =>
      if (buffer.isEmpty && numbers.isEmpty) parent ! PassivateTagWriter(tag)

    case StopTagWriter =>
      if (buffer.isEmpty && numbers.isEmpty) context.stop(self)
      else parent ! CancelPassivateTagWriter(tag)
  }

  /** @param awaitingFlush who to tell when the whole buffer has been written */
  private def writeInProgress(
    buffer: Buffer,
    numbers: TagNumbers,
    awaitingFlush: List[ActorRef]
  ): Receive = {
    case DropState(pid) =>
      log.debug("Dropping state for pid: [{}]", pid)
      answerDropped(buffer, pid)
      become(writeInProgress(buffer.removeDuringWrite(pid), numbers.remove(pid), awaitingFlush))

    case InternalFlush =>
    // Ignore, we will check when the write is done

    case Flush =>
      log.debug("External flush while write in progress. Will flush after write complete")
      become(writeInProgress(buffer, numbers, sender() :: awaitingFlush))

    case TagWrite(events, awaitProgress) =>
      accept(events, buffer, numbers).foreach { case (newNumbers, numbered) =>
        warnIfBufferLarge(buffer)
        // buffer until current query is finished
        // Don't sort until the write has finished
        val newBuffer = buffer.addPending(AwaitingWrite(numbered, Some(sender()), awaitProgress))
        become(writeInProgress(newBuffer, newNumbers, awaitingFlush))
      }

    case TagWriteDone(summary) =>
      log.debug("Tag write done: {}", summary)
      // Not for a persistence id that has been dropped during the write. Its persistent actor may already run on another
      // node, which has saved newer progress. The next recovery finds the events that have been written here.
      buffer.nextBatch.groupBy(_.persistenceId).foreach { case (pid, writes) =>
        val progressSaved = saveProgress(pid, summary(pid))
        for (write <- writes; replyTo <- write.ack)
          if (write.awaitProgress) progressSaved.pipeTo(replyTo) else replyTo ! Done
      }
      val nextBuffer = buffer.writeComplete()
      if (awaitingFlush.nonEmpty && nextBuffer.nonEmpty) {
        log.debug("External flush request, flushing pending events")
        write(nextBuffer, numbers, awaitingFlush)
      } else {
        awaitingFlush.foreach(_ ! FlushComplete)
        flushIfRequired(nextBuffer, numbers)
      }
      pubsub.foreach(_ ! DistributedPubSubMediator.Publish(TagWriters.pubsubTopic(tag), tag))

    case TagWriteFailed(reason) =>
      log.warning(
        "Writing tags has failed. This means that any eventsByTag query will be out of date. " +
          "The write will be retried. Reason {}",
        reason
      )
      timers.startSingleTimer(FlushKey, InternalFlush, settings.flushInterval.max(minRetryDelay))
      parent ! TagWriters.TagWriteFailed(reason)
      awaitingFlush.foreach(_ ! Status.Failure(reason))
      become(idle(buffer.writeFailed(), numbers))

    case ResetPersistenceId(_, progress) =>
      log.debug("Resetting persistence id {}. TagProgress {}", progress.persistenceId, progress)
      answerDropped(buffer, progress.persistenceId)
      become(
        writeInProgress(buffer.removeDuringWrite(progress.persistenceId), numbers.reset(progress), awaitingFlush)
      )
      sender() ! ResetPersistenceIdComplete

    case _: ReceiveTimeout =>
    // not idle

    case StopTagWriter =>
      // not idle any more
      parent ! CancelPassivateTagWriter(tag)
  }

  /**
   * Gives numbers to the events. When they can't be written, this answers the sender and returns `None`. The events don't
   * get numbers then, because numbers must not have gaps.
   */
  private def accept(
    events: Seq[Serialized],
    buffer: Buffer,
    numbers: TagNumbers
  ): Option[(TagNumbers, Seq[NumberedEvent])] =
    if (bufferFull(buffer)) {
      rejectWrite(buffer, sender())
      None
    } else {
      val accepted = numbers.assign(events)
      if (accepted.isEmpty) rejectUsedSequenceNrs(events, sender())
      accepted
    }

  private def write(
    buffer: Buffer,
    numbers: TagNumbers,
    awaitingFlush: List[ActorRef] = Nil
  ): Unit = {
    val summary = summarize(buffer.nextBatch)
    log.debug("Starting tag write of {} events. Summary: {}", buffer.nextBatch.size, summary)
    storage
      .writeEvents(tag, buffer.nextBatch.flatMap(_.events))
      .map(_ => TagWriteDone(summary))
      .recover { case NonFatal(e) => TagWriteFailed(e) }
      .pipeTo(self)
    become(writeInProgress(buffer, numbers, awaitingFlush))
  }

  private def flushIfRequired(buffer: Buffer, numbers: TagNumbers): Unit =
    if (buffer.nonEmpty && (buffer.shouldWrite() || settings.flushInterval == Duration.Zero)) {
      write(buffer, numbers)
    } else {
      if (buffer.nonEmpty && !timers.isTimerActive(FlushKey))
        timers.startSingleTimer(FlushKey, InternalFlush, settings.flushInterval)
      become(idle(buffer, numbers))
    }

  // These writes do not block future writes. We don't read the tag progress again from ScyllaDB
  // until a restart has happened. This is best effort and expect recovery to replay any
  // events that aren't in the tag progress table
  private def saveProgress(pid: PersistenceId, progress: PidProgress): Future[Done] = {
    val row   = TagProgress(pid, progress.seqNrTo, progress.tagPidSequenceNr, progress.written)
    val saved = storage.writeProgress(tag, row, progress.offset)
    saved.failed.foreach { e =>
      log.warning(
        "Tag progress write has failed for pid: {} progress: {} offset: {}. " +
          "If this is the only ScyllaDB error things will continue to work but if this keeps happening it will " +
          s"mean slower recovery as tag_views will need to be repaired. Reason: $e",
        pid,
        progress,
        formatOffset(progress.offset)
      )
      parent ! TagWriters.TagWriteFailed(e)
      parent ! TagWriters.ProgressNotSaved(pid)
    }
    saved
  }

  /**
   * Answers the writes of a persistence id that are about to be dropped. Without this the journal would wait for them
   * until a timeout, and the next recovery of the persistence id waits for the journal.
   */
  private def answerDropped(buffer: Buffer, persistenceId: PersistenceId): Unit =
    (buffer.nextBatch ++ buffer.pending)
      .filter(_.persistenceId == persistenceId)
      .flatMap(_.ack)
      .foreach(_ ! TagWriters.ActorNotRunning)

  private def bufferFull(buffer: Buffer): Boolean =
    settings.maxBufferSize > 0 && buffer.size >= settings.maxBufferSize

  /**
   * Fails the sender's ask rather than dropping the write silently, so that the journal sees the
   * rejection straight away instead of waiting out `tag-write-timeout`. Nothing is buffered and no tag
   * pid sequence nrs are consumed, so the events are not lost: tag scanning picks them up when the
   * persistent actor next recovers.
   */
  private def rejectWrite(buffer: Buffer, replyTo: ActorRef): Unit = {
    if (nextBufferFullError.isOverdue()) {
      nextBufferFullError = Deadline.now + minDurationBetweenWarnings
      log.error(
        "Buffer for tagged events is full ({} >= {}) for tag [{}], rejecting writes. Is ScyllaDB responsive? " +
          "Are writes failing? Rejected events will be written by tag scanning when the persistent actor recovers.",
        buffer.size,
        settings.maxBufferSize,
        tag
      )
    }
    replyTo ! Status.Failure(new TagWriterBufferFullException(tag, buffer.size, settings.maxBufferSize))
  }

  /**
   * Two persistent actors with the same persistence id are running. That is a mistake of the application. The write fails,
   * so one of the two stops. The journal must go on for all others.
   */
  private def rejectUsedSequenceNrs(events: Seq[Serialized], replyTo: ActorRef): Unit = {
    val message =
      s"Events of [${events.head.persistenceId}] with tag [$tag] have sequence numbers that were used before " +
        s"[${events.map(_.sequenceNr).mkString(", ")}]. Are there two persistent actors with the same persistence id?"
    log.error(message)
    replyTo ! Status.Failure(new IllegalStateException(message))
  }

  private def warnIfBufferLarge(buffer: Buffer): Unit =
    if (buffer.size > 4 * settings.maxBatchSize && nextBufferWarning.isOverdue()) {
      nextBufferWarning = Deadline.now + minDurationBetweenWarnings
      log.warning(
        "Buffer for tagged events is getting too large ({}), is ScyllaDB responsive? Are writes failing? " +
          "If events are buffered for longer than the eventual-consistency-delay they won't be picked up by live queries. " +
          "The oldest event in the buffer is offset: {}",
        buffer.size,
        (buffer.nextBatch ++ buffer.pending).headOption.map(write => formatOffset(write.timeUuid))
      )
    }
}
