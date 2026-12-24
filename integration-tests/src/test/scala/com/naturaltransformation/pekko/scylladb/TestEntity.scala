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

import org.apache.pekko.actor.{ ActorLogging, ActorRef, Props }
import org.apache.pekko.persistence._
import org.apache.pekko.persistence.journal.Tagged

/** A persistent actor that remembers all events. Wrap events in `Tagged` to give them tags. */
object TestEntity {

  def props(pid: String, recovery: Recovery = Recovery()): Props = Props(new TestEntity(pid, recovery))

  sealed trait Command

  /** Persists the events one by one. Answered with [[Persisted]] after the last one. */
  final case class Persist(events: Seq[Any]) extends Command

  /** Persists the events in one atomic write. Answered with [[Persisted]]. */
  final case class PersistAll(events: Seq[Any]) extends Command

  /** Persists the events without waiting. The journal gets many at once. Answered with [[Persisted]]. */
  final case class PersistAsync(events: Seq[Any]) extends Command
  case object Persisted

  /** Answered with `DeleteMessagesSuccess` or `DeleteMessagesFailure`. */
  final case class DeleteTo(sequenceNr: Long) extends Command

  /** Answered with `SaveSnapshotSuccess` or `SaveSnapshotFailure`. */
  case object TakeSnapshot extends Command

  /** Answered with `DeleteSnapshotsSuccess` or `DeleteSnapshotsFailure`. */
  final case class DeleteSnapshots(criteria: SnapshotSelectionCriteria) extends Command

  /** Answered with [[State]]. */
  case object GetState extends Command

  /**
   * @param events all events, without their tags. Those that are part of a snapshot are included.
   * @param replayed how many of them were not part of a snapshot
   */
  final case class State(events: List[Any], replayed: Int, lastSequenceNr: Long)

  final case class Snapshot(events: List[Any])
}

class TestEntity(override val persistenceId: String, override val recovery: Recovery)
    extends PersistentActor
    with ActorLogging {
  import TestEntity._

  private var events = Vector.empty[Any]
  private var replayed = 0

  private def untagged(event: Any): Any = event match {
    case Tagged(payload, _) => payload
    case payload            => payload
  }

  override def receiveRecover: Receive = {
    case SnapshotOffer(_, Snapshot(saved)) => events = saved.toVector
    case RecoveryCompleted                 =>
    case event                             =>
      events :+= untagged(event)
      replayed += 1
  }

  override def receiveCommand: Receive = receiveCommandFrom(None)

  /** @param requester who gets the answer of the snapshot store or the journal */
  private def receiveCommandFrom(requester: Option[ActorRef]): Receive = {
    case Persist(Nil)              => sender() ! Persisted
    case Persist(event +: rest)    =>
      persist(event) { persisted =>
        events :+= untagged(persisted)
        self.forward(Persist(rest))
      }
    case PersistAll(newEvents) =>
      persistAll(newEvents)(persisted => events :+= untagged(persisted))
      defer(Persisted)(sender() ! _)
    case PersistAsync(newEvents) =>
      newEvents.foreach(persistAsync(_)(persisted => events :+= untagged(persisted)))
      deferAsync(Persisted)(sender() ! _)
    case DeleteTo(sequenceNr) =>
      context.become(receiveCommandFrom(Some(sender())))
      deleteMessages(sequenceNr)
    case TakeSnapshot =>
      context.become(receiveCommandFrom(Some(sender())))
      saveSnapshot(Snapshot(events.toList))
    case DeleteSnapshots(criteria) =>
      context.become(receiveCommandFrom(Some(sender())))
      deleteSnapshots(criteria)
    case GetState => sender() ! State(events.toList, replayed, lastSequenceNr)
    case answer @ (_: DeleteMessagesSuccess | _: DeleteMessagesFailure | _: SaveSnapshotSuccess |
        _: SaveSnapshotFailure | _: DeleteSnapshotsSuccess | _: DeleteSnapshotsFailure) =>
      requester.foreach(_ ! answer)
  }

  override protected def onPersistFailure(cause: Throwable, event: Any, seqNr: Long): Unit =
    log.info("Failed to persist [{}] with sequence number [{}]: {}", event, seqNr, cause)
}
