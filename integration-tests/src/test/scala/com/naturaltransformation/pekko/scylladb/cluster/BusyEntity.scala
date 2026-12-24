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

package com.naturaltransformation.pekko.scylladb.cluster

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import org.apache.pekko.actor.{ActorLogging, ActorRef, ActorSystem, Props}
import org.apache.pekko.pattern.{BackoffOpts, BackoffSupervisor}
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.{PersistentActor, RecoveryCompleted}

/**
 * A persistent actor that persists one event after the other, until `finish` is called.
 *
 * It stops when the journal fails, like every persistent actor. Then its supervisor starts it again. After the recovery
 * it goes on with a new event. No event is ever persisted twice, so duplicates in the journal can be recognized.
 */
final class BusyEntity(val pid: String, tag: String)(implicit system: ActorSystem) {
  import BusyEntity._

  private val created = new AtomicInteger
  private val stored  = new ConcurrentLinkedQueue[String]
  private val failed  = new ConcurrentLinkedQueue[Throwable]

  /** Runs as long as the persistent actor is used. */
  val supervisor: ActorRef = system.actorOf(
    BackoffSupervisor.props(
      BackoffOpts
        .onStop(Props(new Entity), childName = pid, minBackoff = 100.millis, maxBackoff = 1.second, 0.2)
        .withFinalStopMessage(_ == Finish)
    )
  )

  /** The events that have been stored for sure, because the journal has acknowledged them. */
  def acknowledged: List[String] = stored.asScala.toList

  /** Why the persistent actor had to start again. */
  def failures: List[Throwable] = failed.asScala.toList

  /** Stops when the event that is just being written has been stored. Then the supervisor stops too. */
  def finish(): Unit = supervisor ! Finish

  private class Entity extends PersistentActor with ActorLogging {
    import context.dispatcher

    override def persistenceId: String = pid

    override def receiveRecover: Receive = {
      case RecoveryCompleted => persistNext()
      case _                 => // only the number of the next event matters, and that is not in the journal
    }

    override def receiveCommand: Receive = {
      case Next   => persistNext()
      case Finish => context.stop(self)
    }

    private def persistNext(): Unit =
      persist(Tagged(s"$pid-event-${created.incrementAndGet()}", Set(tag))) { persisted =>
        stored.add(persisted.payload.toString)
        context.system.scheduler.scheduleOnce(PauseBetweenEvents, self, Next)
      }

    override protected def onPersistFailure(cause: Throwable, event: Any, seqNr: Long): Unit = failedWith(cause)

    override protected def onRecoveryFailure(cause: Throwable, event: Option[Any]): Unit = failedWith(cause)

    private def failedWith(cause: Throwable): Unit = {
      log.info("[{}] starts again, because of {}", pid, cause)
      failed.add(cause)
    }
  }
}

object BusyEntity {
  private val PauseBetweenEvents = 10.millis
  private case object Next
  private case object Finish
}
