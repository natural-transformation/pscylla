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

package com.naturaltransformation.pekko.scylladb.journal

import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal

import org.apache.pekko.actor.testkit.typed.scaladsl.TestProbe
import org.apache.pekko.actor.typed.scaladsl.adapter._
import org.apache.pekko.actor.typed.{ActorRef, ActorSystem, Behavior}
import org.apache.pekko.persistence.typed._
import org.apache.pekko.persistence.typed.scaladsl._

object TypedPersistenceSpec {

  sealed trait Command

  /** Persists all amounts in one atomic write. */
  final case class Deposit(amounts: List[Int], replyTo: ActorRef[Account]) extends Command
  final case class GetAccount(replyTo: ActorRef[Account])                  extends Command
  case object Stop                                                         extends Command

  final case class Deposited(amount: Int)

  /** Remembers every amount. So it shows when an event is missing, or when there is one too many. */
  final case class Account(amounts: Vector[Int]) {
    def +(event: Deposited): Account = Account(amounts :+ event.amount)
  }

  def account(id: PersistenceId): EventSourcedBehavior[Command, Deposited, Account] =
    EventSourcedBehavior[Command, Deposited, Account](
      id,
      Account(Vector.empty),
      (state, command) =>
        command match {
          case Deposit(amounts, replyTo) => Effect.persist(amounts.map(Deposited(_))).thenReply(replyTo)(identity)
          case GetAccount(replyTo)       => Effect.reply(replyTo)(state)
          case Stop                      => Effect.stop()
        },
      _ + _
    )

  /** An account with a copy in several places. All of them can be changed at the same time. */
  def replicated(id: String, replica: ReplicaId, all: Set[ReplicaId]): Behavior[Command] =
    ReplicatedEventSourcing.commonJournalConfig(
      ReplicationId("account", id, replica),
      all,
      ScyllaReadJournal.Identifier
    )(context => account(context.persistenceId))

  /** Stores a text instead of the event. */
  class TextAdapter extends EventAdapter[Deposited, String] {
    override def toJournal(event: Deposited): String                              = event.amount.toString
    override def manifest(event: Deposited): String                               = if (event.amount < 0) "debt" else "money"
    override def fromJournal(text: String, manifest: String): EventSeq[Deposited] = manifest match {
      case "money" => EventSeq.single(Deposited(text.toInt))
      case "debt"  => EventSeq.many(Deposited(text.toInt), Deposited(0))
    }
  }
}

class TypedPersistenceSpec extends JournalSuite("""
      pekko.persistence.scylladb.journal {
        target-partition-size = 4
        replay-batch-size = 5
      }
    """) {
  import TypedPersistenceSpec._

  private implicit lazy val typedSystem: ActorSystem[Nothing] = system.toTyped

  private lazy val accounts = TestProbe[Account]()

  private def deposit(entity: ActorRef[Command], amounts: Int*): Account = {
    entity ! Deposit(amounts.toList, accounts.ref)
    accounts.expectMessageType[Account](30.seconds)
  }

  private def accountOf(entity: ActorRef[Command]): Account = {
    entity ! GetAccount(accounts.ref)
    accounts.expectMessageType[Account](30.seconds)
  }

  private def stop(entity: ActorRef[Command]): Unit = {
    entity ! Stop
    accounts.expectTerminated(entity, 30.seconds)
  }

  /** What an actor with this behavior knows when it has started. */
  private def recovered(behavior: Behavior[Command]): Vector[Int] = {
    val entity = system.spawnAnonymous(behavior)
    val state  = accountOf(entity)
    stop(entity)
    state.amounts
  }

  private def newId(): PersistenceId = PersistenceId("Account", newPid())

  "An EventSourcedBehavior" must {

    "recover from its events" in {
      val id    = newId()
      val first = system.spawnAnonymous(account(id))
      deposit(first, 1)
      deposit(first, 2, 3, 4)
      deposit(first, 5) shouldBe Account(Vector(1, 2, 3, 4, 5))
      stop(first)

      val second = system.spawnAnonymous(account(id))
      deposit(second, 6, 7) shouldBe Account(Vector(1, 2, 3, 4, 5, 6, 7))
      stop(second)
      recovered(account(id)) shouldBe (1 to 7)
    }

    "take snapshots, and delete what is older than the ones to keep" in {
      val id        = newId()
      val answers   = TestProbe[String]()
      val retention = RetentionCriteria.snapshotEvery(numberOfEvents = 5, keepNSnapshots = 2)
      val behavior  = account(id).withRetention(retention.withDeleteEventsOnSnapshot).receiveSignal {
        case (_, DeleteEventsCompleted(to))       => answers.ref ! s"deleted events to $to"
        case (_, _: DeleteSnapshotsCompleted)     => answers.ref ! "deleted snapshots"
        case (_, DeleteEventsFailed(_, cause))    => answers.ref ! s"failed to delete events: $cause"
        case (_, DeleteSnapshotsFailed(_, cause)) => answers.ref ! s"failed to delete snapshots: $cause"
        case (_, SnapshotFailed(_, cause))        => answers.ref ! s"failed to save a snapshot: $cause"
      }

      val entity = system.spawnAnonymous(behavior)
      (1 to 15).foreach(amount => deposit(entity, amount))
      // Wait for the end of the first round. Pekko skips the second one if the first one is still running.
      answers.expectMessage(30.seconds, "deleted events to 5")
      answers.expectMessage(30.seconds, "deleted snapshots")
      (16 to 23).foreach(amount => deposit(entity, amount))
      answers.expectMessage(30.seconds, "deleted events to 10")
      answers.expectMessage(30.seconds, "deleted snapshots")
      stop(entity)

      rowsOf(id.id).map(_.getLong("sequence_nr")) shouldBe (11 to 23)
      // The one at 10 is still useful, because all events after it are there.
      snapshotsOf(id) shouldBe List(10, 15, 20)
      recovered(behavior) shouldBe (1 to 23)
    }

    "tag its events" in {
      val id       = newId()
      val tag      = newTag()
      val behavior = account(id).withTagger(event => if (event.amount % 2 == 0) Set(tag) else Set.empty)
      val entity   = system.spawnAnonymous(behavior)
      deposit(entity, 1, 2, 3, 4)
      deposit(entity, 5)
      deposit(entity, 6)
      stop(entity)
      eventually(currentEventsOfTag(tag) shouldBe List(Deposited(2), Deposited(4), Deposited(6)))
      recovered(behavior) shouldBe (1 to 6)
    }

    "store events in another format with an adapter" in {
      val id       = newId()
      val behavior = account(id).eventAdapter(new TextAdapter)
      val entity   = system.spawnAnonymous(behavior)
      deposit(entity, 10, -5)
      stop(entity)
      rowsOf(id.id).map(_.getInt("ser_id")).distinct shouldBe List(CassandraPlugin.StringSerializerId)
      rowsOf(id.id).map(_.getString("event_manifest")) shouldBe List("money", "debt")
      recovered(behavior) shouldBe Vector(10, -5, 0)
    }
  }

  "Replicated event sourcing" must {

    "bring the events of every replica to all others, with their metadata" in {
      val id       = newPid()
      val replicas = List("east", "west").map(ReplicaId(_))
      val running  = replicas.map(replica => system.spawnAnonymous(replicated(id, replica, replicas.toSet)))
      deposit(running(0), 1, 2, 3, 4, 5)
      deposit(running(1), 10)
      deposit(running(1), 20)
      // The order can be different, but every event is there once.
      running.foreach { entity =>
        eventually(accountOf(entity).amounts should contain theSameElementsAs Vector(1, 2, 3, 4, 5, 10, 20))
      }
      running.foreach(stop)

      // Where an event comes from is in its metadata. Without it a replica can't tell which events it already has.
      val rows = replicas.flatMap(replica => rowsOf(ReplicationId("account", id, replica).persistenceId.id))
      rows should have size 14
      rows.filter(_.isNull("meta")) shouldBe empty
      replicas.foreach { replica =>
        recovered(replicated(id, replica, replicas.toSet)) should contain theSameElementsAs
          Vector(1, 2, 3, 4, 5, 10, 20)
      }
    }
  }

  private def snapshotsOf(id: PersistenceId): List[Long] =
    cql(s"SELECT sequence_nr FROM ${keyspace}_s.snapshots WHERE persistence_id = ?", id.id)
      .map(_.getLong("sequence_nr"))
      .sorted
}
