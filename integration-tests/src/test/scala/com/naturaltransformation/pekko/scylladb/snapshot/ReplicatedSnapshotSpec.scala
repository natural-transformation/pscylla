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

package com.naturaltransformation.pekko.scylladb.snapshot

import com.naturaltransformation.pekko.scylladb.ScyllaSpec
import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal

import org.apache.pekko.Done
import org.apache.pekko.actor.typed
import org.apache.pekko.actor.typed.Behavior
import org.apache.pekko.actor.typed.scaladsl.adapter._
import org.apache.pekko.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, ReplicatedEventSourcing}
import org.apache.pekko.persistence.typed.{ReplicaId, ReplicationId}
import org.apache.pekko.testkit.TestProbe

object ReplicatedSnapshotSpec {
  sealed trait Command
  final case class Add(item: String, replyTo: typed.ActorRef[Done]) extends Command
  final case class Get(replyTo: typed.ActorRef[List[String]])       extends Command

  private val replicas = Set("A", "B")

  /** The state is all items, in the order of their arrival. An item that arrives twice is there twice. */
  def replica(entityId: String, replicaId: String): Behavior[Command] =
    ReplicatedEventSourcing.commonJournalConfig(
      ReplicationId("list", entityId, ReplicaId(replicaId)),
      replicas.map(ReplicaId(_)),
      ScyllaReadJournal.Identifier
    ) { context =>
      EventSourcedBehavior[Command, String, List[String]](
        context.persistenceId,
        emptyState = Nil,
        commandHandler = (state, command) =>
          command match {
            case Add(item, replyTo) => Effect.persist(item).thenReply(replyTo)(_ => Done)
            case Get(replyTo)       => Effect.reply(replyTo)(state)
          },
        eventHandler = (state, item) => state :+ item
      ).snapshotWhen((_, _, _) => true)
    }
}

/**
 * Replicated Event Sourcing saves metadata along with a snapshot. It tells which events of the other replicas are part of
 * the snapshot. Without it a replica would apply them a second time.
 */
class ReplicatedSnapshotSpec extends ScyllaSpec with SnapshotRows {
  import ReplicatedSnapshotSpec._

  private val probe = TestProbe()

  private def startReplica(entityId: String, replicaId: String): typed.ActorRef[Command] =
    system.spawnAnonymous(replica(entityId, replicaId))

  private def add(replica: typed.ActorRef[Command], item: String): Unit = {
    replica ! Add(item, probe.ref.toTyped[Done])
    probe.expectMsg(Done)
  }

  private def itemsOf(replica: typed.ActorRef[Command]): List[String] = {
    replica ! Get(probe.ref.toTyped[List[String]])
    probe.expectMsgType[List[String]]
  }

  "A replica that recovers from a snapshot" must {

    "not apply events of other replicas again" in {
      val entityId = newPid()
      val a        = startReplica(entityId, "A")
      val b        = startReplica(entityId, "B")
      add(a, "a1")
      eventually(itemsOf(b) shouldBe List("a1"))
      add(b, "b1")

      val pidOfB = ReplicationId("list", entityId, ReplicaId("B")).persistenceId.id
      eventually(snapshotsOf(pidOfB).keySet should contain(2L))
      stop(b.toClassic)

      val restarted = startReplica(entityId, "B")
      itemsOf(restarted) shouldBe List("a1", "b1")
      // When this one arrives, the replica has also seen everything before it.
      add(a, "a2")
      eventually(itemsOf(restarted) should contain("a2"))
      itemsOf(restarted) shouldBe List("a1", "b1", "a2")
    }
  }
}
