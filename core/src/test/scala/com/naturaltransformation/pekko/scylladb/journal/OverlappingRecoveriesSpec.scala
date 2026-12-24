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

import scala.concurrent.Promise
import scala.concurrent.duration._

import org.apache.pekko.actor.ActorRef

/**
 * A persistent actor starts again while the repair of its last incarnation is still running. That one doesn't stop at once
 * when its actor does. Both must not write the same events with different numbers.
 */
class OverlappingRecoveriesSpec extends TagRecoveryFixture("OverlappingRecoveriesSpec") {
  import system.dispatcher

  /** The first recovery repairs 3000 events, and has just saved the position 1000. Then the second one starts. */
  private def repairTwice(secondActor: (Node, ActorRef) => ActorRef): Unit = {
    val db            = new FakeTagTables(statements, Seq.fill(3000)(red))
    val saving        = new Barrier(_.cql == statements.insertTagScanning)
    val node          = new Node(db.slowDriver(answered = saving))
    val firstActor    = newActor()
    val firstRecovery = node.recover(3000, firstActor)
    saving.awaitReached()
    val secondRecovery = node.recover(3000, secondActor(node, firstActor))
    saving.open()
    firstRecovery.futureValue
    secondRecovery.futureValue
    db.tagViews shouldBe numbered(1L to 3000L)
  }

  private def restart(node: Node, actor: ActorRef): ActorRef = {
    stop(actor)
    node.awaitHandled()
    newActor()
  }

  "Tag writes" must {

    "get the right numbers when a persistent actor stops during its recovery, and starts again" in
      repairTwice(restart)

    // It has the same ActorRef then, see EventSourcedBehavior.onPersistFailure.
    "get the right numbers when a typed persistent actor recovers again after a failed recovery" in
      repairTwice((_, actor) => actor)

    "not be repeated when the persistent actor starts again while its last recovery reads the events" in {
      val db = new FakeTagTables(statements, Seq.fill(7)(red))
      db.progress = Map("red" -> (4L, 4L))
      val reading       = new Barrier(_.cql == statements.selectMessages)
      val node          = new Node(db.slowDriver(answered = reading))
      val firstActor    = newActor()
      val firstRecovery = node.recover(7, firstActor)
      reading.awaitReached()
      val secondRecovery = node.recover(7, restart(node, firstActor))
      reading.open()
      firstRecovery.futureValue
      secondRecovery.futureValue
      db.tagViews shouldBe numbered(5L to 7L, first = 5)
    }
  }

  "A recovery whose actor has stopped" must {
    // The answer of the database comes late, for example because the request was sent to a node that hangs.
    "not reset the numbers of the next incarnation" in {
      val db = new FakeTagTables(statements, Seq.fill(5)(red))
      db.progress = Map("red" -> (5L, 5L))
      db.scannedTo = Some(5)
      val reading       = new Barrier(_.cql == statements.selectTagProgressForPersistenceId)
      val node          = new Node(db.slowDriver(answered = reading))
      val firstActor    = newActor()
      val firstRecovery = node.recover(5, firstActor)
      reading.awaitReached()
      val secondRecovery = node.recover(5, restart(node, firstActor))
      reading.open()
      firstRecovery.futureValue
      secondRecovery.futureValue
      node.write(6, red)
      node.write(7, red)
      db.tagViews shouldBe numbered(6L to 7L, first = 6)
    }
  }

  "A recovery on another node" must {
    // After every 1000 events a repair saves the progress, and right after that its position. The next recovery reads both.
    // If it read the progress first, it could get the old progress and the new position. It would think then that the
    // events in between don't have the tag, and all later events would get numbers that are too low.
    "give all events the right numbers, when the first node has just saved how far its repair is" in {
      val db      = new FakeTagTables(statements, Seq.fill(3000)(red))
      val saving  = new Barrier(s => s.cql == statements.insertTagProgress && s.values(2) == 1000L)
      val reading = new Barrier(_.cql == statements.selectTagProgressForPersistenceId)
      val nodeA   = new Node(db.slowDriver(arrives = saving))
      val nodeB   = new Node(db.slowDriver(answered = reading))

      val firstActor    = newActor()
      val firstRecovery = nodeA.recover(3000, firstActor)
      saving.awaitReached()
      stop(firstActor)
      val secondRecovery = nodeB.recover(3000)
      reading.awaitReached()
      saving.open()
      // Node A notices that the persistent actor has stopped when it wants to write the next events.
      firstRecovery.futureValue
      reading.open()
      secondRecovery.futureValue
      db.tagViews shouldBe numbered(1L to 3000L)
    }

    // The journal reads the highest sequence number first, and that can take longer than the restart of the actor.
    "be accepted from the running actor when the recovery of the last one gets its answer later" in {
      val db         = new FakeTagTables(statements, Seq.fill(2)(red))
      val node       = new Node(db.driver)
      val answer     = Promise[Long]()
      val firstActor = newActor()
      val first      = node.recover(answer.future, firstActor)
      stop(firstActor)
      val second = node.recover(2)
      expectNoMessage(100.millis)

      answer.success(2)
      first.futureValue
      second.futureValue
      node.awaitHandled()
      node.write(3, red)
      db.tagViews shouldBe numbered(1L to 3L)
    }
  }
}
