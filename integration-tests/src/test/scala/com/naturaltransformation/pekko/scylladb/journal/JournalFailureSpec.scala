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

import com.naturaltransformation.pekko.scylladb.healthcheck.ScyllaHealthCheck

import org.apache.pekko.actor.{ActorIdentity, ActorRef, ActorSystem, CoordinatedShutdown, Identify}

/** An error that nobody expects, in the part of the journal that writes the tags. */
object UnexpectedError {
  def in(system: ActorSystem): Unit =
    // An event is never null.
    system.actorSelection("/system/pekko.persistence.scylladb.journal/tagWriters") !
      TagWriters.WriteEvents(List(null), checkActor = false)
}

/**
 * What happens when the journal can't go on. It stops after an unexpected error, to prevent any data corruption, and
 * doesn't start again.
 */
abstract class JournalFailure(coordinatedShutdown: String) extends JournalSuite(s"""
      pekko.persistence.scylladb {
        coordinated-shutdown-on-error = $coordinatedShutdown
        healthcheck.timeout = 20s
      }
    """) {

  protected def hasStopped: Boolean = JournalStatus(system).hasStopped("pekko.persistence.scylladb")

  /** The journal starts when it is used for the first time. */
  protected def startJournal(): ActorRef = {
    persist(start(newPid()), "The journal is running.")
    system.actorSelection("/system/pekko.persistence.scylladb.journal") ! Identify("journal")
    expectMsgType[ActorIdentity].ref.get
  }
}

class JournalFailureSpec extends JournalFailure(coordinatedShutdown = "off") {

  "A journal that has stopped after an unexpected error" must {

    "make the health check fail, so that the node can be replaced" in {
      val isHealthy = new ScyllaHealthCheck(system)
      val journal   = watch(startJournal())
      isHealthy().futureValue shouldBe true

      UnexpectedError.in(system)
      expectTerminated(journal, 30.seconds)
      hasStopped shouldBe true
      // The database still works. So a check that only asks the database would not notice anything.
      queries.session.selectOne("SELECT now() FROM system.local").futureValue should not be empty
      isHealthy().futureValue shouldBe false
      CoordinatedShutdown(system).shutdownReason() shouldBe None
    }
  }
}

class JournalFailureWithShutdownSpec extends JournalFailure(coordinatedShutdown = "on") {

  "A journal that stops after an unexpected error" must {

    "shut down the application when that is configured" in {
      val shutdown = CoordinatedShutdown(system)
      startJournal()
      shutdown.shutdownReason() shouldBe None

      UnexpectedError.in(system)
      system.whenTerminated.futureValue
      shutdown.shutdownReason() shouldBe Some(ScyllaJournalUnexpectedError)
      hasStopped shouldBe true
    }
  }
}
