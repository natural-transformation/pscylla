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

import com.naturaltransformation.pekko.scylladb.TestEntity
import com.naturaltransformation.pekko.scylladb.healthcheck.ScyllaHealthCheck

import org.apache.pekko.actor.CoordinatedShutdown
import org.apache.pekko.persistence.journal.Tagged

/**
 * What happens when the journal can't go on.
 *
 * Two persistent actors with the same id run at the same time, which is a mistake in an application. When their events
 * have the same tag, and are written together, the journal finds out that their order is not right. It stops then, and
 * doesn't start again.
 */
abstract class JournalFailure(coordinatedShutdown: String) extends JournalSuite(s"""
      pekko.persistence.scylladb {
        coordinated-shutdown-on-error = $coordinatedShutdown
        # The events of both actors wait for this long, and are then written together.
        events-by-tag.flush-interval = 1s
        healthcheck.timeout = 20s
      }
    """) {

  protected lazy val isHealthy = new ScyllaHealthCheck(system)

  protected def makeTheJournalStop(): Unit = {
    val pid      = newPid()
    val tag      = newTag()
    val entities = List(start(pid), start(pid))
    // Both events get sequence number 1.
    entities.foreach(_ ! TestEntity.Persist(List(Tagged("one", Set(tag)))))
    eventually(JournalStatus(system).hasStopped("pekko.persistence.scylladb") shouldBe true)
  }
}

class JournalFailureSpec extends JournalFailure(coordinatedShutdown = "off") {

  "A journal that has stopped after an unexpected error" must {

    "make the health check fail, so that the node can be replaced" in {
      isHealthy().futureValue shouldBe true
      makeTheJournalStop()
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
      shutdown.shutdownReason() shouldBe None
      makeTheJournalStop()
      eventually(shutdown.shutdownReason() shouldBe Some(ScyllaJournalUnexpectedError))
      system.whenTerminated.futureValue
    }
  }
}
