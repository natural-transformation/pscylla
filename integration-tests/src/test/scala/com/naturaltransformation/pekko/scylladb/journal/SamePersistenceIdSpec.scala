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

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures, TestEntity}

import org.apache.pekko.actor.ActorRef
import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.testkit.TestProbe

/**
 * An application starts two persistent actors with the same persistence id by mistake. Both use the same sequence numbers
 * then. That is bad for this persistence id, but it must not harm the others.
 */
class SamePersistenceIdSpec extends ScyllaSpec(TagFixtures.Patient) with TagFixtures {

  "The journal" must {
    "go on for all others" in {
      val tag    = newTag()
      val same   = newPid()
      val twins  = List.fill(2)(start(same))
      val others = List.fill(5)(newPid())

      def persistMany(entity: ActorRef): TestProbe = {
        val probe = TestProbe()
        entity.tell(TestEntity.Persist((1 to 200).map(nr => Tagged(s"e-$nr", Set(tag)))), probe.ref)
        probe
      }
      // All of them use the same tag. So there is nearly always a write in progress, and the events of both twins wait for
      // the next one together.
      twins.foreach(persistMany)
      others.map(pid => persistMany(start(pid))).foreach(_.expectMsg(60.seconds, TestEntity.Persisted))

      JournalStatus(system).hasStopped("pekko.persistence.scylladb") shouldBe false
      others.foreach(tagNumbers(tag, _) shouldBe numbered(1L to 200L))
      persist(start(newPid()), "still works")
    }
  }
}
