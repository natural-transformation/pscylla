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

/** The repair of tag writes reads and writes groups of 1000 events. After each group it saves how far it is. */
class TagRecoveryManyEventsSpec
    extends ScyllaSpec(TagRecoverySpec.Config + "\n pekko.persistence.scylladb.journal.replay-batch-size = 100")
    with TagFixtures {

  private def texts(pid: String, sequenceNrs: Seq[Long]): Seq[String] = sequenceNrs.map(textOf(pid, _))

  "The recovery of a persistent actor" must {

    "repair the tags when the events are replayed in several batches" in {
      val (pid, tag) = (newPid(), newTag())
      val all        = 1L to 350L
      val withTag    = all.filterNot(_ % 7 == 0)
      writeMessages(newEvents(pid, all)(nr => if (nr % 7 == 0) Set.empty else Set(tag)))

      val entity = start(pid)
      stateOf(entity).events shouldBe texts(pid, all)
      persistTagged(entity, Set(tag), "new")
      tagNumbers(tag, pid) shouldBe numbered(withTag :+ 351L)
      currentEventsOfTag(tag) shouldBe texts(pid, withTag) :+ "new"
    }

    "repair thousands of events, and save its position" in {
      val (pid, tag, rare) = (newPid(), newTag(), newTag())
      val all              = 1L to 2500L
      writeMessages(newEvents(pid, all)(nr => if (nr % 600 == 0) Set(tag, rare) else Set(tag)))

      val entity = start(pid)
      tagNumbers(tag, pid) shouldBe numbered(all)
      tagNumbers(rare, pid) shouldBe numbered(List(600, 1200, 1800, 2400))
      // It is saved after every full group.
      scannedTo(pid) shouldBe Some(2000)

      persistTagged(entity, Set(tag, rare), "new")
      tagNumbers(rare, pid) shouldBe numbered(List(600, 1200, 1800, 2400, 2501))
      currentEventsOfTag(tag) shouldBe texts(pid, all) :+ "new"
    }

    "go on where another node has stopped in the middle of a repair" in {
      val (pid, tag) = (newPid(), newTag())
      val all        = 1L to 5000L
      writeMessages(newEvents(pid, all)(_ => Set(tag)))

      val other = anotherNode()
      other.actorOf(TestEntity.props(pid))
      eventually(scannedTo(pid) should not be empty)
      shutdown(other, duration = 30.seconds)

      val entity = start(pid)
      stateOf(entity).events should have size all.size
      persistTagged(entity, Set(tag), "new")
      tagNumbers(tag, pid) shouldBe numbered(1L to 5001L)
      currentEventsOfTag(tag) shouldBe texts(pid, all) :+ "new"
    }
  }
}
