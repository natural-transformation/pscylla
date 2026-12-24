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

package com.naturaltransformation.pekko.scylladb.query

import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.persistence.journal.Tagged
import org.apache.pekko.persistence.query.NoOffset
import org.apache.pekko.stream.scaladsl.Sink

/**
 * Tags and persistence ids can be any text. They become part of statements, actor names, stream names and topics, and
 * all of those have characters with a special meaning.
 */
class SpecialNamesSpec extends ScyllaSpec(TagFixtures.Patient) with TagFixtures {

  private val names = List(
    "single quotes"                         -> "it's 'quoted' ''twice''",
    "double quotes"                         -> "say \"hello\"",
    "spaces"                                -> " a  name with spaces ",
    "slashes"                               -> "/a//path/with\\back\\slashes/",
    "a path to a parent"                    -> "../..",
    "percent signs"                         -> "100%/%20/%zz/%",
    "the start of an actor name"            -> "$a",
    "a question mark"                       -> "?",
    "statements"                            -> "x'; DROP TABLE messages; --",
    "variables"                             -> "${name} {} %s :name ?",
    "accents"                               -> "crème brûlée, Größe",
    "other scripts"                         -> "名前 имя اسم",
    "characters outside of the basic plane" -> "\uD83D\uDE00 \uD835\uDD38",
    "line breaks and tabs"                  -> "a\nb\r\nc\td",
    "a zero character"                      -> "a\u0000b",
    "separators of topics"                  -> "a|b#c*d+e.f:g",
    "a very long name"                      -> "long " * 1000
  )

  names.foreach { case (kind, name) =>
    s"A tag and a persistence id with $kind" must {
      "work for all queries, and after a restart" in {
        // The persistence id is also used as a tag, so it must be another text.
        val (pid, tag) = (s"$name/${newPid()}", name)
        val entity     = start(pid)
        persistTagged(entity, Set(tag, pid), "1", "2")
        stop(entity)
        loseTagWrites(pid, pid, after = 1)

        withProbe(queries.eventsByTag(tag, NoOffset).map(e => e.persistenceId -> e.event)) { probe =>
          probe.request(10).expectNext(pid -> "1", pid -> "2")
          persistTagged(start(pid), Set(tag, pid), "3")
          probe.expectNext(pid -> "3")
        }
        currentEventsOfTag(tag) shouldBe List("1", "2", "3")
        currentEventsOfTag(pid) shouldBe List("1", "2", "3")
        currentEvents(pid) shouldBe List("1", "2", "3")
        queries.eventsByPersistenceId(pid, 0, 3).map(_.event).runWith(Sink.seq).futureValue shouldBe List("1", "2", "3")
        queries.currentPersistenceIds().runWith(Sink.seq).futureValue should contain(pid)
      }
    }
  }

  "An empty tag" must {
    "work like any other tag" in {
      val pid    = newPid()
      val entity = start(pid)
      persistTagged(entity, Set(""), "1")
      stop(entity)
      persistTagged(start(pid), Set("", "other"), "2")
      currentEventsOfTag("") shouldBe List("1", "2")
      currentEventsOfTag("other") shouldBe List("2")
    }
  }

  "Tags" must {

    "be different when only the case, or a space, is different" in {
      val pid  = newPid()
      val tags = List("tag", "TAG", "Tag", "tag ", " tag", "täg", "ta\u0308g")
      persist(start(pid), tags.map(tag => Tagged(s"[$tag]", Set(tag))): _*)
      tags.foreach(tag => currentEventsOfTag(tag) shouldBe List(s"[$tag]"))
    }
  }
}
