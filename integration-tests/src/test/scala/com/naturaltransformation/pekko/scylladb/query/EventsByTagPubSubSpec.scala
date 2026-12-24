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

import scala.concurrent.duration._

import com.naturaltransformation.pekko.scylladb.journal.TagWriters
import com.naturaltransformation.pekko.scylladb.query.scaladsl.ScyllaReadJournal
import com.naturaltransformation.pekko.scylladb.{ScyllaSpec, TagFixtures}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.cluster.{Cluster, MemberStatus}
import org.apache.pekko.cluster.pubsub.DistributedPubSub
import org.apache.pekko.cluster.pubsub.DistributedPubSubMediator.{CountSubscribers, CurrentTopics, GetTopics}
import org.apache.pekko.persistence.query.{NoOffset, PersistenceQuery}
import org.apache.pekko.testkit.TestProbe

/**
 * With pubsub-notification the journal announces new events in the cluster. Then a live query doesn't wait for its next
 * poll.
 */
class EventsByTagPubSubSpec
    extends ScyllaSpec(TagFixtures.Patient + """
      pekko.actor.provider = cluster
      pekko.remote.artery.canonical {
        hostname = "127.0.0.1"
        port = 0
      }
      pekko.cluster.jmx.multi-mbeans-in-same-jvm = on
      # The one for typed actors needs another library in a cluster.
      pekko.actor.typed.library-extensions = []
      pekko.persistence.scylladb {
        # The first poll comes after half of it. That is much later than any timeout of these tests.
        query.refresh-interval = 1h
        events-by-tag.pubsub-notification = on
      }
    """)
    with TagFixtures {

  private lazy val other: ActorSystem              = anotherNode()
  private lazy val otherQueries: ScyllaReadJournal =
    PersistenceQuery(other).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    List(system, other).foreach(Cluster(_).join(Cluster(system).selfAddress))
    eventually {
      List(system, other).foreach { node =>
        Cluster(node).state.members.toList.map(_.status) shouldBe List(MemberStatus.Up, MemberStatus.Up)
      }
    }
  }

  override protected def afterAll(): Unit = {
    shutdown(other, duration = 30.seconds)
    super.afterAll()
  }

  /** Waits until the journal of a node knows that there is a query for the tag, on whatever node. */
  private def expectKnown(node: ActorSystem, tag: String): Unit = {
    val probe = TestProbe()(node)
    eventually {
      DistributedPubSub(node).mediator.tell(GetTopics, probe.ref)
      probe.expectMsgType[CurrentTopics].topics should contain(TagWriters.pubsubTopic(tag))
    }
  }

  /** Waits until this is the number of queries on the node itself. */
  private def expectQueries(node: ActorSystem, tag: String, count: Int): Unit = {
    val probe = TestProbe()(node)
    eventually {
      DistributedPubSub(node).mediator.tell(CountSubscribers(TagWriters.pubsubTopic(tag)), probe.ref)
      probe.expectMsg(count)
    }
  }

  "A live query" must {

    "get events of its own node, and of another one, long before its next poll" in {
      val tag      = newTag()
      val (p1, p2) = (newPid(), newPid())
      val (e1, e2) = (start(p1), start(p2, in = other))
      withProbe(queries.eventsByTag(tag, NoOffset).map(e => e.persistenceId -> e.event)) { probe =>
        probe.request(10)
        List(system, other).foreach(expectKnown(_, tag))
        probe.expectNoMessage(200.millis)

        persistTagged(e1, Set(tag), "here")
        probe.expectNext(p1 -> "here")
        persistTagged(e2, Set(tag), "there")
        probe.expectNext(p2 -> "there")
        persistTagged(e1, Set(tag), "here again")
        probe.expectNext(p1 -> "here again")
      }
    }

    "get many events, together with a query on another node" in {
      val tag    = newTag()
      val entity = start(newPid(), in = other)
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { here =>
        here.request(1000)
        expectKnown(other, tag)
        withProbe(otherQueries.eventsByTag(tag, NoOffset).map(_.event), in = other) { there =>
          there.request(1000)
          expectQueries(other, tag, count = 1)
          // There is at most one announcement every 100 ms. The last event must be announced too.
          persistTagged(entity, Set(tag), 1 to 200: _*)
          List(here, there).foreach(_.expectNextN(1 to 200))
        }
      }
    }

    "not forget an announcement that comes when it is still busy" in {
      val tag    = newTag()
      val entity = start(newPid())
      persistTagged(entity, Set(tag), 1 to 100: _*)
      expectNoMessage(500.millis) // until the eventual consistency delay is over, so that the query finds all of them
      withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
        // It has read all events, but downstream doesn't want them yet.
        probe.request(1).expectNext(1)
        expectQueries(system, tag, count = 1)
        persistTagged(entity, Set(tag), 101)
        probe.expectNoMessage(1.second) // The announcement comes during this time.
        probe.request(200).expectNextN(2 to 101)
      }
    }

    "work with special characters in the tag, and end its subscription" in {
      val entity = start(newPid(), in = other)
      List("with space", "with/slash", "with'quote", "名前").foreach { tag =>
        withProbe(queries.eventsByTag(tag, NoOffset).map(_.event)) { probe =>
          probe.request(10)
          expectKnown(other, tag)
          persistTagged(entity, Set(tag), s"event of $tag")
          probe.expectNext(s"event of $tag")
          expectQueries(system, tag, count = 1)
        }
        expectQueries(system, tag, count = 0)
      }
    }
  }

  "A live query without a cluster" must {
    "find events when it polls" in {
      val alone = anotherNode("""
        pekko.actor.provider = local
        pekko.persistence.scylladb.query.refresh-interval = 200ms
      """)
      try {
        val tag    = newTag()
        val entity = start(newPid(), in = alone)
        val query  = PersistenceQuery(alone).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)
        withProbe(query.eventsByTag(tag, NoOffset).map(_.event), in = alone) { probe =>
          probe.request(10).expectNoMessage(200.millis)
          persistTagged(entity, Set(tag), "1", "2")
          probe.expectNext("1", "2")
        }
      } finally shutdown(alone, duration = 30.seconds)
    }
  }
}
