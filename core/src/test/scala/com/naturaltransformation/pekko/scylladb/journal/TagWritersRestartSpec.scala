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

import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

import scala.concurrent.duration._
import scala.concurrent.{Await, Future}
import scala.util.Random
import scala.util.control.NoStackTrace

import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb._
import com.naturaltransformation.pekko.scylladb.journal.TagWriters._

import org.apache.pekko.Done
import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.pattern
import org.apache.pekko.pattern.ask
import org.apache.pekko.testkit.{TestActors, TestKit}
import org.apache.pekko.util.Timeout

import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

/**
 * Persistent actors stop and start again on two nodes, while writes fail now and then.
 *
 * Whatever happens, the tag_views table must get every event, with numbers that have no gaps. Queries by tag don't deliver
 * an event with a number that has been used before.
 */
class TagWritersRestartSpec
    extends TestKit(ActorSystem("TagWritersRestartSpec", ConfigFactory.parseString("pekko.loglevel = OFF")))
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {
  import TagWritersRestartSpec._
  import system.dispatcher

  override protected def afterAll(): Unit = shutdown(system)

  private val allTags = List("red", "green", "blue")

  /** The tables. A write can fail, and then it may have been stored or not. */
  private class Database {
    private val clock                                                         = new AtomicLong
    private var messages: Map[PersistenceId, Vector[Serialized]]              = Map.empty
    private var tagViews: Map[(Tag, PersistenceId, TagPidSequenceNr), Set[Long]] = Map.empty
    // with the time of the write, because the last write wins, and not the one that arrives last
    private var progress: Map[(PersistenceId, Tag), (Long, TagProgress)] = Map.empty
    private var scanning: Map[PersistenceId, (Long, SequenceNr)]         = Map.empty

    @volatile var isReliable = false

    val storage: TagStorage = new TagStorage {
      override def writeEvents(tag: Tag, events: Seq[(Serialized, TagPidSequenceNr)]): Future[Done] =
        write { _ =>
          events.foreach { case (event, number) =>
            val key = (tag, event.persistenceId, number)
            tagViews = tagViews.updated(key, tagViews.getOrElse(key, Set.empty) + event.sequenceNr)
          }
        }

      override def writeProgress(tag: Tag, saved: TagProgress, offset: UUID): Future[Done] =
        write(time => progress = latest(progress, (saved.persistenceId, tag), time -> saved))

      override def writeScanning(persistenceId: PersistenceId, sequenceNr: SequenceNr): Future[Done] =
        write(time => scanning = latest(scanning, persistenceId, time -> sequenceNr))
    }

    private def write(store: Long => Unit): Future[Done] = {
      val time  = clock.incrementAndGet()
      val fails = !isReliable && Random.nextInt(8) == 0
      pattern.after(Random.nextInt(4).millis, system.scheduler) {
        if (!fails || Random.nextBoolean()) synchronized(store(time))
        if (fails) Future.failed(DatabaseFailure) else FutureDone
      }
    }

    private def latest[K, V](table: Map[K, (Long, V)], key: K, row: (Long, V)): Map[K, (Long, V)] =
      if (table.get(key).exists(_._1 > row._1)) table else table.updated(key, row)

    /** Persists some events. Each one has some of the tags, or none. */
    def persist(pid: PersistenceId): Seq[Serialized] = synchronized {
      val present = messages.getOrElse(pid, Vector.empty)
      val events = (1 to 1 + Random.nextInt(5)).map { n =>
        FakeTagStorage.event(pid, present.size + n, tags = Random.shuffle(allTags).take(Random.nextInt(3)).toSet)
      }
      messages = messages.updated(pid, present ++ events)
      events
    }

    def progressOf(pid: PersistenceId): Map[Tag, TagProgress] =
      synchronized(progress.collect { case ((`pid`, tag), (_, saved)) => tag -> saved })

    /** What a recovery finds, see [[TagRecovery]]. */
    def missing(pid: PersistenceId, progress: Map[Tag, TagProgress]): Seq[Serialized] = synchronized {
      val from = scanning.get(pid).fold(1L)(_._2)
      messages
        .getOrElse(pid, Vector.empty)
        .filter(_.sequenceNr >= from)
        .map(event => event.copy(tags = event.tags.filter(progress.get(_).forall(event.sequenceNr > _.sequenceNr))))
        .filter(_.tags.nonEmpty)
    }

    /** The sequence numbers for each number within a tag. */
    def written: Map[(Tag, PersistenceId, TagPidSequenceNr), Set[Long]] = synchronized(tagViews)

    def expected: Map[(Tag, PersistenceId, TagPidSequenceNr), Set[Long]] = synchronized {
      val rows = for {
        (pid, events) <- messages.toList
        tag           <- allTags
        (event, i)    <- events.filter(_.tags.contains(tag)).zipWithIndex
      } yield (tag, pid, i + 1L) -> Set(event.sequenceNr)
      rows.toMap
    }
  }

  /** Two nodes that use the same database. */
  private class Cluster {
    val db = new Database

    private val settings = TagWriterSettings(
      maxBatchSize = 1 + Random.nextInt(8),
      maxBufferSize = 0,
      flushInterval = Random.nextInt(2).millis,
      scanningFlushInterval = 50.millis,
      stopTagWriterWhenIdle = 20.millis,
      pubsubNotification = Duration.Undefined
    )
    private val nodes = List.fill(2)(system.actorOf(TagWriters.props(settings, db.storage)))

    /** Starts and stops a persistent actor a number of times. */
    def runActor(pid: PersistenceId, restarts: Int): Future[Unit] =
      (1 to restarts).foldLeft(Future.unit)((previous, _) => previous.flatMap(_ => runOnce(pid, Random.nextInt(4))))

    /**
     * One life of a persistent actor. It ends after some writes, or when a write fails.
     *
     * @param timeout how long it waits for a write (tag-write-timeout)
     */
    def runOnce(pid: PersistenceId, writes: Int)(implicit timeout: Timeout = 100.millis): Future[Unit] = {
      val node            = nodes(Random.nextInt(nodes.size))
      val persistentActor = system.actorOf(TestActors.blackholeProps)

      def write(events: Seq[Serialized]): Future[Any] = {
        val written = node ? WriteEvents(events)
        // sometimes the actor stops before it has an answer
        if (!db.isReliable && Random.nextInt(8) == 0) system.stop(persistentActor)
        written.map(answer => if (answer != Done) throw DatabaseFailure)
      }

      val life = for {
        _       <- node ? PersistentActorStarting(pid, persistentActor)
        progress = db.progressOf(pid)
        _       <- node ? SetTagProgress(pid, progress)
        _       <- write(db.missing(pid, progress))
        _       <- (1 to writes).foldLeft(Future.unit: Future[Any])((last, _) => last.flatMap(_ => write(db.persist(pid))))
      } yield ()
      life.recover { case _ => () }.map(_ => system.stop(persistentActor))
    }
  }

  "The tag writers" must {

    "write every event once with the right number, in spite of restarts and failures" in {
      val clusters = List.fill(20)(new Cluster)
      val runs = for {
        cluster <- clusters
        pid     <- (1 to 5).map(n => s"p$n")
      } yield cluster
        .runActor(pid, restarts = 25)
        .map(_ => cluster.db.isReliable = true)
        // The database works again. The last recovery writes all that is missing.
        .flatMap(_ => cluster.runOnce(pid, writes = 1)(30.seconds))
      Await.result(Future.sequence(runs), 90.seconds)

      clusters.foreach { cluster =>
        val (written, expected) = (cluster.db.written, cluster.db.expected)
        // Say what is wrong, and not everything that is there.
        written.filter(_._2.size > 1) shouldBe empty
        (expected.toSet -- written.toSet) shouldBe empty
        (written.toSet -- expected.toSet) shouldBe empty
      }
    }
  }
}

object TagWritersRestartSpec {
  private case object DatabaseFailure extends RuntimeException("The database is not available") with NoStackTrace
}
