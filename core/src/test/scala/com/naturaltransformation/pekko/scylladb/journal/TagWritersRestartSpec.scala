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
import org.apache.pekko.actor.{ActorRef, ActorSystem, Identify}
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

  /**
   * The tables. They work most of the time. In between there are periods in which writes fail. A failed write may have been
   * stored or not.
   */
  private class Database {
    private val clock                                                            = new AtomicLong
    private var messages: Map[PersistenceId, Vector[Serialized]]                 = Map.empty
    private var tagViews: Map[(Tag, PersistenceId, TagPidSequenceNr), Set[Long]] = Map.empty
    // with the time of the write, because the last write wins, and not the one that arrives last
    private var progress: Map[(PersistenceId, Tag), (Long, TagProgress)] = Map.empty
    private var scanning: Map[PersistenceId, (Long, SequenceNr)]         = Map.empty

    // what has happened to each persistence id, to understand a failure of this test
    private var history: Map[PersistenceId, Vector[String]] = Map.empty.withDefaultValue(Vector.empty)

    def log(pid: PersistenceId, message: String): Unit = synchronized {
      history = history.updated(pid, history(pid) :+ s"${System.nanoTime().nanos.toMillis % 100000} $message")
    }

    def historyOf(pid: PersistenceId): String = synchronized(history(pid).mkString("\n", "\n", "\n"))

    // completes when all writes of the persistence id until now have ended
    private var writes: Map[PersistenceId, Future[Any]] = Map.empty.withDefaultValue(Future.unit)

    /** Completes when no write of the persistence id is in progress. */
    def quiet(pid: PersistenceId): Future[Unit] = {
      val untilNow = synchronized(writes(pid))
      untilNow.flatMap(_ => if (synchronized(writes(pid)) eq untilNow) Future.unit else quiet(pid))
    }

    @volatile var isRepaired = false

    private def fails: Boolean =
      !isRepaired && (System.nanoTime() / 100.millis.toNanos) % 4 == 0 && Random.nextInt(3) == 0

    val storage: TagStorage = new TagStorage {
      override def writeEvents(tag: Tag, events: Seq[(Serialized, TagPidSequenceNr)]): Future[Done] =
        write(
          events.map { case (event, number) => event.persistenceId -> s"$tag $number is event ${event.sequenceNr}" }: _*
        ) { _ =>
          events.foreach { case (event, number) =>
            val key = (tag, event.persistenceId, number)
            tagViews = tagViews.updated(key, tagViews.getOrElse(key, Set.empty) + event.sequenceNr)
          }
        }

      override def writeProgress(tag: Tag, saved: TagProgress, offset: UUID): Future[Done] =
        write(saved.persistenceId -> s"$tag progress ${saved.sequenceNr}, ${saved.tagPidSequenceNr}") { time =>
          progress = latest(progress, (saved.persistenceId, tag), time -> saved)
        }

      override def writeScanning(persistenceId: PersistenceId, sequenceNr: SequenceNr): Future[Done] =
        write(persistenceId -> s"scanning $sequenceNr") { time =>
          scanning = latest(scanning, persistenceId, time -> sequenceNr)
        }
    }

    private def write(rows: (PersistenceId, String)*)(store: Long => Unit): Future[Done] = {
      val (time, failed) = (clock.incrementAndGet(), fails)
      val result         = pattern.after(Random.nextInt(4).millis, system.scheduler) {
        val stored = !failed || Random.nextBoolean()
        if (stored) synchronized(store(time))
        rows.foreach { case (pid, row) => log(pid, s"$row (stored: $stored, failed: $failed)") }
        if (failed) Future.failed(DatabaseFailure) else FutureDone
      }
      val ended = result.recover { case _ => Done }
      synchronized(rows.foreach { case (pid, _) => writes = writes.updated(pid, writes(pid).flatMap(_ => ended)) })
      result
    }

    private def latest[K, V](table: Map[K, (Long, V)], key: K, row: (Long, V)): Map[K, (Long, V)] =
      if (table.get(key).exists(_._1 > row._1)) table else table.updated(key, row)

    /** Persists some events. Each one has some of the tags, or none. */
    def persist(pid: PersistenceId): Seq[Serialized] = synchronized {
      val present = messages.getOrElse(pid, Vector.empty)
      val events  = (1 to 1 + Random.nextInt(5)).map { n =>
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
    def runOnce(pid: PersistenceId, writes: Int)(implicit timeout: Timeout = 250.millis): Future[Unit] = {
      val number          = Random.nextInt(nodes.size)
      val node            = nodes(number)
      val persistentActor = system.actorOf(TestActors.blackholeProps)

      def write(events: Seq[Serialized]): Future[Any] = {
        db.log(pid, s"node $number gets " + events.map(event => s"${event.sequenceNr} ${event.tags.mkString("/")}"))
        val written = node ? WriteEvents(events)
        // sometimes the actor stops before it has an answer
        if (!db.isRepaired && Random.nextInt(8) == 0) system.stop(persistentActor)
        written.map(answer => if (answer != Done) throw DatabaseFailure)
      }

      val life = for {
        _       <- node ? PersistentActorStarting(pid, persistentActor)
        progress = db.progressOf(pid)
        _        = db.log(pid, s"starts on node $number with $progress")
        _       <- node ? SetTagProgress(pid, progress)
        _       <- write(db.missing(pid, progress))
        _       <- (1 to writes).foldLeft(Future.unit: Future[Any])((last, _) => last.flatMap(_ => write(db.persist(pid))))
      } yield ()
      // The next life starts when the writes of this one have ended. Normally that is the case, because a write is faster
      // than a restart. Otherwise the recovery writes the last events again, which moves their progress back for a short
      // time. When it stops at that moment, a number can still be used twice after the other node has saved its scanning
      // position. By default that takes at least 30 seconds, but only 50 ms here.
      for {
        _ <- life.recover { case _ => () }
        _ <- pattern.gracefulStop(persistentActor, 30.seconds)
        _ <- node.ask(Identify(None))(30.seconds)
        _ <- db.quiet(pid)
      } yield ()
    }
  }

  "The tag writers" must {

    "write every event once with the right number, in spite of restarts and failures" in {
      val clusters = List.fill(20)(new Cluster)
      val runs     = for {
        cluster <- clusters
        pid     <- (1 to 5).map(n => s"p$n")
      } yield cluster
        .runActor(pid, restarts = 50)
        .map(_ => cluster.db.isRepaired = true)
        // The database works again. The last recovery writes all that is missing.
        .flatMap(_ => cluster.runOnce(pid, writes = 1)(30.seconds))
      Await.result(Future.sequence(runs), 90.seconds)

      clusters.foreach { cluster =>
        val (written, expected) = (cluster.db.written, cluster.db.expected)
        // Say what is wrong, and not everything that is there.
        val wrong = written.filter { case (row, events) =>
          !expected.get(row).contains(events)
        } ++ (expected -- written.keys)
        withClue(wrong.keys.map(_._2).toSet.map(cluster.db.historyOf).mkString)(wrong shouldBe empty)
      }
    }
  }
}

object TagWritersRestartSpec {
  private case object DatabaseFailure extends RuntimeException("The database is not available") with NoStackTrace
}
