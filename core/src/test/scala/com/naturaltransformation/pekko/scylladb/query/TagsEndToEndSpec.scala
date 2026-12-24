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

import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

import scala.concurrent.duration._
import scala.concurrent.{Await, Future, Promise}
import scala.util.Random
import scala.util.control.NoStackTrace

import com.datastax.oss.driver.api.core.uuid.Uuids
import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb._
import com.naturaltransformation.pekko.scylladb.journal._
import com.naturaltransformation.pekko.scylladb.session.ScyllaSession

import org.apache.pekko.Done
import org.apache.pekko.actor.{ActorRef, ActorSystem, Identify}
import org.apache.pekko.pattern
import org.apache.pekko.pattern.{ask, gracefulStop}
import org.apache.pekko.stream.KillSwitches
import org.apache.pekko.stream.scaladsl.{Keep, Sink, Source}
import org.apache.pekko.testkit.{TestActors, TestKit}
import org.apache.pekko.util.Timeout

import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

/**
 * Persistent actors move between two nodes while requests fail or take long, and a live query runs. In the end the query
 * must have delivered every tagged event once, and those of one persistence id in order.
 *
 * It uses the real tag writers, the real recovery and the real stage of the query, with [[UnreliableTables]].
 */
abstract class TagsEndToEnd(name: String, bucketSize: BucketSize)
    extends TestKit(ActorSystem(name, TagsEndToEnd.config(bucketSize)))
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {
  import system.dispatcher

  override protected def afterAll(): Unit = shutdown(system)

  private case object WriteFailed extends RuntimeException("The write has failed.") with NoStackTrace

  private val settings   = PluginSettings(system)
  private val statements = new JournalStatements(settings)
  private val tag        = "red"
  private val counter    = new AtomicLong

  /** @param clockAhead how much the clock of this node is ahead, in milliseconds */
  private class Node(db: UnreliableTables, clockAhead: Long) {
    private val tagSettings   = settings.eventsByTagSettings
    private val driver        = db.connect(clockAhead)
    private val session       = new ScyllaSession(() => Future.successful(driver.session))(system, dispatcher)
    private val tables        = new TagTables(system, session, statements, tagSettings, "w", "r")
    private val events        = new PersistenceIdEvents(session, statements, settings, "r")
    private val serialization = new EventSerialization(system, tagSettings.bucketSize, async = false)
    private val tagWriters    = system.actorOf(TagWriters.props(tagSettings.tagWriterSettings, tables))
    private val recovery      = new TagRecovery(system, tables, events, serialization, tagWriters)

    // The last write of each persistence id. The journal waits for it before a recovery.
    @volatile private var writes = Map.empty[PersistenceId, Future[Any]].withDefaultValue(Future.unit)

    /** @param ago how long ago the event was written */
    def newOffset(ago: FiniteDuration = Duration.Zero): UUID =
      new UUID(
        Uuids.startOf(System.currentTimeMillis() + clockAhead - ago.toMillis).getMostSignificantBits,
        counter.incrementAndGet()
      )

    def recover(pid: PersistenceId, actor: ActorRef): Future[Any] =
      recovery.recover(pid, actor, writes(pid).recover { case _ => Done }.map(_ => db.highestSequenceNr(pid)))

    def persist(pid: PersistenceId)(implicit timeout: Timeout): Future[Unit] = {
      val events = db.persist(pid, count = 1 + Random.nextInt(3), () => newOffset())
      val write  = tagWriters ? TagWriters.WriteEvents(events, timeout = timeout)
      synchronized { writes = writes.updated(pid, write) }
      write.map(answer => if (answer != Done) throw WriteFailed)
    }

    /** Completes when the tag writers know that an actor has stopped. */
    def handled(): Future[Any] = tagWriters.ask(Identify(None))(30.seconds)
  }

  /**
   * @param maxClockDifference of the two nodes, in milliseconds
   * @param maxOldEvents how many events each persistence id can have whose tags have never been written
   * @param deleted whether the old events are from the last days, and had been written until somebody has deleted that. A
   *                live query doesn't look back that far, so only the tables are checked then.
   */
  private class Scenario(maxClockDifference: Int, maxOldEvents: Int, deleted: Boolean) {
    private val db    = new UnreliableTables(statements, bucketSize, tag)
    private val nodes =
      Vector(new Node(db, clockAhead = Random.nextInt(maxClockDifference + 1).toLong), new Node(db, 0L))
    private val pids = (1 to 4).map(n => s"p$n")

    if (deleted) pids.foreach { pid =>
      (48 to 1 by -1).foreach { hours =>
        db.persist(pid, Random.nextInt(maxOldEvents / 24), () => nodes.last.newOffset(hours.hours))
      }
      db.deleteProgress(pid)
    }
    else if (maxOldEvents > 0) pids.foreach(db.persist(_, Random.nextInt(maxOldEvents), () => nodes.last.newOffset()))

    // A typed persistent actor keeps its ActorRef when it starts again after a failure (onPersistFailure).
    @volatile private var waitingToRestart = Map.empty[PersistenceId, (Node, ActorRef)]

    private def pause(max: Int): Future[Unit] = pattern.after(Random.nextInt(max).millis, system.scheduler)(Future.unit)

    /** A persistent actor recovers, persists some events, and stops. It can also stop at any other moment. */
    private def incarnation(pid: PersistenceId, writes: Int)(implicit timeout: Timeout): Future[Unit] = {
      val (node, actor) = waitingToRestart.getOrElse(
        pid,
        nodes(Random.nextInt(nodes.size)) -> system.actorOf(TestActors.blackholeProps)
      )
      synchronized(waitingToRestart -= pid)
      val stopped = Promise[Unit]()
      // An actor that has stopped never stores another event. So this can't happen while it is just doing that.
      def stop(): Unit = stopped.synchronized { stopped.trySuccess(()); () }
      if (!db.reliable && Random.nextInt(3) == 0) pause(100).foreach(_ => stop())

      val work = (1 to writes).foldLeft(node.recover(pid, actor)) { (previous, _) =>
        for {
          _ <- previous
          _ <- pause(60)
          _ <- stopped.synchronized(if (stopped.isCompleted) Future.failed(WriteFailed) else node.persist(pid))
        } yield ()
      }
      for {
        _ <- Future.firstCompletedOf(List(work.recover { case _ => () }, stopped.future))
        _  = stop()
        _ <- if (!db.reliable && Random.nextInt(3) == 0) {
               synchronized { waitingToRestart = waitingToRestart.updated(pid, node -> actor) }
               Future.unit
             } else gracefulStop(actor, 30.seconds)
        _ <- node.handled()
      } yield ()
    }

    private def incarnationsUntil(end: Deadline)(pid: PersistenceId): Future[Unit] =
      if (end.isOverdue()) Future.unit
      else incarnation(pid, Random.nextInt(6))(400.millis).flatMap(_ => incarnationsUntil(end)(pid))

    private val liveQuery = Source.fromGraph(
      new EventsByTagStage(
        tag,
        EventsByTagStage.Start(Uuids.startOf(System.currentTimeMillis() - 1000), usingOffset = false, Map.empty),
        endOffset = None,
        refreshInterval = Some(settings.querySettings.refreshInterval),
        db,
        settings.eventsByTagSettings,
        settings.querySettings
      )
    )

    /** The result tells what is wrong. */
    def run(): Future[Seq[String]] = {
      @volatile var delivered = Vector.empty[(PersistenceId, SequenceNr)]
      val (stop, query)       = liveQuery
        .viaMat(KillSwitches.single)(Keep.right)
        .toMat(Sink.foreach(row => delivered :+= row.persistenceId -> row.sequenceNr))(Keep.both)
        .run()

      def awaitDelivered(end: Deadline): Future[Unit] =
        if (deleted || end.isOverdue() || query.isCompleted || delivered.size >= pids.map(db.tagged(_).size).sum)
          Future.unit
        else pause(200).flatMap(_ => awaitDelivered(end))

      for {
        _ <- Future.traverse(pids)(incarnationsUntil(5.seconds.fromNow))
        _ <- pattern.after(1.second, system.scheduler)(Future.unit)
        _  = db.reliable = true
        _ <- Future.traverse(pids)(incarnation(_, writes = 2)(30.seconds))
        _ <- awaitDelivered(1.minute.fromNow)
        // Is something delivered twice?
        _      <- pattern.after(1.second, system.scheduler)(Future.unit)
        _       = stop.shutdown()
        failed <- query.map(_ => Nil).recover { case e => List(s"The query has failed: $e") }
      } yield failed ++ pids.flatMap(pid => problemsOf(pid, delivered.collect { case (`pid`, nr) => nr }))
    }

    private def problemsOf(pid: PersistenceId, delivered: Seq[SequenceNr]): Seq[String] = {
      val expected = db.tagged(pid)
      val numbered = expected.zipWithIndex.map { case (sequenceNr, i) => (i + 1L) -> sequenceNr }
      val stored   = db.stored(pid)
      List(
        Option.when(stored != numbered)(
          s"$pid has wrong numbers: ${stored.diff(numbered).take(20)} instead of ${numbered.diff(stored).take(20)}"
        ),
        Option.when(db.lastProgress(pid) != numbered.lastOption)(
          s"The progress of $pid is ${db.lastProgress(pid)} instead of ${numbered.lastOption}"
        ),
        Option.when(!deleted && !db.progressIsOrdered(pid))(s"Old progress of $pid can replace newer progress"),
        Option.when(!deleted && delivered != expected)(
          s"$pid: of ${expected.size} events, ${expected.diff(delivered).take(20)} have not been delivered, " +
            s"${delivered.diff(expected).take(20)} more than once. In order: ${delivered == delivered.sorted}"
        )
      ).flatten
    }
  }

  /** Runs many scenarios at the same time. */
  protected def check(maxClockDifference: Int, maxOldEvents: Int = 0, deleted: Boolean = false): Unit = {
    val scenarios = Vector.fill(40)(new Scenario(maxClockDifference, maxOldEvents, deleted))
    Await.result(Future.traverse(scenarios)(_.run()), 2.minutes).flatten shouldBe empty
  }
}

object TagsEndToEnd {
  private def config(bucketSize: BucketSize) = ConfigFactory.parseString(s"""
    pekko.loglevel = OFF
    pekko.persistence.scylladb {
      query.refresh-interval = 30ms
      events-by-tag {
        bucket-size = $bucketSize
        # Must be longer than a request takes, see reference.conf
        scanning-flush-interval = 450ms
        stop-tag-writer-when-idle = 50ms
        eventual-consistency-delay = 300ms
        gap-timeout = 20s
        back-track { interval = 50ms, period = 600ms, long-interval = 400ms, long-period = max }
        retries { min-backoff = 20ms, max-backoff = 100ms }
      }
    }
  """)
}

class TagsEndToEndSpec extends TagsEndToEnd("TagsEndToEndSpec", Day) {
  "A live query" must {
    "deliver every event once, when requests fail and persistent actors move" in check(maxClockDifference = 0)
    "deliver every event once, also when the clocks are different" in check(maxClockDifference = 200)
    "deliver every event once, also when many old events are repaired" in
      check(maxClockDifference = 200, maxOldEvents = 3000)
  }
}

/** Every hour is a time bucket of its own. A repair writes ten of them at a time, and can end after each time. */
class TagsEndToEndDeletedSpec extends TagsEndToEnd("TagsEndToEndDeletedSpec", Hour) {
  "Tag writes" must {
    "use every number once, also when the progress of old events has been deleted" in
      check(maxClockDifference = 0, maxOldEvents = 240, deleted = true)
  }
}

/** With the same clocks, because docs/differences.md names it as a limitation when they are different at that moment. */
class TagsEndToEndBucketsSpec extends TagsEndToEnd("TagsEndToEndBucketsSpec", Minute) {
  "A live query" must {
    "deliver every event once, also when a time bucket starts" in {
      // The persistent actors run for 5 seconds. A time bucket starts in the middle of that.
      awaitCond(System.currentTimeMillis() % 60000 >= 57500, 70.seconds, 50.millis)
      check(maxClockDifference = 0)
    }
  }
}
