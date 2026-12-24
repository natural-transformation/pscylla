/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file was part of the Apache Pekko project, which was derived from Akka.
 * It has been changed for ScyllaDB by the pekko-scylladb project, which is
 * not affiliated with the Apache Software Foundation.
 */

/*
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pekko.scylladb

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}

import com.naturaltransformation.pekko.scylladb.EventsByTagSettings.RetrySettings

import org.apache.pekko.actor.{ActorSystem, Scheduler}
import org.apache.pekko.testkit.{TestKit, TestProbe}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike

class RetriesSpec
    extends TestKit(ActorSystem("RetriesSpec"))
    with AnyWordSpecLike
    with ScalaFutures
    with BeforeAndAfterAll
    with Matchers {

  private implicit val scheduler: Scheduler = system.scheduler
  private implicit val ec: ExecutionContext = system.dispatcher

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(30, Seconds), interval = Span(20, Millis))

  override protected def afterAll(): Unit = {
    super.afterAll()
    TestKit.shutdownActorSystem(system)
  }

  private def settings(attempts: Int): RetrySettings = RetrySettings(attempts, 1.milli, 2.millis, 0.1)

  /** Fails with "cats 1", "cats 2" and so on, until the given number of failures is reached. */
  private class Attempts(failures: Int) extends (() => Future[String]) {
    @volatile var called                 = 0
    override def apply(): Future[String] = {
      called += 1
      if (called <= failures) Future.failed(new RuntimeException(s"cats $called")) else Future.successful("dogs")
    }
  }

  "Retries" should {
    "retry N number of times" in {
      val failProbe = TestProbe()
      val attempts  = new Attempts(failures = Int.MaxValue)
      val result    = Retries.retry(settings(3), (_, exc, _) => failProbe.ref ! exc)(attempts).failed.futureValue
      attempts.called shouldEqual 3
      result.getMessage shouldEqual "cats 3"
      failProbe.expectMsgType[RuntimeException].getMessage shouldEqual "cats 1"
      failProbe.expectMsgType[RuntimeException].getMessage shouldEqual "cats 2"
      failProbe.expectNoMessage(100.millis)
    }

    "stop at the first success" in {
      val attempts = new Attempts(failures = 2)
      Retries.retry(settings(10), (_, _, _) => ())(attempts).futureValue shouldEqual "dogs"
      attempts.called shouldEqual 3
    }

    "have no limit with -1" in {
      val attempts = new Attempts(failures = 200)
      Retries.retry(settings(-1), (_, _, _) => ())(attempts).futureValue shouldEqual "dogs"
      attempts.called shouldEqual 201
    }

    "try only once with 1" in {
      val attempts = new Attempts(failures = Int.MaxValue)
      val result   = Retries.retry(settings(1), (_, _, _) => fail("There is no next attempt."))(attempts)
      result.failed.futureValue.getMessage shouldEqual "cats 1"
      attempts.called shouldEqual 1
    }

    "reject other numbers of attempts" in {
      List(0, -2).foreach { number =>
        val failure = the[IllegalArgumentException] thrownBy
          Retries.retry(settings(number), (_, _, _) => ())(new Attempts(failures = 0))
        failure.getMessage should include(s"Attempts must be -1 or greater than 0. Got $number")
      }
    }

    "also retry when an attempt throws instead of returning a failed Future" in {
      @volatile var called = 0
      val result           = Retries.retry(settings(3), (_, _, _) => ()) { () =>
        called += 1
        if (called < 3) throw new IllegalStateException("session is closed") else Future.successful("dogs")
      }
      result.futureValue shouldEqual "dogs"
    }

    "wait twice as long after every failure, up to the maximum" in {
      val failProbe = TestProbe()
      val backoff   = RetrySettings(attempts = 7, minBackoff = 2.millis, maxBackoff = 20.millis, randomFactor = 0)
      Retries
        .retry(backoff, (number, _, delay) => failProbe.ref ! number -> delay)(new Attempts(failures = 6))
        .futureValue shouldEqual "dogs"
      failProbe.receiveN(6) shouldEqual
        List(1 -> 2.millis, 2 -> 4.millis, 3 -> 8.millis, 4 -> 16.millis, 5 -> 20.millis, 6 -> 20.millis)
    }

    "add at most the random factor to the delay" in {
      val failProbe = TestProbe()
      val backoff   = RetrySettings(attempts = -1, minBackoff = 1.milli, maxBackoff = 1.milli, randomFactor = 0.5)
      Retries
        .retry(backoff, (_, _, delay) => failProbe.ref ! delay)(new Attempts(failures = 100))
        .futureValue shouldEqual "dogs"
      val delays = failProbe.receiveN(100).map(_.asInstanceOf[FiniteDuration])
      delays.foreach { delay =>
        delay should be >= 1.milli
        delay should be <= 1500.micros
      }
      delays.distinct.size should be > 1
    }
  }
}
