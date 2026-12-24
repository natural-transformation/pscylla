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

package com.naturaltransformation.pekko.scylladb.journal

import scala.concurrent.duration._

import org.apache.pekko.testkit.TestProbe

class PubSubThrottlerSpec extends TagWriterFixture {

  private val interval = 5.seconds

  "PubSubThrottler" must {

    "eat up duplicate messages that arrive within the same [interval] window" in {
      val delegate  = TestProbe()
      val throttler = system.actorOf(PubSubThrottler.props(delegate.ref, interval))

      (1 to 3).foreach(_ => throttler ! "hello")
      delegate.expectMsg("hello")
      // Only first "hello" makes it through during the first interval.
      timePasses(interval - 1.milli, throttler)
      delegate.expectNoMessage(100.millis)

      // Eventually, the interval will roll over and forward ONE further hello.
      timePasses(1.milli, throttler)
      delegate.expectMsg("hello")
      timePasses(interval, throttler)
      delegate.expectNoMessage(100.millis)

      throttler ! "hello"
      delegate.expectMsg("hello")
    }

    "allow differing messages to pass through within the same [interval] window" in {
      val delegate  = TestProbe()
      val throttler = system.actorOf(PubSubThrottler.props(delegate.ref, interval))
      throttler ! "hello"
      throttler ! "world"
      delegate.expectMsg("hello")
      delegate.expectMsg("world")
      timePasses(interval, throttler)
      delegate.expectNoMessage(100.millis)
    }

    "keep the senders of the messages" in {
      val delegate       = TestProbe()
      val List(a, b, c)  = List.fill(3)(TestProbe())
      val throttler      = system.actorOf(PubSubThrottler.props(delegate.ref, interval))
      List(a, b, b, c).foreach(sender => throttler.tell("hello", sender.ref))
      delegate.expectMsg("hello")
      delegate.lastSender shouldBe a.ref

      timePasses(interval, throttler)
      val senders = List.fill(2) {
        delegate.expectMsg("hello")
        delegate.lastSender
      }
      senders should contain theSameElementsAs List(b.ref, c.ref)
      delegate.expectNoMessage(50.millis)
    }
  }
}
