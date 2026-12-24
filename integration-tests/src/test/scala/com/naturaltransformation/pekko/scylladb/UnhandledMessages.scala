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

package com.naturaltransformation.pekko.scylladb

import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._

import org.apache.pekko.actor.{Actor, ActorSystem, Props, UnhandledMessage}

/**
 * Finds messages that an actor of the plugin doesn't handle.
 *
 * Such a mistake does no visible harm. For example, a tag writer that ignores its receive timeout just never stops.
 */
final class UnhandledMessages {
  private val messages = new ConcurrentLinkedQueue[UnhandledMessage]

  def collectFrom(system: ActorSystem): Unit = {
    val listener = system.actorOf(Props(new Actor {
      override def receive: Receive = { case message: UnhandledMessage => messages.add(message) }
    }))
    system.eventStream.subscribe(listener, classOf[UnhandledMessage])
  }

  def ofPlugin: List[UnhandledMessage] =
    messages.asScala.toList.filter(_.recipient.path.toString.contains("pekko.persistence.scylladb"))
}
