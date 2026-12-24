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

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.ConcurrentLinkedQueue

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future, Promise}

import org.apache.pekko.actor.ExtendedActorSystem
import org.apache.pekko.pattern.after
import org.apache.pekko.serialization.{AsyncSerializer, Serialization, SerializerWithStringManifest}

/** Events with serializers that do something special. */
object SpecialEvents {

  /** Its serializer has a manifest, and can also read an older format. */
  final case class Versioned(text: String)

  /** Its serializer works asynchronously. */
  final case class Async(nr: Int)

  /** Its serializer can't write it. */
  final case class Unwritable(asynchronously: Boolean)

  /** Its serializer can write it, but not read it. */
  case object Unreadable

  /** There is no serializer for it. It doesn't extend `Serializable`. */
  final class WithoutSerializer

  /** Configures the serializers. */
  val config: String = {
    val events = "com.naturaltransformation.pekko.scylladb.journal.SpecialEvents$"
    s"""
      pekko.actor {
        serializers {
          versioned = "${classOf[VersionedSerializer].getName}"
          async = "${classOf[ManualSerializer].getName}"
          broken = "${classOf[BrokenSerializer].getName}"
        }
        serialization-bindings {
          "${events}Versioned" = versioned
          "${events}Async" = async
          "${events}Unwritable" = broken
          "${events}Unreadable$$" = broken
        }
      }
    """
  }
}

class VersionedSerializer extends SerializerWithStringManifest {
  import SpecialEvents.Versioned

  override def identifier: Int = VersionedSerializer.Id

  override def manifest(o: AnyRef): String = VersionedSerializer.CurrentManifest

  override def toBinary(o: AnyRef): Array[Byte] = o match {
    case Versioned(text) => text.getBytes(UTF_8)
    case other           => throw new IllegalArgumentException(s"Unexpected $other")
  }

  override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef = manifest match {
    case VersionedSerializer.CurrentManifest => Versioned(new String(bytes, UTF_8))
    case VersionedSerializer.OldManifest     => Versioned("old " + new String(bytes, UTF_8))
  }
}

object VersionedSerializer {
  val Id              = 770001
  val OldManifest     = "v1"
  val CurrentManifest = "v2"
}

/** An asynchronous serializer that must not be called in any other way, because that would block a thread. */
abstract class OnlyAsyncSerializer extends SerializerWithStringManifest with AsyncSerializer {
  final override def toBinary(o: AnyRef): Array[Byte] = throw new UnsupportedOperationException("not asynchronous")

  final override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef =
    throw new UnsupportedOperationException("not asynchronous")
}

/** Waits with every event that it writes until the test allows it. When it reads events, some take longer than others. */
class ManualSerializer(system: ExtendedActorSystem) extends OnlyAsyncSerializer {
  import SpecialEvents.Async
  import system.dispatcher

  override def identifier: Int = 770002

  override def manifest(o: AnyRef): String = "async"

  override def toBinaryAsync(o: AnyRef): Future[Array[Byte]] = {
    // Serializers of actor refs need this. It throws an exception when it isn't set.
    Serialization.getCurrentTransportInformation()
    o match {
      case Async(nr) =>
        val permission = Promise[Unit]()
        ManualSerializer.waiting.add(permission)
        permission.future.map(_ => nr.toString.getBytes(UTF_8))
      case other => throw new IllegalArgumentException(s"Unexpected $other")
    }
  }

  override def fromBinaryAsync(bytes: Array[Byte], manifest: String): Future[AnyRef] = {
    Serialization.getCurrentTransportInformation()
    val nr = new String(bytes, UTF_8).toInt
    // Every third event takes longer, so that the next ones are ready before it.
    after(if (nr % 3 == 0) 30.millis else 1.milli)(Future.successful(Async(nr)))(system)
  }
}

object ManualSerializer {

  /** An event is written when its promise is completed. */
  val waiting = new ConcurrentLinkedQueue[Promise[Unit]]
}

class BrokenSerializer(system: ExtendedActorSystem) extends OnlyAsyncSerializer {
  import SpecialEvents._

  private implicit val ec: ExecutionContext = system.dispatcher

  override def identifier: Int = 770003

  override def manifest(o: AnyRef): String = "broken"

  override def toBinaryAsync(o: AnyRef): Future[Array[Byte]] = o match {
    case Unreadable        => Future.successful(Array.emptyByteArray)
    case Unwritable(true)  => Future(throw new IllegalStateException("can't write this"))
    case Unwritable(false) => throw new IllegalStateException("can't write this")
    case other             => throw new IllegalArgumentException(s"Unexpected $other")
  }

  override def fromBinaryAsync(bytes: Array[Byte], manifest: String): Future[AnyRef] =
    Future.failed(new IllegalStateException("can't read this"))
}
