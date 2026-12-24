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

package com.naturaltransformation.pekko.scylladb.serialization

import java.io.NotSerializableException
import java.nio.charset.StandardCharsets.UTF_8

import scala.concurrent.Future

import com.typesafe.config.{Config, ConfigFactory}

import org.apache.pekko.actor.ExtendedActorSystem
import org.apache.pekko.serialization.{AsyncSerializer, Serialization, Serializer, SerializerWithStringManifest}

/** Events with the kinds of serializers that applications have. */
object TestSerializers {

  /** The manifest tells the version of the format. */
  final case class Versioned(text: String)

  /** Has an asynchronous serializer. That one can, for example, get a key from another service. */
  final case class Encrypted(text: String)

  /** The manifest is the name of the class. */
  final case class ByClass(text: String)

  /** Can be written, but reading it fails. */
  final case class Unreadable(text: String)

  /** Can't even be written. */
  final case class Unwritable(text: String)

  /** Is read as the name of the thread that reads it. */
  case object ThreadName

  val ReadError  = "This can't be read"
  val WriteError = "This can't be written"

  val VersionedId = 7001

  /**
   * Serializers of events with actor references need this information, or else the references don't work on other nodes.
   */
  private def checkTransportInformation(system: ExtendedActorSystem): Unit =
    require(Serialization.getCurrentTransportInformation().system eq system)

  class VersionedSerializer(system: ExtendedActorSystem) extends SerializerWithStringManifest {
    override def identifier: Int = VersionedId

    override def manifest(o: AnyRef): String = o match {
      case _: Versioned  => "v2"
      case _: Unreadable => "unreadable"
      case _: Unwritable => "unwritable"
      case ThreadName    => "thread"
      case other         => throw new NotSerializableException(other.getClass.getName)
    }

    override def toBinary(o: AnyRef): Array[Byte] = {
      checkTransportInformation(system)
      o match {
        case Versioned(text)  => text.getBytes(UTF_8)
        case Unreadable(text) => text.getBytes(UTF_8)
        case ThreadName       => Array.emptyByteArray
        case _                => throw new IllegalStateException(WriteError)
      }
    }

    override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef = {
      checkTransportInformation(system)
      manifest match {
        case "v2"     => Versioned(new String(bytes, UTF_8))
        case "v1"     => Versioned("old " + new String(bytes, UTF_8))
        case "thread" => Thread.currentThread.getName
        case _        => throw new IllegalStateException(ReadError)
      }
    }
  }

  class EncryptedSerializer(system: ExtendedActorSystem) extends SerializerWithStringManifest with AsyncSerializer {
    import system.dispatcher
    override def identifier: Int             = 7002
    override def manifest(o: AnyRef): String = "encrypted"

    override def toBinaryAsync(o: AnyRef): Future[Array[Byte]] = {
      checkTransportInformation(system)
      Future(o.asInstanceOf[Encrypted].text.reverse.getBytes(UTF_8))
    }

    override def fromBinaryAsync(bytes: Array[Byte], manifest: String): Future[AnyRef] = {
      checkTransportInformation(system)
      Future(
        if (manifest == "encrypted") Encrypted(new String(bytes, UTF_8).reverse)
        else throw new IllegalStateException(ReadError)
      )
    }

    // These would block a thread.
    override def toBinary(o: AnyRef): Array[Byte]                         = throw new UnsupportedOperationException
    override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef = throw new UnsupportedOperationException
  }

  class ByClassSerializer(system: ExtendedActorSystem) extends Serializer {
    override def identifier: Int          = 7003
    override def includeManifest: Boolean = true

    override def toBinary(o: AnyRef): Array[Byte] = {
      checkTransportInformation(system)
      o.asInstanceOf[ByClass].text.getBytes(UTF_8)
    }

    override def fromBinary(bytes: Array[Byte], manifest: Option[Class[?]]): AnyRef = {
      checkTransportInformation(system)
      require(manifest.contains(classOf[ByClass]))
      ByClass(new String(bytes, UTF_8))
    }
  }

  val config: Config = {
    def name(c: Class[?]): String = s"\"${c.getName}\""
    ConfigFactory.parseString(s"""
      pekko.actor {
        serializers {
          test-versioned = ${name(classOf[VersionedSerializer])}
          test-encrypted = ${name(classOf[EncryptedSerializer])}
          test-by-class  = ${name(classOf[ByClassSerializer])}
        }
        serialization-bindings {
          ${name(classOf[Versioned])}  = test-versioned
          ${name(classOf[Unreadable])} = test-versioned
          ${name(classOf[Unwritable])} = test-versioned
          ${name(ThreadName.getClass)} = test-versioned
          ${name(classOf[Encrypted])}  = test-encrypted
          ${name(classOf[ByClass])}    = test-by-class
        }
      }
    """)
  }
}
