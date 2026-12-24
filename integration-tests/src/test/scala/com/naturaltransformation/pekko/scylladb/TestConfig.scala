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

import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.UUID

import scala.util.Try

import com.typesafe.config.{Config, ConfigFactory}

/** Configuration of the integration tests. */
object TestConfig {

  /** A name that no other suite uses, also when several test runs share a server. */
  def uniqueKeyspace(suite: Class[?]): String = {
    val suffix = UUID.randomUUID().toString.take(8)
    s"${suite.getSimpleName.replaceAll("[^a-zA-Z0-9]", "").take(35)}_$suffix".toLowerCase
  }

  /** Queries without offset walk through all time buckets from here. So don't start in 2015, as the default does. */
  private def recentTimeBucket: String =
    DateTimeFormatter.ofPattern("yyyyMMdd'T'HH:mm").format(java.time.LocalDateTime.now(ZoneOffset.UTC).minusMinutes(5))

  /** Uses the plugin with a journal and a snapshot store in the given keyspace. */
  def forKeyspace(keyspace: String): Config =
    ConfigFactory.parseString(s"""
      pekko {
        loglevel = DEBUG
        loggers = ["org.apache.pekko.testkit.TestEventListener"]
        actor {
          allow-java-serialization = on
          warn-about-java-serializer-usage = off
        }
        persistence {
          journal.plugin = "pekko.persistence.scylladb.journal"
          snapshot-store.plugin = "pekko.persistence.scylladb.snapshot"
          scylladb {
            journal {
              keyspace = $keyspace
              keyspace-autocreate = true
              tables-autocreate = true
              circuit-breaker.call-timeout = 30s
            }
            snapshot {
              keyspace = ${keyspace}_s
              keyspace-autocreate = true
              tables-autocreate = true
            }
            query.refresh-interval = 500ms
            events-by-tag {
              first-time-bucket = "$recentTimeBucket"
              eventual-consistency-delay = 200ms
            }
          }
        }
        test {
          single-expect-default = 20s
          filter-leeway = 20s
        }
      }
      datastax-java-driver {
        basic {
          contact-points = ["${ScyllaDb.contactPoint}"]
          load-balancing-policy.local-datacenter = datacenter1
          request.timeout = 30s
        }
        advanced {
          connection {
            # Be patient. The machine that runs the tests can be busy.
            connect-timeout = 30s
            init-query-timeout = 30s
            # The shard-aware port of the container is not mapped to the same port on the host.
            advanced-shard-awareness.enabled = false
          }
          control-connection.timeout = 30s
          heartbeat.timeout = 30s
        }
      }
    """)

  /** Tries it three times. A busy server may not answer in time, and that must not fail a suite. */
  def dropKeyspace(keyspace: String): Unit =
    List(keyspace, s"${keyspace}_s").foreach { name =>
      def drop(): Try[Any] = Try(ScyllaDb.session.execute(s"DROP KEYSPACE IF EXISTS $name"))
      drop().orElse(drop()).orElse(drop()).failed.foreach(e => println(s"Could not drop the keyspace $name: $e"))
    }
}
