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

package com.naturaltransformation.pekko.scylladb.schema

import java.util.Locale
import java.util.concurrent.TimeUnit

import scala.jdk.CollectionConverters._

import com.typesafe.config.Config

/**
 * INTERNAL API: options of a table that are used when it is created.
 *
 * @param compaction options of the compaction strategy, including the class
 * @param tombstoneGcMode when ScyllaDB may drop tombstones. `None` leaves it to the server.
 * @param timeToLiveSeconds after how many seconds rows expire, if they do
 */
private[scylladb] final case class TableOptions(
  compaction: Map[String, String],
  gcGraceSeconds: Long,
  tombstoneGcMode: Option[String],
  timeToLiveSeconds: Option[Long]
) {

  /** The options after the `WITH` keyword. */
  def cql: String = {
    val (className, options) = compaction.toList.sorted.partition(_._1 == "class")
    val compactionOptions    = Cql.map((className ++ options).map { case (key, value) => key -> Cql.literal(value) })
    List(
      Some(s"gc_grace_seconds = $gcGraceSeconds"),
      tombstoneGcMode.map(mode => s"tombstone_gc = ${Cql.map(List("mode" -> Cql.literal(mode)))}"),
      timeToLiveSeconds.map(seconds => s"default_time_to_live = $seconds"),
      Some(s"compaction = $compactionOptions")
    ).flatten.mkString("\n  AND ")
  }
}

private[scylladb] object TableOptions {

  private val TombstoneGcModes = Set("timeout", "repair", "disabled", "immediate")

  /**
   * Reads the table options from a config section.
   *
   * The compaction options are not checked here, but passed on as they are. ScyllaDB rejects options that it
   * doesn't know, and a list in this library would not keep up with the server.
   *
   * @param compactionPath where the compaction options are in the section
   */
  def apply(config: Config, compactionPath: String): TableOptions = {
    val compaction = config.getConfig(compactionPath)
    require(compaction.hasPath("class"), s"$compactionPath must have a class")
    TableOptions(
      // A configuration sets an option to null to remove it, when it inherits the options of another one.
      compaction
        .root()
        .unwrapped()
        .asScala
        .collect { case (key, value) if value != null => key -> value.toString }
        .toMap,
      config.getLong("gc-grace-seconds"),
      tombstoneGcMode(config.getString("tombstone-gc-mode")),
      Option.when(config.hasPath("time-to-live"))(config.getDuration("time-to-live", TimeUnit.SECONDS))
    )
  }

  private def tombstoneGcMode(setting: String): Option[String] =
    setting.toLowerCase(Locale.ROOT) match {
      case "default"                               => None
      case mode if TombstoneGcModes.contains(mode) => Some(mode)
      case other                                   =>
        throw new IllegalArgumentException(
          s"tombstone-gc-mode must be default or one of ${TombstoneGcModes.toList.sorted.mkString(", ")}, but was [$other]"
        )
    }
}
