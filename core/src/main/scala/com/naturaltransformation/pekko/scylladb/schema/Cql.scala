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

/*
 * validIdentifier is based on validateKeyspaceName and validateTableName in PluginSettings.scala
 * of the Apache Pekko project, which was derived from Akka. It has been changed for ScyllaDB.
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Copyright (C) 2016-2020 Lightbend Inc. <https://www.lightbend.com>
 */

package com.naturaltransformation.pekko.scylladb.schema

/** INTERNAL API: helpers to build CQL text. Only for schema statements, which can't have bind parameters. */
private[scylladb] object Cql {

  // Letters, digits and underscores, starting with a letter. That is also the rule of ScyllaDB for quoted names, except
  // that those can start with any of these characters. And quotes make a name case-sensitive.
  private val Identifier = """[a-zA-Z][a-zA-Z0-9_]{0,191}|"[a-zA-Z0-9_]{1,192}""""

  /** Returns the name of a keyspace or table if it is valid, and throws an `IllegalArgumentException` otherwise. */
  def validIdentifier(kind: String, name: String): String = {
    require(
      name.matches(Identifier),
      s"Invalid $kind name [$name]. It must start with a letter and may have up to 192 letters, digits and " +
        "underscores. Put it in double quotes to make it case-sensitive, or if it starts with something else."
    )
    name
  }

  /** A CQL string literal. */
  def literal(value: Any): String = s"'${value.toString.replace("'", "''")}'"

  /** A CQL map literal. */
  def map(entries: Iterable[(String, String)]): String =
    entries.map { case (key, value) => s"${literal(key)}: $value" }.mkString("{", ", ", "}")
}
