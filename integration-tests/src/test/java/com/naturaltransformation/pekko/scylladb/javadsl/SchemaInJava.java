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

package com.naturaltransformation.pekko.scylladb.javadsl;

import com.naturaltransformation.pekko.scylladb.ScyllaSchema;
import java.util.ArrayList;
import java.util.List;
import org.apache.pekko.actor.ActorSystem;

/** Prints the statements that create the tables, for example. */
public final class SchemaInJava {

  private SchemaInJava() {}

  public static List<String> allStatements(ActorSystem system) {
    ScyllaSchema schema = new ScyllaSchema(system);
    List<String> statements = new ArrayList<>();
    statements.add(schema.createJournalKeyspaceStatement());
    statements.addAll(schema.getCreateJournalTablesStatements());
    statements.add(schema.createSnapshotKeyspaceStatement());
    statements.addAll(schema.getCreateSnapshotTablesStatements());
    return statements;
  }
}
