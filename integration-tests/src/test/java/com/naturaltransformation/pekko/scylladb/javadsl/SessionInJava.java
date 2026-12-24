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

import static com.naturaltransformation.pekko.scylladb.javadsl.Check.await;
import static com.naturaltransformation.pekko.scylladb.javadsl.Check.equal;

import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.naturaltransformation.pekko.scylladb.session.javadsl.ScyllaSession;
import java.util.List;
import java.util.Optional;
import org.apache.pekko.Done;
import org.apache.pekko.actor.ActorSystem;
import org.apache.pekko.stream.javadsl.Sink;

/** Uses the session for tables of the application, as an application in Java does. */
public final class SessionInJava {

  private SessionInJava() {}

  /**
   * @param table a table that doesn't exist yet
   */
  public static void useTable(ActorSystem system, ScyllaSession session, String table)
      throws Exception {
    equal(
        Done.getInstance(),
        await(session.executeDDL("CREATE TABLE " + table + " (id int PRIMARY KEY, name text)")));

    // Statements with values
    String insert = "INSERT INTO " + table + " (id, name) VALUES (?, ?)";
    equal(Done.getInstance(), await(session.executeWrite(insert, 1, "one")));
    PreparedStatement prepared = await(session.prepare(insert));
    equal(Done.getInstance(), await(session.executeWrite(prepared.bind(2, "two"))));

    // One row
    String selectById = "SELECT name FROM " + table + " WHERE id = ?";
    Optional<Row> one = await(session.selectOne(selectById, 1));
    equal("one", one.get().getString("name"));
    equal(Optional.empty(), await(session.selectOne(selectById, 3)));
    Row two = await(session.selectOne(SimpleStatement.newInstance(selectById, 2))).get();
    equal("two", two.getString("name"));

    // A list of rows
    String selectByIds = "SELECT id FROM " + table + " WHERE id IN (?, ?)";
    List<Row> rows = await(session.selectAll(selectByIds, 1, 2));
    equal(List.of(1, 2), rows.stream().map(row -> row.getInt("id")).sorted().toList());
    SimpleStatement selectAll = SimpleStatement.newInstance("SELECT * FROM " + table);
    equal(2, await(session.selectAll(selectAll)).size());
    // No values at all
    equal(2, await(session.selectAll("SELECT * FROM " + table)).size());

    // A stream of rows
    equal(
        List.of("one"),
        await(
            session
                .select(selectById, 1)
                .map(row -> row.getString("name"))
                .runWith(Sink.seq(), system)));
    equal(2, await(session.select(selectAll).runWith(Sink.seq(), system)).size());

    // Everything else is possible with the driver.
    String keyspace = table.substring(0, table.indexOf('.'));
    equal(
        true,
        await(session.underlying())
            .execute("SELECT * FROM system_schema.keyspaces WHERE keyspace_name = ?", keyspace)
            .iterator()
            .hasNext());
  }
}
