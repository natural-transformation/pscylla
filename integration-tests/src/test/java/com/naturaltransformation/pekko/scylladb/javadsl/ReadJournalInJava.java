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

import com.naturaltransformation.pekko.scylladb.query.javadsl.ScyllaReadJournal;
import java.util.List;
import org.apache.pekko.Done;
import org.apache.pekko.NotUsed;
import org.apache.pekko.actor.ActorSystem;
import org.apache.pekko.persistence.query.EventEnvelope;
import org.apache.pekko.persistence.query.NoOffset;
import org.apache.pekko.persistence.query.Offset;
import org.apache.pekko.persistence.query.PersistenceQuery;
import org.apache.pekko.persistence.query.TimeBasedUUID;
import org.apache.pekko.stream.javadsl.Sink;
import org.apache.pekko.stream.javadsl.Source;

/** Uses the queries as an application in Java does. The events are e-1, e-2 and e-3. */
public final class ReadJournalInJava {

  private final ActorSystem system;
  private final ScyllaReadJournal queries;

  public ReadJournalInJava(ActorSystem system) {
    this.system = system;
    this.queries =
        PersistenceQuery.get(system)
            .getReadJournalFor(ScyllaReadJournal.class, ScyllaReadJournal.Identifier());
  }

  private List<Object> eventsOf(Source<EventEnvelope, NotUsed> source) throws Exception {
    return await(source.map(EventEnvelope::event).runWith(Sink.seq(), system));
  }

  public void initialize() throws Exception {
    equal(Done.getInstance(), await(queries.initialize()));
  }

  public void eventsByPersistenceId(String persistenceId) throws Exception {
    equal(
        List.of("e-1", "e-2", "e-3"),
        eventsOf(queries.currentEventsByPersistenceId(persistenceId, 0, Long.MAX_VALUE)));
    equal(List.of("e-2"), eventsOf(queries.currentEventsByPersistenceId(persistenceId, 2, 2)));
    // The live query goes on when there are no more events.
    equal(
        List.of("e-2", "e-3"),
        eventsOf(queries.eventsByPersistenceId(persistenceId, 2, Long.MAX_VALUE).take(2)));
  }

  public void eventsByTag(String tag) throws Exception {
    List<EventEnvelope> all =
        await(queries.currentEventsByTag(tag, NoOffset.getInstance()).runWith(Sink.seq(), system));
    equal(List.of("e-1", "e-2", "e-3"), all.stream().map(EventEnvelope::event).toList());
    equal(
        List.of("e-1", "e-2", "e-3"), eventsOf(queries.eventsByTag(tag, Offset.noOffset()).take(3)));

    // Go on after the second event.
    TimeBasedUUID offset = (TimeBasedUUID) all.get(1).offset();
    equal(List.of("e-3"), eventsOf(queries.currentEventsByTag(tag, offset)));
    equal(List.of("e-3"), eventsOf(queries.eventsByTag(tag, offset).take(1)));

    // An offset for a time includes the events of that millisecond.
    long time = queries.timestampFrom(offset);
    equal(all.get(1).timestamp(), time);
    List<Object> sinceThen =
        eventsOf(queries.currentEventsByTag(tag, queries.timeBasedUUIDFrom(time)));
    equal(true, sinceThen.containsAll(List.of("e-2", "e-3")));
    equal(queries.timeBasedUUIDFrom(time), Offset.timeBasedUUID(queries.offsetUuid(time)));

    // 0 is the beginning of time.
    equal(Offset.noOffset(), queries.timeBasedUUIDFrom(0));
    equal(queries.firstOffset(), queries.offsetUuid(0));
  }

  public void persistenceIds(String persistenceId) throws Exception {
    equal(
        List.of(persistenceId),
        await(
            queries
                .currentPersistenceIds()
                .filter(persistenceId::equals)
                .runWith(Sink.seq(), system)));
    equal(
        persistenceId,
        await(
            queries.persistenceIds().filter(persistenceId::equals).runWith(Sink.head(), system)));
  }
}
