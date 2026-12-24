# Differences from Pekko Persistence Cassandra

This project started from [Pekko Persistence Cassandra](https://github.com/apache/pekko-persistence-cassandra) 2.0.0. The
tables are the same. Most public classes and settings are too, but with other names, see [migration.md](migration.md). This
page lists what is different, and why.

## Other defaults

| Setting                                | Pekko Persistence Cassandra    | pekko-scylladb                                      |
| -------------------------------------- | ------------------------------ | --------------------------------------------------- |
| Driver                                 | Apache Cassandra Java driver   | ScyllaDB Java driver, which is aware of shards      |
| `replication-strategy`                 | `SimpleStrategy`               | `NetworkTopologyStrategy`, which works with tablets |
| Compaction                             | `SizeTieredCompactionStrategy` | `IncrementalCompactionStrategy`                     |
| Consistency of snapshots               | `ONE`                          | `QUORUM`                                            |
| A node that does not answer            | wait for the timeout           | also ask another node after 500 ms                  |
| Timeout of a request                   | 2 seconds                      | 11 seconds, the default of the ScyllaDB driver      |
| `journal.circuit-breaker.call-timeout` | 10 seconds                     | 60 seconds                                          |

**Replication.** ScyllaDB 2026.4 refuses new keyspaces with `SimpleStrategy` and tablets. With its default settings the
Cassandra plugin can't create its keyspaces there. On 2026.1 it can, but they don't use tablets.

**Snapshots.** A node that was down can miss the last snapshot. With `ONE` a recovery may ask only that node, and start from
an older snapshot. If the events in between have been deleted, the persistent actor loses them without any error. The
documentation of the Cassandra plugin warns about this, and shows how to set `QUORUM`. In our test of this plugin with `ONE`
and three nodes, 27 of 150 recoveries lost events in this way after a node was back.

**Hanging nodes.** A node can hang while its connections stay open. In our test of this plugin with three nodes, that
stopped all persistent actors for about a minute. The driver of the Cassandra plugin waits only 2 seconds for an answer, and
that of ScyllaDB 11 seconds, so it can differ there. The driver now sends a request to another node when there is no answer
after 500 ms (speculative execution). See the profiles in [reference.conf](../core/src/main/resources/reference.conf).

**Circuit breaker.** A recovery also writes tagged events that are missing. That can take longer than 10 seconds. After ten
of these recoveries the journal would refuse everything for a while.

## Problems that are solved

We have reproduced these with Pekko Persistence Cassandra 2.0.0 on ScyllaDB 2026.1.18 and 2026.4.2.

- **Lost events in `eventsByTag` after a large repair.** When a recovery has to write more than 1000 missing events to
  `tag_views`, some of them never arrive. After `truncateTagView`, a query found 2000 of 5000 events. Here the repair is done
  once, before the replay, and it waits for the writes.
- **Lost events in `eventsByTag` after `Recovery.none`** (typed: `Recovery.disabled`). New events are numbered from 1 again,
  and queries that have seen the older events drop them as duplicates.
- **`currentPersistenceIds` hangs when its query fails.** A live `persistenceIds` query stays open, but never delivers
  anything again. Here both fail, so that you can restart them.
- **`eventsByPersistenceId` never ends.** ScyllaDB returns empty pages when it reads more than 10,000 row tombstones. If the
  next partition has nothing else, the `current` query repeats the same question forever. The plugin's own deletes don't
  cause this, but deletes of single rows do.
- **`deleteSnapshots` deletes too much.** It ignores the `minTimestamp` of the criteria. So does loading a snapshot.
- **The replay uses the wrong profile.** Events are read with `query.read-profile`, not with the `read-profile` of the journal.
- **Events are read many times.** Without a row in `tag_scanning`, every replay batch after the first one starts from the
  first event again. 500 events in batches of 50 were 2,750 rows.
- **`rebuildTagViewForPersistenceIds` ends too early** when several persistence ids that share a tag are rebuilt at the same
  time, or it fails with a timeout.

Tests and a review found the following problems in code that comes from the Cassandra plugin, or from Pekko Connectors
Cassandra (the first two under "Connection"). We did not try to reproduce them with the original software.

### Events and snapshots

- A persistent actor that started while its old events were still being deleted could use their sequence numbers again. Then
  its new events were lost at the next start.
- `deleteMessages(Long.MaxValue)` also deleted events that were persisted after the request.
- When saving a snapshot failed, an older one with the same sequence number was deleted too. When two of them were saved one
  after the other, the older one could win. And `deleteSnapshots` could delete a snapshot that was saved after it.
- When the last snapshot could not be read, the recovery used an older one, even if the events in between had been deleted.
  Now the recovery fails, and you can try it again.
- A recovery did not notice when events were missing at the end of a replay batch, or were being deleted at that moment.
- A write that arrives late, for example because a node was hanging, could push an acknowledged event out of a recovery.
- When an actor sent many deletes at once, the circuit breaker of the journal opened for all actors. Now deletes that wait
  are merged into one. The setting `max-concurrent-deletes` is gone.

### Events by tag

- The position in `tag_scanning` could be ahead of the events that had been written. A recovery that started from a snapshot
  then skipped events, or used their numbers again.
- Queries drop an event when its number within the tag has been used before. That could also happen when a persistent actor
  started again during the repair of its tagged events, when the progress of a tag could not be saved, and after
  `Cleanup.deleteAll` with `neverUsePersistenceIdAgain = false`.
- One persistent actor could stop the journal for all others: with an empty tag, with another persistence id after a restart,
  or when two actors with the same persistence id were running.
- During a large repair, other persistent actors with the same tag had to wait so long that they were stopped.
- A tag write that failed was repeated without a pause.

### Clocks

Two clocks are never exactly the same. When a persistent actor moved to a node with a clock that is behind, its writes could
lose against older ones, also against writes of the first node that arrived late. After a delete it could not recover any
more, or later events were missing in `eventsByTag`. Such a query could also fail, or never deliver the first event of a
persistence id. Now newer values win, and queries expect a difference of the clocks up to `eventual-consistency-delay`.

An event can then have a higher offset than the ones after it. In that case its envelope gets a lower offset. An application
that goes on from there may get a few events again, but it doesn't miss any.

### Tools

- When the configuration of a second plugin was a copy of the first one, `Cleanup` and `Reconciliation` deleted data of the
  first one, until `plugin-location` was changed too, in the sections `cleanup` and `reconciler` of the copy. Even then
  `rebuildTagViewForPersistenceIds` read the events of the default plugin. Now the path of the plugin is all they need:
  `new Cleanup(system, "second-plugin")`.
- `Cleanup.deleteAll` left tagged events behind when they were older than `first-time-bucket`, or when the progress of the
  tag had not been saved. It failed for applications that only use the journal.
- When deleting tagged events failed half way, no recovery repaired the rest. Now a failed delete is tried again.
- The `operation-timeout` of `Cleanup` was not used for reads, and `rebuildAllPersistenceIds` ignored its profiles.

### Connection

- With `advanced.reconnect-on-init = true`, an actor system that ended while the database could not be reached left the
  driver running. So the JVM did not exit.
- With the same setting and Pekko Discovery, the plugin never asked for new addresses.
- Tables were not always created on a cluster or on a busy server, because a node did not know the new keyspace yet.

## Not included

- Support for Apache Cassandra 2.x and Azure Cosmos DB, and the migration from versions before 1.0.
- The materialized query control (`Control`, `fastForward`).
- `CassandraMetricsRegistry`. Use the metrics of the driver.
- The session of Pekko Connectors Cassandra, and its `CassandraSessionRegistry`. This plugin has a `ScyllaSession` of its own
  with nearly the same methods. You get it from a read journal: `queries.session`. It has no `close()`, because the plugin
  uses it too, and no `serverMetaData`, `executeWriteBatch` (use `executeWrite`) and `select` with a `Future`. If you have
  your own `session-provider`, it must implement `CqlSessionProvider` of this plugin.
- Settings that had no effect, like `query.max-buffer-size`.

`Cleanup` and `Reconciliation` have no `close()`. They share the session of the plugin.

## Good to know

These also apply to the Cassandra plugin. But it has more problems when clocks differ, and when a sequence number is used
twice, see above.

- **One persistence id, one actor.** When two actors with the same persistence id run at the same time, a recovery keeps the
  events of the newer one.
- **`eventsByPersistenceId` can deliver an event that was never acknowledged.** When a write fails, the persistent actor
  stops, but the event may still arrive later. By then another event can have the same sequence number. A recovery
  recognizes this, and the query delivers both.
- **A recovery doesn't recognize it when several events were persisted at once (`persistAll`), and these cross the boundary of
  a partition.** Then it drops the newer events. This is rare: with the default settings there is such a boundary once in
  500,000 events, and the write must arrive after the next incarnation has persisted events.
- **Don't delete events with your own statements.** The plugin remembers in the `metadata` table up to where events have been
  deleted. Without that, a recovery that looks for missing tag writes waits for the first event, and fails. If you have to do
  it, set `deleted_to` in that table to the last sequence number that you have deleted.
- **Event adapters should not throw exceptions.** A classic persistent actor goes on after that, but its sequence number is
  lost. The next recovery finds that an event is missing, and fails. Stop the actor in `onPersistRejected`, or set
  `gap-free-sequence-numbers = off`.
- **Clocks should not differ by more than `eventual-consistency-delay`** (5 seconds). If they do, `eventsByTag` may not find
  the events of a persistence id that has moved to another node. When the clocks differ at the moment that a new time bucket
  starts, a smaller difference can be too much.
- **An `eventsByTag` query with an offset doesn't know the persistence ids that had no event since then.** When it sees one for
  the first time, it doesn't look for earlier events that are late. Use `new-persistence-id-scan-timeout` to change that.
- **Running `eventsByTag` queries miss old events that get their tags later,** for example when you enable `events-by-tag` for
  existing events. They look back two time buckets. Start them again from the beginning after that.
- **Tagged events need a running persistent actor.** When something else writes them, like the internal `EventWriter` of Pekko
  Persistence Typed, `eventsByTag` finds them after the persistent actor has started again.
