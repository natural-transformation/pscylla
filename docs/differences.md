# Differences from Pekko Persistence Cassandra

This project started from [Pekko Persistence Cassandra](https://github.com/apache/pekko-persistence-cassandra) 2.0.0. The
tables, the public classes and most settings are the same. This page lists what is different, and why.

## Other defaults

| Setting                          | Pekko Persistence Cassandra      | pekko-scylladb                                      |
| -------------------------------- | -------------------------------- | --------------------------------------------------- |
| Driver                           | Apache Cassandra Java driver     | ScyllaDB Java driver, which is aware of shards      |
| `replication-strategy`           | `SimpleStrategy`                 | `NetworkTopologyStrategy`, which works with tablets |
| Compaction                       | `SizeTieredCompactionStrategy`   | `IncrementalCompactionStrategy`                     |
| Consistency of snapshots         | `ONE`                            | `QUORUM`                                            |
| A node that does not answer      | wait for the timeout             | also ask another node after 500 ms                  |

**Replication.** ScyllaDB 2026.4 refuses new keyspaces with `SimpleStrategy` and tablets. With its default settings the
Cassandra plugin can't create its keyspaces there. On 2026.1 it can, but they don't use tablets.

**Snapshots.** A node that was down can miss the last snapshot. With `ONE` a recovery may ask only that node, and start from
an older snapshot. If the events in between have been deleted, the persistent actor loses them without any error. In our
test with three nodes, 27 of 150 recoveries lost events in this way after a node was back.

**Hanging nodes.** A node can hang while its connections stay open. In our test with three nodes, that stopped all
persistent actors for about a minute. The driver now sends a request to another node when there is no answer after 500 ms
(speculative execution). See the profiles in [reference.conf](../core/src/main/resources/reference.conf).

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

Our tests also found these problems, in code that comes from the Cassandra plugin. We did not try to reproduce them there.

- A write that arrives late, for example because a node was hanging, could push an acknowledged event out of a recovery.
- The position in `tag_scanning` could be ahead of the events that had been written. The next recovery then skipped events,
  or used their numbers again.
- An event with an empty tag stopped the journal.
- When an actor sent many deletes at once, the circuit breaker of the journal opened for all actors. Now deletes that wait
  are merged into one. The setting `max-concurrent-deletes` is gone.
- A tag write that failed was repeated without a pause.
- A query by tag failed when the clocks of two nodes were different, and a persistence id had moved from one to the other.
- `Cleanup` for a second plugin deleted tagged events of the first one.
- Tables were not always created on a cluster, because a node did not know the new keyspace yet.

## Not included

- Support for Apache Cassandra 2.x and Azure Cosmos DB, and the migration from versions before 1.0.
- The materialized query control (`Control`, `fastForward`).
- `CassandraMetricsRegistry`. Use the metrics of the driver.
- Settings that had no effect, like `query.max-buffer-size`.

`Cleanup` and `Reconciliation` have no `close()`. They share the session of the plugin.

## Good to know

These work the same as in the Cassandra plugin.

- **`eventsByPersistenceId` can deliver an event that was never acknowledged.** When a write fails, the persistent actor
  stops, but the event may still arrive later. By then another event can have the same sequence number. A recovery
  recognizes this, and the query delivers both.
- **Don't delete events with your own statements.** The plugin remembers in the `metadata` table up to where events have been
  deleted. Without that, a recovery that looks for missing tag writes waits for the first event, and fails. If you have to do
  it, set `deleted_to` in that table to the last sequence number that you have deleted.
- **Clocks should not differ by more than `eventual-consistency-delay`** (5 seconds). If they do, `eventsByTag` may not find
  the events of a persistence id that has moved to another node. When the clocks differ at the moment that a new time bucket
  starts, a smaller difference can be too much.
- **One persistence id, one actor.** When two actors with the same persistence id run at the same time, a recovery keeps the
  events of the newer one. At the boundary of a partition it can still miss one.
