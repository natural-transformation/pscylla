# Coming from Pekko Persistence Cassandra

You can use this plugin with tables that Pekko Persistence Cassandra 1.x or 2.x has created on ScyllaDB. The columns, and the
way events are spread over partitions, are the same. Only the position in `tag_scanning` has another meaning, see step 6.

## Steps

1. Replace the dependency `pekko-persistence-cassandra` with `pscylla`. Remove other dependencies on the Cassandra
   driver too (`org.apache.cassandra:java-driver-core`), because the ScyllaDB driver has classes with the same names.
   If you use `pekko-serialization-jackson`, you need [one more dependency](../README.md#quick-start).
2. Rename the configuration:

   | Pekko Persistence Cassandra                    | pscylla                                       |
   | ---------------------------------------------- | --------------------------------------------- |
   | `pekko.persistence.cassandra`                  | `pekko.persistence.scylladb`                  |
   | `pekko-persistence-cassandra-profile`          | `pekko-persistence-scylladb-profile`          |
   | `pekko-persistence-cassandra-snapshot-profile` | `pekko-persistence-scylladb-snapshot-profile` |

3. **Check `target-partition-size` and `events-by-tag.bucket-size`.** They must have the same values as before. Otherwise
   events are not found. The defaults are the same.
4. Rename the classes in your code, for example `CassandraReadJournal` to `ScyllaReadJournal`, and
   `KeyspaceAndTableStatements` to `ScyllaSchema`. Remove calls of `close()` on `Cleanup` and `Reconciliation`. They don't need
   it any more. If you use the session of the plugin in your own code, see [differences.md](differences.md#not-included).
5. Stop all nodes with the old plugin before you start the new one. Don't run both at the same time on the same tables. They
   use different topics for `pubsub-notification`, so live queries would react slower.
6. If you use `eventsByTag`, empty the table `tag_scanning`. Do this after the last node with the old plugin has stopped, and
   **before** the first node with the new one starts. It doesn't help later.

   ```sql
   TRUNCATE pekko.tag_scanning;
   ```

   The old plugin saves a position there before it has written the events for their tags. When a persistent actor stops at
   that moment, the position is ahead. The old plugin still finds these events, unless there is a newer snapshot, because it
   checks everything that it replays. This plugin only looks at the events from that position on, so `eventsByTag` would never
   deliver the others.

   The first recovery of each persistence id then reads all its events once, so it takes longer. If you have deleted events
   with your own statements, set `deleted_to` for them first, see [differences.md](differences.md#good-to-know).

Existing keyspaces and tables stay as they are. New defaults for replication and compaction are only used when the plugin
creates a keyspace or table.

Snapshots are now read and written with a quorum, like events. If your snapshot keyspace has only one or two replicas, then
all of them must be up.

[differences.md](differences.md) lists everything that works differently.

## Not supported

- Tables from before version 1.0 of Akka Persistence Cassandra. Migrate them with the old plugin first. That fills
  `tag_views`, but old events and snapshots stay in their old columns, and this plugin doesn't read those: events in the
  `message` column and snapshots in the `snapshot` column (both from before version 0.10), and tags in the columns `tag1` to
  `tag3`.
- Tables without the columns `meta_ser_id`, `meta_ser_manifest` and `meta`. Add them with `ALTER TABLE` if they are missing.
- The settings `compatibility.cosmosdb`, `meta-in-events-by-tag-view`, `query.max-buffer-size` and
  `journal.max-concurrent-deletes`.
- Apache Cassandra. Some statements only work on ScyllaDB.
