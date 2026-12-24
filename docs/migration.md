# Coming from Pekko Persistence Cassandra

You can use this plugin with tables that Pekko Persistence Cassandra 1.x or 2.x has created on ScyllaDB. The columns, their
meaning, and the way events are spread over partitions are the same.

## Steps

1. Replace the dependency `pekko-persistence-cassandra` with `pekko-scylladb`. Remove other dependencies on the Cassandra
   driver too (`org.apache.cassandra:java-driver-core`), because the ScyllaDB driver has classes with the same names.
2. Rename the configuration:

   | Pekko Persistence Cassandra                    | pekko-scylladb                                |
   | ---------------------------------------------- | --------------------------------------------- |
   | `pekko.persistence.cassandra`                  | `pekko.persistence.scylladb`                  |
   | `pekko-persistence-cassandra-profile`          | `pekko-persistence-scylladb-profile`          |
   | `pekko-persistence-cassandra-snapshot-profile` | `pekko-persistence-scylladb-snapshot-profile` |

3. **Check `target-partition-size` and `events-by-tag.bucket-size`.** They must have the same values as before. Otherwise
   events are not found. The defaults are the same.
4. Rename the classes in your code, for example `CassandraReadJournal` to `ScyllaReadJournal`. Remove calls of `close()` on
   `Cleanup` and `Reconciliation`. They don't need it any more.
5. Stop all nodes with the old plugin before you start the new one. Don't run both at the same time on the same tables. They
   use different topics for `pubsub-notification`, so live queries would react slower.

Existing keyspaces and tables stay as they are. New defaults for replication and compaction are only used when the plugin
creates a keyspace or table.

Snapshots are now read and written with a quorum, like events. If your snapshot keyspace has only one or two replicas, then
all of them must be up.

[differences.md](differences.md) lists everything that works differently.

## Not supported

- Tables from before version 1.0 of Akka Persistence Cassandra. Migrate them with the old plugin first. Events in the
  `message` column, tags in the columns `tag1` to `tag3`, and snapshots in the `snapshot` column are not read.
- Tables without the columns `meta_ser_id`, `meta_ser_manifest` and `meta`. Add them with `ALTER TABLE` if they are missing.
- The settings `compatibility.cosmosdb`, `meta-in-events-by-tag-view`, `query.max-buffer-size` and
  `journal.max-concurrent-deletes`.
- Apache Cassandra. Some statements only work on ScyllaDB.
