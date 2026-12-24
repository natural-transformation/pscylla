# pscylla

[Apache Pekko Persistence](https://pekko.apache.org/docs/pekko/current/persistence.html) for
[ScyllaDB](https://www.scylladb.com/): journal, snapshot store, queries, and tools to clean up and repair.

It is based on [Apache Pekko Persistence Cassandra](https://github.com/apache/pekko-persistence-cassandra) 2.0, but it is
an independent project. It uses the shard-aware
[ScyllaDB Java driver](https://github.com/scylladb/java-driver), works with tablets out of the box, and every change is
tested against real ScyllaDB servers. [docs/differences.md](docs/differences.md) lists what is different.

This project is not affiliated with, or endorsed by, the Apache Software Foundation or ScyllaDB, Inc. Apache, Apache Pekko,
Pekko, Apache Cassandra and Cassandra are trademarks of the Apache Software Foundation. ScyllaDB is a registered trademark
of ScyllaDB, Inc.

|            | Version                                               |
| ---------- | ----------------------------------------------------- |
| Scala      | 3.3 LTS and later                                     |
| Java       | 17 and later                                          |
| Pekko      | 2.0                                                   |
| ScyllaDB   | tested with 2026.1 LTS and 2026.4                     |

## Quick start

Add the dependency. It is not published yet, so run `sbt core/publishLocal` first.

```scala
libraryDependencies += "com.natural-transformation" %% "pscylla" % "0.1.0-SNAPSHOT"
```

If your application also uses `pekko-serialization-jackson`, add the next line too. The ScyllaDB driver brings Jackson 2.23,
and the Scala module that comes with Pekko 2.0.0 refuses to work with it. Without this line the application does not start.

```scala
libraryDependencies += "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.23.0"
```

Configure the plugins and the driver in `application.conf`:

```hocon
pekko.persistence {
  journal.plugin = "pekko.persistence.scylladb.journal"
  snapshot-store.plugin = "pekko.persistence.scylladb.snapshot"
}

datastax-java-driver {
  # 19042 is the shard-aware port of ScyllaDB. 9042 works too, but the driver needs more attempts to connect.
  basic.contact-points = ["scylla-1:19042", "scylla-2:19042"]
  basic.load-balancing-policy.local-datacenter = "dc1"
  # Also start when the database is not up yet.
  advanced.reconnect-on-init = true
}
```

Create the keyspaces and tables with the statements in [docs/schema.cql](docs/schema.cql). For production use your own data
center names and at least three replicas. If you have changed the configuration, `ScyllaSchema` gives you the statements:

```scala
val schema = new ScyllaSchema(system)
schema.createJournalKeyspaceStatement
schema.createJournalTablesStatements
```

For development the plugin can create them itself:

```hocon
pekko.persistence.scylladb {
  journal  { keyspace-autocreate = true, tables-autocreate = true }
  snapshot { keyspace-autocreate = true, tables-autocreate = true }
}
```

All settings are explained in [reference.conf](core/src/main/resources/reference.conf).

## Queries

```scala
val queries = PersistenceQuery(system).readJournalFor[ScyllaReadJournal](ScyllaReadJournal.Identifier)

queries.eventsByPersistenceId("cart-1", 0, Long.MaxValue)
queries.eventsByTag("cart", offset)
queries.persistenceIds()
```

Every query has a `current...` variant that completes at the end of the stored events. There is a Java API in the
`javadsl` packages.

`eventsByTag` reads a table of its own, `tag_views`. A tagged event is written there after it has been written to the
journal. When a node stops in between, the event is added when the persistent actor starts again.

## Running on ScyllaDB

**Consistency.** All reads and writes need a quorum, also those of snapshots. So use three replicas, and one node may be
down. With several data centers, `LOCAL_QUORUM` is faster. It is safe as long as each persistent actor only runs in one of
them:

```hocon
datastax-java-driver.profiles {
  pekko-persistence-scylladb-profile.basic.request.consistency = LOCAL_QUORUM
  pekko-persistence-scylladb-snapshot-profile.basic.request.consistency = LOCAL_QUORUM
}
```

**Hanging nodes.** When a node doesn't answer within 500 ms, the driver also asks another one. You can change this in the
same profiles (`advanced.speculative-execution-policy`). The delay should be longer than normal requests take.

**Failures.** Pekko has a circuit breaker for each plugin. After 10 failed requests the journal refuses everything for 30
seconds, and after 5 the snapshot store does so for 60 seconds. Persistent actors stop when a write fails, so start them
with a [backoff supervisor](https://pekko.apache.org/docs/pekko/current/persistence.html), or use Cluster Sharding.

**Tablets.** Keyspaces use `NetworkTopologyStrategy`, the only strategy that works with tablets. `SimpleStrategy` is still
possible, and then the plugin turns tablets off for that keyspace.

**Compaction.** The tables use `IncrementalCompactionStrategy`. You can configure any strategy and any option. The plugin
passes them on as they are, and ScyllaDB checks them. `SizeTieredCompactionStrategy` is only a deprecated alias in recent
versions.

**Tombstones.** Deleting events leaves tombstones. Recent versions of ScyllaDB keep them until the table has been repaired
(`tombstone_gc` mode `repair`). So repair the tables regularly, or set `tombstone-gc-mode = timeout` for the journal, the
snapshot store and `events-by-tag`. Like the settings for compaction, this is only used when a table is created. For existing
tables use `ALTER TABLE pekko.messages WITH tombstone_gc = {'mode': 'timeout'}`, and the same for `tag_views` and `snapshots`.

**Large partitions.** All events of a persistence id are in one partition, until it has `target-partition-size` events. The
default is 500000, like in Pekko Persistence Cassandra, so that existing tables keep working. ScyllaDB warns about
partitions with more than 100000 rows. For new tables, 100000 is a better value. It can't be changed later.

**Time to live.** When `tag_views` has a time to live, use `TimeWindowCompactionStrategy`. ScyllaDB accepts at most 50 time
windows by default.

## Deleting data

`Cleanup` deletes events, snapshots and tagged events of persistence ids that are not running. By default it only logs what
it would do. Set `pekko.persistence.scylladb.cleanup.dry-run = off` to really delete.

```scala
new Cleanup(system).cleanupBeforeSnapshot("cart-1", nrSnapshotsToKeep = 2)
```

If it fails, do it again. For events by tag, set `events-by-tag.first-time-bucket` to the time of your first event before you
delete anything. The tool reads all time buckets since then, and by default that is in 2015.

`Reconciliation` rebuilds the `tag_views` and `all_persistence_ids` tables from the journal. Use it when the application is
not running. A persistent actor also repairs its own tagged events when it starts. But when many are missing, for example
because `events-by-tag` has just been enabled for a large journal, that can take longer than Pekko waits for a recovery
(`recovery-event-timeout`, 30 seconds). Then the actor needs several attempts.

With a second plugin in the same application, give the tools its path: `new Cleanup(system, "second-plugin")`.

## Health check

`ScyllaHealthCheck` works with [Pekko Management](https://pekko.apache.org/docs/pekko-management/current/healthchecks.html):

```hocon
pekko.management.health-checks.readiness-checks {
  scylladb = "com.naturaltransformation.pscylla.healthcheck.ScyllaHealthCheck"
}
```

The first check opens the connection to the database, and creates the tables if that is enabled. It fails when that takes
longer than `pekko.persistence.scylladb.healthcheck.timeout` (500 ms). The next one works.

## Coming from Pekko Persistence Cassandra

The tables have the same columns, so you can use existing ones. See [docs/migration.md](docs/migration.md).

## Development

Nix provides all tools, and locks all dependencies.

```bash
nix develop
```

```bash
sbt --server core/test
```

Without `--server`, sbt leaves a server running in the background. That one doesn't get the environment variables of later
commands.

The integration tests need a ScyllaDB. They start one in a container, or use one that is already running:

```bash
sbt --server integrationTests/testFull
```

```bash
SCYLLADB_CONTACT_POINT=localhost:9042 sbt --server integrationTests/testFull
```

`SCYLLADB_IMAGE` selects another version, for example `scylladb/scylla:2026.1`. The tests with a cluster of three nodes need
more memory, so they only run with `SCYLLADB_CLUSTER_TESTS=1`. Always use `testFull` for this. The task `test` skips the suites
that have succeeded before, and it doesn't look at environment variables.

These tests start several servers. When another ScyllaDB is running on the same machine, Linux may not have enough slots for
asynchronous I/O for all of them. Then raise the limit first, on macOS with `colima ssh --profile scylladb --` in front of it:

```bash
sudo sysctl -w fs.aio-max-nr=1048576
```

On macOS the containers need a virtual machine. The development shell has colima for that:

```bash
colima start scylladb --cpus 4 --memory 8
```

```bash
export DOCKER_HOST="unix://$HOME/.colima/scylladb/docker.sock" TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
```

`nix build` builds the library without network access, and `nix flake check` runs the unit tests in the same way. After a
change of the dependencies, update the locks with `sbtix-gen` and commit the `repo.nix` files.

## License

[Apache License 2.0](LICENSE). This project contains code of Apache Pekko, which was derived from Akka. See [NOTICE](NOTICE).
