-- The keyspaces and tables of pekko-scylladb with its default configuration.
-- The tables are those of Apache Pekko Persistence Cassandra, with options for ScyllaDB. See NOTICE.
--
-- This file has the statements of ScyllaSchema. Use that class to get them for your own configuration.
-- SchemaFileSpec compares the two. To update this file, run it with the environment variable UPDATE_DOCS=1 and sbt --server.

-- ---- Keyspace of the journal ----

-- One replica is only good for development. Use at least 3 in production.
CREATE KEYSPACE IF NOT EXISTS pekko
  WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1};

-- ---- Tables of the journal ----

CREATE TABLE IF NOT EXISTS pekko.messages (
  persistence_id text,
  partition_nr bigint,
  sequence_nr bigint,
  timestamp timeuuid,
  timebucket text,
  writer_uuid text,
  ser_id int,
  ser_manifest text,
  event_manifest text,
  event blob,
  meta_ser_id int,
  meta_ser_manifest text,
  meta blob,
  tags set<text>,
  PRIMARY KEY ((persistence_id, partition_nr), sequence_nr, timestamp))
  WITH gc_grace_seconds = 864000
  AND compaction = {'class': 'IncrementalCompactionStrategy'};

CREATE TABLE IF NOT EXISTS pekko.metadata (
  persistence_id text PRIMARY KEY,
  deleted_to bigint,
  properties map<text,text>);

CREATE TABLE IF NOT EXISTS pekko.all_persistence_ids (
  persistence_id text PRIMARY KEY);

CREATE TABLE IF NOT EXISTS pekko.tag_views (
  tag_name text,
  persistence_id text,
  sequence_nr bigint,
  timebucket bigint,
  timestamp timeuuid,
  tag_pid_sequence_nr bigint,
  writer_uuid text,
  ser_id int,
  ser_manifest text,
  event_manifest text,
  event blob,
  meta_ser_id int,
  meta_ser_manifest text,
  meta blob,
  PRIMARY KEY ((tag_name, timebucket), timestamp, persistence_id, tag_pid_sequence_nr))
  WITH gc_grace_seconds = 864000
  AND compaction = {'class': 'IncrementalCompactionStrategy'};

CREATE TABLE IF NOT EXISTS pekko.tag_write_progress (
  persistence_id text,
  tag text,
  sequence_nr bigint,
  tag_pid_sequence_nr bigint,
  offset timeuuid,
  PRIMARY KEY (persistence_id, tag));

CREATE TABLE IF NOT EXISTS pekko.tag_scanning (
  persistence_id text,
  sequence_nr bigint,
  PRIMARY KEY (persistence_id));

-- ---- Keyspace of the snapshot store ----

-- One replica is only good for development. Use at least 3 in production.
CREATE KEYSPACE IF NOT EXISTS pekko_snapshot
  WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1};

-- ---- Tables of the snapshot store ----

CREATE TABLE IF NOT EXISTS pekko_snapshot.snapshots (
  persistence_id text,
  sequence_nr bigint,
  timestamp bigint,
  ser_id int,
  ser_manifest text,
  snapshot_data blob,
  meta_ser_id int,
  meta_ser_manifest text,
  meta blob,
  PRIMARY KEY (persistence_id, sequence_nr))
  WITH CLUSTERING ORDER BY (sequence_nr DESC)
  AND gc_grace_seconds = 864000
  AND compaction = {'class': 'IncrementalCompactionStrategy'};
