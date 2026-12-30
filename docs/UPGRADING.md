# Upgrading pg_kafka

pg_kafka is a versioned Postgres extension. The extension version is the crate version
in `Cargo.toml` (`pg_kafka.control` uses `@CARGO_VERSION@`). Every schema change ships
as an upgrade script `sql/pg_kafka--<from>--<to>.sql`; `cargo pgrx install` and
`cargo pgrx package` copy those scripts next to the generated install script.

## Procedure

1. Build and install the new version (or deploy the package from `cargo pgrx package`):

   ```bash
   cargo pgrx install --release --pg-config "$(which pg_config)"
   ```

2. Restart Postgres so the new shared library (and its background worker) is loaded. The
   worker of a new binary does **not** serve Kafka clients against the previous schema:
   the 0.1.0 library's request paths use objects the 0.0.0 schema lacks (every
   idempotent Produce reads `kafka.producer_batches`, transactions use
   `kafka.txn_partitions` (with its `written` column) and `kafka.txn_groups`, SASL logins read `kafka.sasl_credentials` and
   `kafka.sasl_server_secret`, the shadow outbox needs
   `kafka.shadow_tracking.attempt_open`, every Produce writes `kafka.messages.record_bytes`,
   maintenance and the metrics flush need the time partitions and `kafka.broker_api_stats` /
   `kafka.broker_gauges`). At start it checks
   for each of them and, on an older schema, logs **one** WARNING (`running against an
   older pg_kafka schema (version 0.0.0, library 0.1.0): answering Kafka requests with
   KAFKA_STORAGE_ERROR and running no maintenance until ALTER EXTENSION pg_kafka UPDATE
   (missing: ...)`). A schema at the library's own version that lacks one of them (created
   by an earlier build of that version) gets a WARNING saying so instead: ALTER EXTENSION
   UPDATE changes nothing at the same version, so re-create the extension (`DROP EXTENSION
   pg_kafka CASCADE; CREATE EXTENSION pg_kafka`, which deletes its data) or create the
   missing objects as `sql/bootstrap.sql` defines them. Until step 3, clients see what they see while the extension is
   dropped: the Kafka port accepts connections and every request the worker serves
   (ApiVersions and Metadata included) is answered with the retriable
   `KAFKA_STORAGE_ERROR` (56; a Fetch below v6 gets `NOT_LEADER_OR_FOLLOWER`, 6, in its place,
   as from Kafka 3.7). On a SASL listener the network thread still answers
   ApiVersions and SaslHandshake, but the credential lookup of the SaslAuthenticate is
   refused, and the broker then closes the connection without answering it: the
   credentials were not checked, so it is not reported as `SASL_AUTHENTICATION_FAILED`
   (which the Java client treats as fatal). Kafka clients reconnect after a disconnect
   and retry a retriable error, so producers queue their records (up to their own
   `delivery.timeout.ms` / `message.timeout.ms`) and consumers stall; nothing is
   written. A SASL client logs a disconnect on every reconnect attempt
   (`reconnect.backoff.ms`, up to `reconnect.backoff.max.ms`) until step 3. Keep the window between the restart and step 3
   short. The worker runs no maintenance in the meantime;
   `pg_kafka_run_retention_sweep()` still works from SQL (row by row on the
   unpartitioned 0.0.0 `kafka.messages`). Until step 3 runs, PUBLIC can still
   execute it (the 0.0.0 schema predates the REVOKE), so any role could hold the
   extension's lock in it and make `DROP EXTENSION` wait; step 3 revokes it and is
   not blocked by such a caller. Run step 3 promptly, or `REVOKE EXECUTE ON FUNCTION
   pg_kafka_run_retention_sweep(int, bigint) FROM PUBLIC` by hand first.

3. In the database named by `pg_kafka.database`, run:

   ```sql
   ALTER EXTENSION pg_kafka UPDATE;          -- to the default (newest) version
   SELECT extversion FROM pg_extension WHERE extname = 'pg_kafka';
   ```

4. Nothing else is needed for 0.1.0: while the schema is older the worker re-checks it
   every 500 ms, so within half a second of the update's commit it logs `pg_kafka
   schema is now version 0.1.0: serving Kafka clients`, switches to
   `pg_kafka.run_as_role` if the role now has its privileges, runs partition
   maintenance and serves clients, without a restart. Requests clients retried during
   the window then succeed (an idempotent producer's queued records are acked once, in
   order).

Upgrade scripts take locks on the tables they alter. Run them in a quiet period on a
large `kafka.messages`. A running worker does not deadlock with them: every upgrade
script starts with `SELECT pg_advisory_xact_lock(8099547369649367906)`, the pg_kafka
schema lock that every worker transaction holds in SHARE mode, so the script waits for
the worker's current transaction and the worker's next transactions wait (up to
`pg_kafka.worker_lock_timeout_ms`, default 5 s, then their requests get a retriable
error) until the upgrade commits. The script's wait is usually short, a request batch
(up to 50 ms of handlers plus its commit), but the worker's maintenance runs in
transactions too and can hold the lock for seconds: a retention sweep starts no
statement past the first one per step (10,000 rows, one leaf, one probe or one drop) once
the pass has used its 1.5 s budget, and of its leaf drops, each of which can wait up to 2 s
for its lock, it stops after the first that times out, so a pass holds the lock for about
1.5 s plus one statement per step plus one 2 s drop wait at worst (a pass that has deleted
rows or dropped a leaf ends after its current statement once the script waits for it); partition
maintenance moves rows out of the DEFAULT leaf in one transaction. The
upgrade itself holds the lock for as long as it runs (see step 1 of 0.0.0 -> 0.1.0), so
on a large `kafka.messages` requests fail retriably for most of it.

`DROP EXTENSION pg_kafka` while the worker runs is safe too: every worker transaction
first takes a share lock on the extension object, which DROP EXTENSION locks before any
member table, so the two cannot deadlock. So do `pg_kafka_run_partition_maintenance()`
and `pg_kafka_run_retention_sweep()` (ADR-001, "Concurrency with the worker and with manual
maintenance"); call them in a transaction of their own. Once the extension is gone the worker keeps
the Kafka port open, answers every request with the retriable `KAFKA_STORAGE_ERROR`,
and resumes (partition maintenance, shadow configuration, role) as soon as `CREATE
EXTENSION pg_kafka` has run, without a restart.

## A 0.1.0 schema made by an earlier build of 0.1.0

0.1.0 has not been released; its schema changed while it was developed, and `ALTER
EXTENSION pg_kafka UPDATE` changes nothing between two builds of the same version. A
database whose 0.1.0 schema an earlier build created differs from this build's in these
ways:

- privileges the worker role needs: `SELECT, UPDATE, DELETE` on `kafka.messages_default`
  and `UPDATE` on `kafka.txn_partitions` and `kafka.txn_groups` (the retention sweep locks
  rows of them `FOR UPDATE SKIP LOCKED`, which needs UPDATE, and a transactional Produce
  marks the `kafka.txn_partitions` rows it writes). Without them the worker finds
  `pgkafka_worker` lacking a privilege and keeps the bootstrap superuser, with a WARNING
  such as `pg_kafka.run_as_role 'pgkafka_worker' lacks kafka.messages_default:UPDATE; the
  worker keeps the bootstrap superuser`;
- the partition functions. An earlier schema has `kafka.lock_message_tables()`, which
  locks every leaf (a vacuum of any leaf then makes leaf creation and drops time out),
  and `kafka.create_message_partition`, `kafka.ensure_message_partitions` and
  `kafka.drop_message_partition` with a `SET lock_timeout = '2s'` clause, which replaces
  the 200 ms the worker's partition maintenance sets (each leaf it creates behind a
  session holding `kafka.messages` can stop the DB thread, and every client, for 2 s);
  some earlier schemas also return a different OUT list from `drop_message_partition`.
  `CREATE OR REPLACE` cannot change a function's OUT list, and creating
  `lock_message_tables(regclass)` beside the old `lock_message_tables()` makes the call
  without arguments ambiguous, so every leaf creation fails: the old functions must be
  dropped first, and since they are extension members, removed from the extension before;
- `group_id` of `kafka.consumer_offsets` and `kafka.txn_pending_offsets` in byte order
  (`COLLATE "C"`): ListGroups walks the distinct group ids of both tables in byte order,
  which their primary-key indexes serve only with that collation. In a database whose
  default collation is not `C`, each step of the walk otherwise reads and sorts every
  offset row instead of one index entry (seconds per ListGroups, on the DB thread). The
  views `kafka.metrics` and `kafka.consumer_lag` read `consumer_offsets.group_id`, so the
  column cannot change type while they exist.
- `kafka.txn_partitions.written`: a transactional Produce flags the partitions it writes,
  and a transaction end wakes only those partitions' read_committed long polls. A schema
  without the column is not served: the worker logs the earlier-build WARNING above
  (`missing: kafka.txn_partitions.written`) and answers every request with
  `KAFKA_STORAGE_ERROR` (builds before that check served it, and every transactional
  Produce failed). The recipe below adds it with every existing row marked written, so
  the end of a transaction open during the change wakes all its partitions' long polls,
  as before.

- **`kafka.shadow_metrics`: the worker needs DELETE.** The worker now removes the
  `kafka.shadow_metrics` rows of deleted topics itself (after a DeleteTopics, at worker
  start and every 10 minutes). The 0.0.0 -> 0.1.0 upgrade script and a fresh install grant
  the privilege. On a 0.1.0 schema created by an earlier build, run once as a superuser:

  ```sql
  GRANT DELETE ON kafka.shadow_metrics TO pgkafka_worker;
  ```

  Without it the worker still switches to `pgkafka_worker` (this privilege is optional in
  its startup check: it disables only the orphan sweep) and logs one WARNING when it
  starts, `pg_kafka: the worker runs as role 'pgkafka_worker', which lacks
  kafka.shadow_metrics:DELETE (...)`; then `Shadow metrics: rows of deleted topics not
  removed from kafka.shadow_metrics (retried): permission denied for table shadow_metrics
  (42501)` (sparsely, retrying with a backoff of up to 5 minutes), and the rows of deleted
  topics stay. Forwarding, acks, the counts of existing topics and every other statement
  of the worker are unaffected. (Builds before the
  privilege was made optional refused the role switch instead, with `lacks
  kafka.shadow_metrics:DELETE; the worker keeps the bootstrap superuser`, and ran
  everything as the superuser.) No manual cleanup is needed after the grant: the next
  sweep removes the orphan rows, and the next worker start drops the WARNING.

Re-creating the extension (`DROP EXTENSION pg_kafka CASCADE; CREATE EXTENSION pg_kafka`,
which deletes its data) applies every change at once and is the way for any schema older
than the ones this recipe was checked against. To keep the data, run the following as the
extension owner, in the database the worker serves, from the root of this build's source
tree (it reads the definitions from `sql/bootstrap.sql`). It takes two locks before any
table and holds them to its commit: the maintenance lock, so no sweep or partition
maintenance runs meanwhile (the worker's skip their pass and retry), then the pg_kafka
schema lock, as the upgrade scripts do, so it waits for the worker's current transaction
and the worker's next ones wait for it (up to `pg_kafka.worker_lock_timeout_ms`, then
their requests get a retriable error). Without the schema lock the recipe deadlocked
with a worker batch: holding `kafka.txn_partitions` from its `ALTER TABLE`, it waited for
`kafka.consumer_offsets`, which an OffsetCommit of the batch held, while a later request
of that batch waited for `kafka.txn_partitions`. (Maintenance lock first: that is the
order of partition maintenance, which takes the schema lock after it to move rows out of
the DEFAULT leaf.) None of its three `ALTER TABLE`s rewrites a table: adding `written`
with a constant default changes only the catalog (the `UPDATE` after it then writes a new
version of every `kafka.txn_partitions` row), and changing `group_id` to `COLLATE "C"`
keeps the table's data but rebuilds the indexes on the column (the primary keys of
`kafka.consumer_offsets` and `kafka.txn_pending_offsets`, and
`idx_txn_pending_offsets_group`), each a full read of its table, under ACCESS EXCLUSIVE:
offset commits and fetches wait for them, and with the schema lock every request waits.

```sh
awk '/^CREATE FUNCTION kafka\.(lock_message_tables|create_message_partition|ensure_message_partitions|drop_message_partition)\(/,/^\$\$;/' \
    sql/bootstrap.sql > partition_functions.sql
awk '/^CREATE VIEW kafka\.(metrics|consumer_lag) AS/,/;$/' sql/bootstrap.sql > views.sql
psql -X -v ON_ERROR_STOP=1 -d <database> -f recipe.sql
```

with `recipe.sql`:

```sql
BEGIN;
-- The maintenance lock: no retention sweep or partition maintenance runs meanwhile
-- (the worker's skip the pass and retry).
SELECT pg_advisory_xact_lock(8099547369649367905);
-- The pg_kafka schema lock, before any table: waits for the worker's current
-- transaction, and the worker's next ones wait for this commit.
SELECT pg_advisory_xact_lock(8099547369649367906);
-- The partition functions, whatever their signatures or OUT lists in this schema.
DO $$
DECLARE
    f regprocedure;
BEGIN
    FOR f IN SELECT p.oid::regprocedure FROM pg_proc p
             WHERE p.pronamespace = 'kafka'::regnamespace
               AND p.proname IN ('lock_message_tables', 'create_message_partition',
                                 'ensure_message_partitions', 'drop_message_partition')
    LOOP
        EXECUTE format('ALTER EXTENSION pg_kafka DROP FUNCTION %s', f);
        EXECUTE format('DROP FUNCTION %s', f);
    END LOOP;
END
$$;
\i partition_functions.sql
ALTER EXTENSION pg_kafka ADD FUNCTION kafka.lock_message_tables(regclass);
ALTER EXTENSION pg_kafka ADD FUNCTION kafka.create_message_partition(timestamptz, timestamptz);
ALTER EXTENSION pg_kafka ADD FUNCTION kafka.ensure_message_partitions(int, int);
ALTER EXTENSION pg_kafka ADD FUNCTION kafka.drop_message_partition(regclass, int[]);
REVOKE EXECUTE ON FUNCTION kafka.lock_message_tables(regclass),
                           kafka.create_message_partition(timestamptz, timestamptz),
                           kafka.ensure_message_partitions(int, int),
                           kafka.drop_message_partition(regclass, int[]) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION kafka.ensure_message_partitions(int, int),
                          kafka.drop_message_partition(regclass, int[]) TO pgkafka_worker;
-- The rows the retention sweep locks FOR UPDATE SKIP LOCKED.
GRANT SELECT, UPDATE, DELETE ON kafka.messages_default TO pgkafka_worker;
GRANT UPDATE ON kafka.txn_partitions, kafka.txn_groups TO pgkafka_worker;
-- The shadow metrics orphan sweep (above); the duplicate index (below).
GRANT DELETE ON kafka.shadow_metrics TO pgkafka_worker;
DROP INDEX IF EXISTS kafka.idx_producer_ids_txn_id;
-- The partitions a transaction has written (an open transaction's all count as written).
ALTER TABLE kafka.txn_partitions ADD COLUMN IF NOT EXISTS written BOOLEAN NOT NULL DEFAULT false;
UPDATE kafka.txn_partitions SET written = true;
COMMENT ON COLUMN kafka.txn_partitions.written IS 'Whether the transaction has written a record to the partition; a transaction end wakes only those partitions'' long polls.';
-- group_id in byte order. The views kafka.metrics and kafka.consumer_lag read
-- consumer_offsets.group_id, so they are dropped first and created again after.
CREATE TEMP TABLE view_comments ON COMMIT DROP AS
SELECT v, obj_description(v::regclass, 'pg_class') AS comment
FROM unnest(ARRAY['kafka.metrics', 'kafka.consumer_lag']) AS v;
ALTER EXTENSION pg_kafka DROP VIEW kafka.metrics;
ALTER EXTENSION pg_kafka DROP VIEW kafka.consumer_lag;
DROP VIEW kafka.metrics, kafka.consumer_lag;
ALTER TABLE kafka.consumer_offsets ALTER COLUMN group_id TYPE TEXT COLLATE "C";
ALTER TABLE kafka.txn_pending_offsets ALTER COLUMN group_id TYPE TEXT COLLATE "C";
\i views.sql
ALTER EXTENSION pg_kafka ADD VIEW kafka.metrics;
ALTER EXTENSION pg_kafka ADD VIEW kafka.consumer_lag;
GRANT SELECT ON kafka.metrics, kafka.consumer_lag TO pgkafka_reader;
DO $$
DECLARE
    r RECORD;
BEGIN
    FOR r IN SELECT * FROM view_comments LOOP
        EXECUTE format('COMMENT ON VIEW %s IS %L', r.v, r.comment);
    END LOOP;
END
$$;
COMMIT;
```

Then restart the worker (`pg_terminate_backend()` on `pg_kafka_listener`) so it checks
its privileges again and switches to `pgkafka_worker`. Checked against the schemas of the
builds of 25 November 2026 (the last of that day) and 26 November 2026 (the last before
`kafka.txn_partitions.written`), each in a database created with `LC_COLLATE` `C.UTF-8` and
holding committed offsets: afterwards the schema comparison of `scripts/check-upgrade.sh`
finds no difference from a fresh install but the version label, the offsets are kept, no
table has a new relfilenode (only the three `group_id` indexes do), partition maintenance
creates its leaves, a sweep drops an expired leaf, and the partition functions leave the
caller's `lock_timeout` as it was; and with a session playing a worker batch (the schema
lock in SHARE mode, an offset commit, then a read of `kafka.txn_partitions`) the recipe
waits for that batch, where without the schema lock the two deadlocked. The recipe's
`GRANT DELETE ON kafka.shadow_metrics` and `DROP INDEX` lines came later, for builds after
those (the grant and the index changed on 13 December 2026); without them that comparison
finds both differences, and they were checked against a current schema given what such a
build lacks (`kafka.txn_partitions.written`, the UPDATE on `kafka.txn_partitions` and
`kafka.txn_groups`, the DELETE on `kafka.shadow_metrics`) and the duplicate index: after
the recipe the comparison finds no difference. A schema of a build
before 25 November 2026 14:39 UTC also lacks `idx_messages_timestamp` (and before 13:10 UTC
`kafka.messages.record_bytes`, which the worker names in its WARNING), which this recipe does
not add: re-create the extension. A 0.0.0 schema upgraded with this build's `ALTER
EXTENSION pg_kafka UPDATE` needs none of this.

## Ids and settings an earlier build accepted

### Group ids and transactional ids over 1,024 bytes

This build stores group ids and transactional ids of at most 1,024 bytes and refuses a
request that would store a longer one (InitProducerId and AddOffsetsToTxn with
INVALID_REQUEST for the transactional id; OffsetCommit, AddOffsetsToTxn, JoinGroup,
SyncGroup, Heartbeat and LeaveGroup with INVALID_GROUP_ID for the group id;
`docs/PROTOCOL_DEVIATIONS.md`, "Group and transactional ids over 1,024 bytes"). Earlier
builds stored a longer id when its index rows happened to fit after compression (an id of
repeated text at up to 32,767 bytes) and failed the request with UNKNOWN_SERVER_ERROR
when they did not (from about 2,700 bytes of text that does not compress).

Rows stored under longer ids are kept and need no migration:

- a group's committed offsets are still read (OffsetFetch), listed (ListGroups), described
  and deleted (DeleteGroups); a new OffsetCommit or JoinGroup for the group is refused, so
  move its consumers to a shorter `group.id`. They start from their `auto.offset.reset`
  policy, unless the offsets are copied first, with the old group's consumers stopped:

  ```sql
  INSERT INTO kafka.consumer_offsets (group_id, topic_id, partition_id, committed_offset, metadata)
  SELECT '<new group id>', topic_id, partition_id, committed_offset, metadata
  FROM kafka.consumer_offsets WHERE group_id = '<old group id>';
  ```
- a transactional producer that is running keeps producing and ending its transactions
  until it next calls InitProducerId (a restart), which is refused, and its
  AddOffsetsToTxn is refused at once: give it a shorter `transactional.id`. A
  transaction it left open is aborted by its timeout as usual, and the rows of the old id
  are pruned by the retention sweep once idle for the usual 7 days.

To find them, as a superuser in the database the worker serves:

```sql
SELECT 'consumer_offsets' AS tbl, left(group_id, 40) AS id_prefix,
       octet_length(group_id) AS bytes, count(*) AS rows
FROM kafka.consumer_offsets WHERE octet_length(group_id) > 1024 GROUP BY 1, 2, 3
UNION ALL
SELECT 'transactions', left(transactional_id, 40), octet_length(transactional_id), 1
FROM kafka.transactions WHERE octet_length(transactional_id) > 1024;
```

### The duplicate index `kafka.idx_producer_ids_txn_id`

`kafka.producer_ids` had two indexes on `transactional_id` with the same predicate: the
unique `idx_producer_ids_txn_id_unique`, which every lookup uses, and a non-unique
`idx_producer_ids_txn_id`, which every InitProducerId of a transactional producer
maintained and nothing read. This build's schema has only the unique one, and `ALTER
EXTENSION pg_kafka UPDATE` from 0.0.0 drops the other. A 0.1.0 schema made by an earlier
build keeps it; it is harmless, and can be dropped at any time (a brief ACCESS EXCLUSIVE
lock on `kafka.producer_ids`; use a `lock_timeout`):

```sql
SET lock_timeout = '2s';
DROP INDEX IF EXISTS kafka.idx_producer_ids_txn_id;
```

### Admin error answers and group expiry

Admin error answers now follow Kafka 3.7: IncrementalAlterConfigs, CreateTopics and
CreatePartitions return Kafka's codes and messages, and a request whose error message would
exceed 32,767 bytes is answered UNKNOWN_SERVER_ERROR as a whole. DescribeGroups and Metadata
report authorized operations when asked. An Empty consumer group without committed offsets
is forgotten after 10 minutes, where it was 24 hours. Nothing to do on upgrade.

### Producer ids are pruned after 7 to 10.5 idle days

The retention sweep removes a producer id (and its sequence state) once it has been idle
for `transactional.id.expiration.ms`' default of 7 days. A Produce refreshes a producer's
activity time only when it is more than 3.5 days old (one row update per producer every few
days, not one per batch), so the time the sweep reads can lag the last Produce by up to 3.5
days. Earlier builds made up for that by reading every sequence row of every candidate in
each statement; this build prunes a producer whose activity time is older than 10.5 days
instead, which is known from the producer's own row: a producer is pruned between 7 and
10.5 days after its last Produce (a transactional producer's InitProducerId and transaction
ends refresh the time at once). Nothing to do on upgrade.

### Group ids, transactional ids and topic names over 32,767 bytes

Kafka strings are at most 32,767 bytes (`i16::MAX`), and this build refuses a request
carrying a longer one. Earlier builds (0.0.0, and 0.1.0 before the cap) stored group ids
and transactional ids of any length, and topic names too through auto-creation. Such a row
cannot be reached or removed through Kafka any more (DeleteGroups refuses the id), and a
listing that includes it breaks: ListGroups v0-v2 cannot encode the response (the
connection is closed) and the Java admin client cannot read a longer string
(`kafka-consumer-groups --list` fails). Find them, as a superuser in the database the
worker serves:

```sql
SELECT 'consumer_offsets' AS tbl, left(group_id, 40) AS id_prefix,
       octet_length(group_id) AS bytes
FROM kafka.consumer_offsets WHERE octet_length(group_id) > 32767
UNION ALL
SELECT 'txn_groups', left(transactional_id, 20) || ' / ' || left(group_id, 20),
       greatest(octet_length(transactional_id), octet_length(group_id))
FROM kafka.txn_groups
WHERE octet_length(transactional_id) > 32767 OR octet_length(group_id) > 32767
UNION ALL
SELECT 'txn_pending_offsets', left(transactional_id, 20) || ' / ' || left(group_id, 20),
       greatest(octet_length(transactional_id), octet_length(group_id))
FROM kafka.txn_pending_offsets
WHERE octet_length(transactional_id) > 32767 OR octet_length(group_id) > 32767
UNION ALL
SELECT 'transactions', left(transactional_id, 40), octet_length(transactional_id)
FROM kafka.transactions WHERE octet_length(transactional_id) > 32767
UNION ALL
SELECT 'producer_ids', left(transactional_id, 40), octet_length(transactional_id)
FROM kafka.producer_ids WHERE octet_length(transactional_id) > 32767
UNION ALL
SELECT 'topics', left(name, 40), octet_length(name)
FROM kafka.topics WHERE octet_length(name) > 32767;
```

and remove them (their clients cannot use them either: every request naming them is
refused) in one transaction, which aborts the open transactions among them as a
transaction timeout does:

```sql
BEGIN;
-- The pg_kafka schema lock: the worker's transactions wait for this commit.
SELECT pg_advisory_xact_lock(8099547369649367906);
CREATE TEMP TABLE long_txns ON COMMIT DROP AS
SELECT t.transactional_id, t.producer_id, t.producer_epoch, t.state
FROM kafka.transactions t
WHERE octet_length(t.transactional_id) > 32767
   OR EXISTS (SELECT 1 FROM kafka.txn_groups g
              WHERE g.transactional_id = t.transactional_id
                AND octet_length(g.group_id) > 32767)
   OR EXISTS (SELECT 1 FROM kafka.txn_pending_offsets o
              WHERE o.transactional_id = t.transactional_id
                AND octet_length(o.group_id) > 32767);
-- The records of their open transactions, aborted (else they stay pending and hold
-- back every read_committed consumer of their partitions).
UPDATE kafka.messages m SET txn_state = 'aborted'
FROM long_txns l
WHERE l.state NOT IN ('Empty', 'CompleteCommit', 'CompleteAbort')
  AND m.producer_id = l.producer_id AND m.producer_epoch = l.producer_epoch
  AND m.txn_state = 'pending';
-- The transactions, with their partitions, groups and pending offsets (ON DELETE CASCADE).
DELETE FROM kafka.transactions
WHERE transactional_id IN (SELECT transactional_id FROM long_txns);
-- Producers registered under such a transactional id, with their sequences (and the
-- cached batches that cascade from those).
DELETE FROM kafka.producer_sequences s
USING kafka.producer_ids p
WHERE s.producer_id = p.producer_id AND octet_length(p.transactional_id) > 32767;
DELETE FROM kafka.producer_ids WHERE octet_length(transactional_id) > 32767;
-- Committed offsets of such groups.
DELETE FROM kafka.consumer_offsets WHERE octet_length(group_id) > 32767;
COMMIT;
```

A topic with such a name goes with `DELETE FROM kafka.topics WHERE octet_length(name) >
32767`, which, as DeleteTopics, deletes its messages, offsets and the rest of its rows
through their foreign keys (one statement over all its messages: run it in a quiet period).

A group with such an id that still has members lives only in the worker's memory and is
gone after the restart of step 2.

### `pg_kafka.max_group_memory` below 4MB

The minimum of `pg_kafka.max_group_memory` is now 4MB (4096 kB; it was 2MB). A smaller
setting, such as `3MB`, is out of range: at server start Postgres logs a WARNING (`3072 kB is
outside the valid range for parameter "pg_kafka.max_group_memory" (4096 kB .. 2147483647
kB)`) and the worker uses the default, **128MB**, not the smaller value; a reload with it
logs the same at LOG level (`configuration file ... contains errors; unaffected changes were
applied`) and keeps the value in effect. Before upgrading, check `SHOW
pg_kafka.max_group_memory` (and the setting in `postgresql.conf` or `ALTER SYSTEM`), raise
a value under 4MB to at least 4MB and reload. The minimum holds one member of the largest
JoinGroup a client can send, as the coordinator counts it.

## 0.0.0 -> 0.1.0

`sql/pg_kafka--0.0.0--0.1.0.sql`:

- converts `kafka.messages` to a table partitioned by `created_at` (ADR-001): the
  populated 0.0.0 table becomes the leaf `kafka.messages_legacy` covering
  `[MINVALUE, upgrade time)` (see below for a row dated later) without copying rows (it keeps its primary key and unique
  index as the per-leaf unique indexes and its `global_offset` sequence, now owned by
  the new parent), a DEFAULT leaf `kafka.messages_default` is added, the views
  `kafka.shadow_status` and `kafka.metrics` are recreated on the new parent, and the
  SECURITY DEFINER partition functions are created. The legacy leaf is dropped by the
  retention sweep once all its rows are expired. Under ACCESS EXCLUSIVE this rewrites
  the old table once (adding `kafka.messages.record_bytes`, the size of each record a
  Fetch sums, computed for every row: a full read with each row's headers detoasted, a
  full write and the rebuild of its three indexes, the two unique ones and the 0.0.0
  pending-row index, each a full read of the new copy, so it needs free disk for a second
  copy of the table) and reads it six more times (bound, attach check, BRIN, aborted-row,
  pending-producer and timestamp index builds): ten full reads in all;
  A 0.0.0 row whose `created_at` is later than the upgrade time (a clock set ahead, an
  out-of-band INSERT) extends the legacy leaf to just past that time: partition maintenance
  creates no leaf for the span before it, so every Produce until then is written to
  `kafka.messages_legacy`, and that leaf, with everything written to it, is dropped (or a
  topic's rows in it trimmed) only once its upper bound is past and the topics' windows have
  run from it; until then only windows shorter than one partition width expire its rows
  (row by row). Check `SELECT max(created_at) FROM kafka.messages` before the upgrade and
  correct such rows (on 0.0.0 the table is not partitioned, so an UPDATE of `created_at` is
  safe there);
- drops `idx_messages_topic_partition_offset`, which duplicated the `kafka.messages`
  primary key;
- adds `idx_messages_created_at_brin` (BRIN on `created_at`, `autosummarize = on`) for
  the retention sweep;
- adds `idx_messages_txn_aborted` (partial, `created_at` of aborted rows) and
  `idx_shadow_tracking_delivered` (partial, delivered outbox rows), so the retention
  sweep's aborted-row cleanup and outbox reaping stop reading whole tables;
- adds `idx_messages_txn_pending_producer` (partial, `producer_id, producer_epoch` of
  pending rows), so ending a transaction reads only its producer's pending rows;
- adds `idx_messages_timestamp` (partial, `topic_id, partition_id, timestamp_ms,
  partition_offset` of non-aborted rows with a timestamp), so ListOffsets by timestamp and
  MAX_TIMESTAMP stop reading whole partitions;
- adds `pg_kafka_run_partition_maintenance()`, and revokes EXECUTE on it and on
  `pg_kafka_run_retention_sweep()` from PUBLIC (superusers only, as in a fresh install;
  ADR-001, "Concurrency with the worker and with manual maintenance");
- creates the NOLOGIN roles `pgkafka_reader` and `pgkafka_worker` if they do not exist,
  revokes every privilege 0.0.0 granted to PUBLIC on the kafka schema (including
  EXECUTE on `kafka.replay_shadow_messages`), grants read-only access to
  `pgkafka_reader` and the worker's privileges to `pgkafka_worker`;
- brings older 0.0.0 builds to the newest 0.0.0 layout first: it re-applies the
  additive columns they may lack (`kafka.topics.retention_ms`,
  `kafka.partition_offsets.log_start_offset`, `kafka.messages.timestamp_ms`, the latter
  as -1, "no record timestamp", so fetches fall back to `created_at`) and converts the
  naive `TIMESTAMP` columns of builds before the TIMESTAMPTZ change
  (`kafka.messages.created_at`, `kafka.transactions.started_at`,
  `kafka.shadow_tracking.forwarded_at`) to `TIMESTAMPTZ`, reading the stored values in
  the upgrading session's `TimeZone` (set it to the server's zone if the session's
  differs). In a session `TimeZone` of a fixed zero UTC offset (`UTC`, `GMT`,
  `Etc/UTC`), PostgreSQL changes these types without rewriting the tables (only an index
  on a converted column is rebuilt: `idx_transactions_timeout` on
  `kafka.transactions`); in any other zone each conversion rewrites its table, for
  `kafka.messages.created_at` one more full read and write and three index rebuilds
  under the same lock. Layouts older than these are not supported;
- adds `kafka.producer_ids.last_epoch` (the epoch an InitProducerId retry may present);
- adds indexes on the referencing columns of foreign keys whose parent rows are deleted
  or updated: `idx_consumer_offsets_topic`, `idx_producer_sequences_topic`,
  `idx_txn_pending_offsets_topic` and `idx_txn_partitions_topic` (`topic_id`, for the
  cascade of DeleteTopics) and `idx_transactions_producer` (`kafka.transactions.producer_id`,
  for the retention sweep's producer prune and the RV-13 producer-id reallocation);
- adds `idx_producer_ids_last_active` (`last_active_at`, `producer_id`) and
  `idx_transactions_terminal` (partial, `last_updated_at` of terminal transactions) for
  the retention sweep's producer and transaction prunes (`last_updated_at` now changes
  only with a transaction's state: the AddPartitionsToTxn and AddOffsetsToTxn of an
  Ongoing transaction leave it, so their updates stay HOT);
- drops `idx_consumer_offsets_group` (its column leads the primary key) and
  `idx_consumer_offsets_timestamp` (read by no query): an offset commit changes no
  indexed column any more, so it can be a HOT update instead of writing four index
  entries.

After the upgrade:

- **Readers.** Roles that read `kafka.*` directly (dashboards, monitoring using
  `kafka.metrics`, ad-hoc queries) need `GRANT pgkafka_reader TO <role>;`. Superusers
  are unaffected.
- **Worker role.** `pg_kafka.run_as_role` defaults to `pgkafka_worker`. With that
  default nothing is restarted: once the worker sees the updated schema (step 4) it logs
  `background worker now runs as role 'pgkafka_worker'`. To keep the old behaviour (run
  as the bootstrap superuser) set `pg_kafka.run_as_role = ''`, or name another role with
  the same privileges. The setting is read only at server start (a reload does not
  change it), so set it in `postgresql.conf` before the restart of step 2.
- **Roles are cluster-wide.** They are not dropped by `DROP EXTENSION`; drop them by
  hand once no database uses pg_kafka.

## Checking an upgrade path

`scripts/check-upgrade.sh` (run in CI after the E2E tests) installs the frozen 0.0.0
install script from `sql/upgrade-test/`, creates one database at 0.0.0 with data and
upgrades it, creates another with a fresh install, and fails unless the two kafka
schemas (columns, indexes, ACLs, views, roles, partitioning; leaves are compared by
shape since their names are data-dependent) are identical, the data survived, partition
maintenance works on both, the legacy leaf drops whole and `pg_dump` emits no kafka table:

```bash
PG_CONFIG=$(which pg_config) PGHOST=localhost PGPORT=28814 PGUSER=postgres \
  scripts/check-upgrade.sh
```

## Adding the next version

1. Bump `version` in `Cargo.toml`.
2. Change `sql/bootstrap.sql` (a fresh install) and write
   `sql/pg_kafka--<old>--<new>.sql` with the same changes for existing installs.
3. Start the upgrade script with `SELECT pg_advisory_xact_lock(8099547369649367906);`
   (the pg_kafka schema lock, see above), before any statement that locks a table.
4. Copy the old version's generated install script (`$(pg_config
   --sharedir)/extension/pg_kafka--<old>.sql` from an install of the old release)
   into `sql/upgrade-test/` and point `scripts/check-upgrade.sh` at it, so CI checks
   the new path.
