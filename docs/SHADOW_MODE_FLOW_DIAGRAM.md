# Shadow Mode Flow Diagram

This document describes the shadow mode lifecycle in pg_kafka: configuration, the forwarder,
message flow, ordering, sync mode, observability, and the E2E setup.

Shadow mode forwards produced records to an external Kafka cluster through a **durable outbox**
(`kafka.shadow_tracking`). A produce never forwards inline: it writes the record locally and, in the
same transaction, a pending outbox pointer row. The DB thread's outbox tick claims due rows and hands
them to the network thread, whose forwarder owns the idempotent rdkafka producer, keeps many
deliveries in flight, and returns a `ForwardAck` per record. Delivery to the external broker is
at-least-once and, per local partition, in order. The code lives in `src/kafka/shadow/`
(`store.rs`: outbox logic on the DB thread; `outbox.rs`: its SQL; `forwarder_task.rs`: the
network-thread forwarder; `producer.rs`: librdkafka settings) and the worker loop in `src/worker/`.

## Architecture Overview

```
DB thread (SPI, single-threaded)                       network thread (tokio)
─────────────────────────────────                      ──────────────────────────────────────
produce → ShadowStore::insert_records
   1. inner.insert_records        → kafka.messages
   2. enqueue_outbox: percentage routing; INSERT pending
      rows into kafka.shadow_tracking (same subtxn);
      sampled-out records counted in memory (by xid)
   3. sync topic: rows noted under the request's slot
commit (group commit)
   counts of the requests that committed kept for the tick
   sync produce: response handed over ──Hold──────────▶ forwarder holds it until its records
   (other responses released at once)                   are delivered or shadow_sync_timeout_ms

outbox tick (every 250 ms, or 5 ms after the last one after a full
claim / committed sync rows; backs off after failures)
   1. drain_forward_acks: apply acks in batches  ◀──ForwardAck── delivery reports (never dropped)
   2. poll_and_forward_outbox: claim ≤ batch_size ──ForwardRecord─▶ fence check → librdkafka
      rows (≤ in-flight room 8192), in row-key order                (pipelined: idempotent,
                                                                     max.in.flight 5, gapless)
                       crossbeam bounded(10 000) both ways                     │
                                                                               ▼
                                                          external Kafka (re-partitions by key,
                                                          murmur2 like the Java client)
```

Only the network thread talks to the external broker, and the DB thread never waits for it: not for
async topics, and not for sync topics either (the produce response waits, the worker does not).

## Configuration

GUCs (all reloadable with `pg_reload_conf()` unless noted; the forwarder reads the reloaded
`RuntimeContext` snapshot, the DB thread reads the GUCs directly):

| GUC | Default | Meaning |
|---|---|---|
| `pg_kafka.shadow_mode_enabled` | false | Global switch. |
| `pg_kafka.shadow_bootstrap_servers` | '' | External brokers. |
| `pg_kafka.shadow_security_protocol` | SASL_SSL | PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL. |
| `pg_kafka.shadow_sasl_mechanism` | PLAIN | PLAIN, SCRAM-SHA-256, SCRAM-SHA-512. |
| `pg_kafka.shadow_sasl_username` / `_password` | '' | Superuser-only, hidden from SHOW ALL. |
| `pg_kafka.shadow_ssl_ca_location` | '' | CA file for SSL. |
| `pg_kafka.shadow_batch_size` | 1000 | Records per outbox claim, and librdkafka `batch.num.messages`. |
| `pg_kafka.shadow_linger_ms` | 10 | librdkafka `linger.ms` (0-5000). A sync-mode response waits for it as well: a linger near `shadow_sync_timeout_ms` (default 5000 too) makes held responses time out. |
| `pg_kafka.shadow_retry_backoff_ms` | 100 | librdkafka `retry.backoff.ms`, capped at 10 s so that librdkafka's own retries stay well inside the 120 s delivery timeout (`retry.backoff.max.ms` is set to the larger of it and 1000 ms, librdkafka's default, which would otherwise cap it; the two also space librdkafka's leader queries after a partition loses its leader; `topic.metadata.refresh.fast.interval.ms`, the threshold at which a new leader loss restarts that query at once and which would follow `retry.backoff.ms`, is pinned to librdkafka's default 100 ms), and the base of the outbox re-attempt backoff (doubling per failure, capped at 30 s). |
| `pg_kafka.shadow_max_retries` | 10 | Failed delivery attempts after which a row is a dead letter. |
| `pg_kafka.shadow_sync_timeout_ms` | 5000 | How long a sync-mode produce response is held for the external ack (0 = not held). |
| `pg_kafka.shadow_metrics_enabled` | true | Write `kafka.shadow_metrics`. |
| `pg_kafka.shadow_external_primary_strict` | false | See "Read Path". |
| `pg_kafka.shadow_license_key` | '' | Restart; read once at worker start. |

Every shadow GUC except the license key is `Sighup`: it is set in `postgresql.conf` or with
`ALTER SYSTEM` and reloaded. A session `SET` is refused, since it could never reach the worker.
Any change to a producer setting (servers, protocol, SASL, CA, batch size, linger, backoff) makes the forwarder rebuild its producer, on the next record or
within about 0.5 s; the old producer's outstanding records are purged and re-sent by the new one
without counting as failures. The config goes through `ShadowConfig::validate()` first; an invalid
or unbuildable config is logged once per distinct error and, until it is fixed, nothing is sent:
the record each partition waits on (the first one the fence admits) fails, a `Failed` attempt that
counts against its retry budget and leads to a dead letter, also when the change retired a working
producer or the producer went fatal and cannot be rebuilt; the failure fences the partition, so
the records behind it are `NotAttempted` (not charged, as for the delivery timeout) and wait for
its retry, and once a producer can be built again nothing later of the partition goes out ahead of
it. So one bad setting dead-letters each partition's records one at a time, after
`shadow_max_retries` backoffs each, not a whole backlog at once (which with `external_only` topics
would also switch their consumers to local reads).

Per-topic settings are rows of `kafka.shadow_config` (`mode`, `forward_percentage`,
`external_topic_name`, `sync_mode`, `write_mode`), reloaded into the `TopicConfigCache` on SIGHUP or
every `pg_kafka.config_reload_interval_ms`. The reload replaces the cache only when the query succeeds.
Setting `mode = 'local_only'` (or `forward_percentage = 0`) or deleting the row stops queueing the
topic's new records; rows already in the outbox are still forwarded (the claim does not consult
the topic's config). To drop them as well, delete them:
`DELETE FROM kafka.shadow_tracking WHERE topic_id = ... AND external_offset IS NULL` (an attempt
in flight then has its ack match nothing). A row with `write_mode = 'external_only'` and
`forward_percentage <> 100` is forced to 100% with a warning, because a sampled-out record would
otherwise be readable nowhere.

## The Forwarder (network thread)

`run_shadow_forwarder()` (`forwarder_task.rs`) receives `ForwardRequest`s (records and sync holds)
in batches from a blocking-pool bridge and waits on three things at once: new requests, delivery
reports of the records in flight, and a 20 ms tick for hold timeouts and settings changes.

A record is handed to librdkafka as soon as it arrives (`ShadowProducer::enqueue`, no wait for the
previous delivery); a full librdkafka queue pauses intake briefly, keeping order. Key, value,
headers and the timestamp are forwarded (`kafka.messages.timestamp_ms`, or the insert time when the
producer sent none, which is what local consumers see). `partition` is left to the partitioner
(`murmur2_random`, the Java client's), so the external cluster re-partitions by key.
Header keys go to librdkafka with their length (`rd_kafka_header_add`), so a key holding U+0000,
which Kafka allows and pg_kafka stores, is forwarded byte for byte (rdkafka's `OwnedHeaders::insert`
would pass it as a C string and panic on it).

### Panics

The forwarder runs detached on the network thread, so a panic in it would stop forwarding for
every shadow topic with nothing to notice. Sending one record runs under `catch_unwind`: a panic
there fails that record (a counted attempt, so a record that always panics is dead-lettered after
`shadow_max_retries`) and fences its partition. The loop itself is supervised: after a panic
anywhere else, the records it held (on a producer, waiting in its backlog, or the one whose
delivery report was being handled, unless its ack was already queued) are answered
`NotAttempted` and fence their partitions, its producers are dropped (which purges them), and it
runs again after 1 s, keeping its fences, held sync responses and queued acks. A record that was
delivered but whose report was being handled is so sent again (a duplicate, as after any lost
ack), and no later record of its partition goes out ahead of it.

### Ordering

The forwarder sends the records of one local partition in local-offset order among those in the
outbox, and none of them goes out ahead of an earlier one's retry. A transaction's outbox rows are
written only when it commits (`ShadowStore::commit_transaction`), so records of different
producers are forwarded in commit order: a later offset written meanwhile by another producer (a
non-transactional one, or a transaction that commits first) can be forwarded before an open
transaction's earlier offsets. What the external topic keeps of the sending order is per
external partition: the partitioner (`murmur2_random`) places each record by its key, so the
records of one local partition that land in the same external partition (for keyed records, the
records of one key) are in sending order there (the first copy of each; see duplicates
below), while records with different keys, and records with a null key (placed at random), may
land in different external partitions with no order between them. A record that is dead-lettered
lets its partition move on: if it is replayed later, it lands after the records that followed it.
The sending order rests on:

1. **The claim.** Each claim takes up to an equal share of `shadow_batch_size` from every partition with a row due (its lowest due offsets; partitions holding only dead letters or rows in flight or backing off take no share), round-robin across partitions, and dispatches them in row-key order over one FIFO channel. A claim that leaves rows due is followed by the next one at once (5 ms at the earliest). A row is
   never claimed behind an earlier row of its partition that is backing off after a failure.
2. **The producer.** `enable.idempotence=true`, `acks=all`, `max.in.flight.requests.per.connection=5`
   keep the order on the wire through librdkafka's own retries. `enable.gapless.guarantee=true`
   turns any error that could deliver a later record after an earlier failed one into a fatal
   producer error that fails every outstanding record; the forwarder then rebuilds the producer.
   The guarantee does not cover librdkafka's per-message timeout (`message.timeout.ms`, measured
   from each record's enqueue: an earlier record would time out alone while a later one, with a
   later deadline, stays queued and is delivered first once the cluster is back), so that timeout
   is infinite and the forwarder keeps its own **delivery timeout** (120 s) per producer
   generation: once the oldest outstanding record has waited that long, every partition with a
   record on the producer is fenced and all of its queued and in-flight records are purged at
   once, so every partition restarts at its first undelivered record on a new producer. A record's
   timeout runs from when the forwarder receives it, so the time it waits in the forwarder's
   backlog for room in librdkafka's queue (64 MiB) counts, and a record whose timeout runs out
   while it still waits there is answered there: every dispatched record is answered within the
   timeout of its dispatch, before its in-flight entry can be evicted (150 s). A purged
   in-flight request may still be written by the broker, but only as an in-order prefix of that
   producer's records (the broker checks the sequence numbers), so the first copy of every record
   stays in order.
3. **The fence.** Once a record of a partition fails, every later record of that partition the
   forwarder receives is answered `NotAttempted` without being sent, until the partition restarts:
   the failed record's retry, or a record above it that the claim marks as the partition head
   (`restart`, the lowest pending row, which is how a partition moves on after its failed record
   is delivered or dead-lettered). A record below the failed offset (one a replay made due) is
   sent but leaves the fence in place, so the later records of its claim cannot overtake the
   failed record's retry. When a producer is replaced (settings change) or goes fatal, every partition
   with a record still outstanding on it is fenced at once, at its lowest outstanding offset:
   those records fail later, and nothing of their partitions may go out on the replacement ahead
   of their retry. A replaced producer's queued and in-flight records are purged, the fatal one's
   too: librdkafka purges only the queues of a fatal producer, and an in-flight request that then
   fails retriably would go back to a queue it never serves again.

Failures are classified: a real delivery failure is `Failed` (counts against
`shadow_max_retries`); a record fenced, failed only because the producer went fatal on another
record's error (the first failure of a fatal producer generation is taken as its cause), purged by a
settings change, or received while shadow mode is off is `NotAttempted` and does not consume its
retry budget. A record no producer can be built for (see Configuration) is `Failed` if it is
the record its partition waits on and `NotAttempted` behind it. Of the
records purged by the delivery timeout, the lowest outstanding record of each local partition that has been held for at least half the timeout is `Failed` (the record the
partition waits on); the records behind it, and a head received less than half a timeout ago (a
partition that was flowing), are `NotAttempted`. A record that runs out of time in the backlog is
`Failed` if it is the record its partition waits on and `NotAttempted` behind an earlier failure. In a persistent outage each stuck partition's head
therefore fails once per timeout and is dead-lettered after `shadow_max_retries` timeouts, and the
next record becomes the head; a partial outage (one external partition stuck) also re-sends the
other partitions' in-flight records once per timeout, which can duplicate them.

Trade-off: with the gapless guarantee one poison record (for example one over the external topic's
`max.message.bytes`) makes the producer fatal on each attempt, so every partition's in-flight
records are re-sent until the poison record is dead-lettered. That is the price of never
reordering a partition; `shadow_max_retries` and the backoff bound it.

### Held sync-mode responses

A `Hold` carries the buffered response of a committed sync-mode produce and the outbox rows it waits
for. The forwarder releases it when every one of those rows is delivered, or at the timeout. If a
hold cannot be handed over (full channel, no forwarder), or is dropped, the response is released at
once (`HeldRelease` releases on drop), so a client is never left hanging.

## Message Flow: Produce Path

`ShadowStore::insert_records()`: if shadow mode is off or this node is a standby, it only writes
locally. Otherwise it writes locally (real offsets), then, when the topic forwards
(`mode = 'shadow'`, `forward_percentage > 0`), `enqueue_outbox()` routes each record
(`make_forward_decision`: murmur2 of the key, or the offset for a null key, `% 100 < pct`), counts
the skipped ones in memory, and inserts one pending `kafka.shadow_tracking` row per selected record
in the same subtransaction. The skipped count is noted under the xid of the request's
subtransaction and counted once the batch committed (a rolled-back request counts nothing, in the
table or in the worker's periodic log line); the
outbox tick adds it to `kafka.shadow_metrics.messages_skipped` (see "Metrics" below). An EndTxn
commit routes its transaction's records the same way. `dual_write` and
`external_only` write identically; `write_mode` only governs reads.

### Read Path (external_only)

`external_only` marks a topic as **external-primary**. Its writes are forwarded as above, but local
reads are suppressed so consumers cut over to the external broker: fetches return no records and the
offset bounds report an empty partition. Suppression depends only on the global GUC plus the
per-topic config. If any forward of the topic is dead-lettered (`external_offset IS NULL` and
`retry_count >= pg_kafka.shadow_max_retries`), suppression is lifted and the topic is served
locally again, so a dead-lettered record is not readable nowhere;
`pg_kafka.shadow_external_primary_strict = true` keeps full suppression.

Suppression does not check that every local record of the topic was forwarded, so some records
are readable nowhere (suppressed locally, never sent) until they are replayed:

- records produced while `pg_kafka.shadow_mode_enabled` was off (the topic is read locally then,
  and nothing is queued; once the GUC is back on, its reads are suppressed again);
- records produced before the topic became `external_only`: while it was `local_only`, or
  `dual_write` with `forward_percentage` below 100 (the records routing sampled out then);
- a dead-lettered record under `pg_kafka.shadow_external_primary_strict`.

The remedy is `kafka.replay_shadow_messages(topic_id, from_offset, to_offset)` over the affected
offset range (or the whole topic) before or right after switching a topic to `external_only`, and
after a period with `shadow_mode_enabled` off; a record already delivered is sent again
(at-least-once).

### Transactional Produce

`insert_transactional_records()` only writes locally; nothing is kept in worker memory for an
open transaction. `commit_transaction()`, before the inner commit and in the same transaction,
enqueues the producer's pending records of every forwarding topic, routed by the topic config at
commit time: for a topic at 100% one `INSERT INTO kafka.shadow_tracking ... SELECT ... FROM
kafka.messages` (no record passes through the worker), for a sampled topic a cursor read
`TXN_ENQUEUE_CHUNK` rows at a time, routed by `make_forward_decision` as a plain produce is. An
existing outbox row is left alone (`ON CONFLICT DO NOTHING`), so a retried EndTxn or a worker
restart neither loses nor duplicates a record; a failed enqueue fails the EndTxn, whose request
rolls back whole. An abort enqueues nothing. Transactional records are forwarded by the outbox tick
(they are never held as sync).

## Sync vs Async Forwarding

`sync_mode` only changes **when the client gets its response**, never whether the record is durable
or how it is forwarded. Both modes write the same outbox row and are dispatched by the same claim.

- **async**: the response is released right after the commit; the outbox tick forwards the row
  within about 250 ms.
- **sync**: after the commit the worker takes the request's committed sync rows
  (`take_sync_holds`, by request slot; a rolled-back request's rows are gone and nothing is held),
  hands its response to the forwarder (`hold_response`) and asks for an immediate outbox tick. The
  response is released when the records are delivered to the external cluster, or after
  `pg_kafka.shadow_sync_timeout_ms`; on timeout the record stays pending and is retried like any
  other. Nothing is sent before the commit, so a rolled-back request never leaves a copy on the
  external broker.

What sync guarantees: an OK response means the record was committed locally, and, unless the timeout
expired first, delivered externally. It does not stall the broker: only that client's response
waits (and the responses behind it on the same connection, which Kafka orders), the worker and every
other client carry on. The old design waited on the DB thread for up to 5 s per batch, stalling all
clients while the external cluster was slow or down.

These sync-mode responses are not held, so their OK says only that the records are committed
locally:

- an idempotent producer's retry of a batch already appended (Kafka answers it with the original
  offsets, nothing is inserted, so no outbox row is written for it), even while the original's
  records are not delivered yet; the original's own response was held, and its rows are forwarded
  as usual;
- the records of a group-commit batch beyond the first 10 000 sync rows awaiting the commit
  (`SYNC_PENDING_CAP` in `store.rs`, a bound on the worker's memory): a response whose records are
  all beyond it goes out at once, one with some of them waits only for those within it; all of
  them are forwarded as usual;
- transactional records (see Transactional Produce);
- every record while `pg_kafka.shadow_bootstrap_servers` is empty: no external broker is
  configured, so nothing claims the rows (they wait in the outbox and go out once one is) and a
  hold would only delay the response by the whole sync timeout.

With `shadow_sync_timeout_ms = 0` sync topics behave like async ones.

## Outbox Rows, Retries and Dead Letters

`kafka.shadow_tracking` columns: `external_offset` (set = delivered), `forwarded_at` (last claim or
failure), `retry_count` (failed delivery attempts), `attempt_open` (claimed, ack not yet applied),
`dead` (`retry_count` at the retry cap; an index key, see below),
`error_message` (last failure; withheld from `pgkafka_reader`).

The claim (`SpiShadowDb::claim_due_outbox_rows`) takes, in row-key order, up to
`min(shadow_batch_size, 8192 - in flight)` rows that are pending, under the retry cap, not in flight
in this worker, whose message still exists, that are not backing off (failed, attempt closed, and
`forwarded_at` within `retry_backoff_ms * 2^(retry_count-1)`, at most 30 s), and that have no
backing-off row of their partition below them. It opens their attempts and returns payload, headers,
timestamp, external topic name and the `restart` flag. It reads the pending index up to the limit
(O(limit), not O(backlog)); the first backing-off row per partition comes from the small partial
index `idx_shadow_tracking_retrying`. Both indexes are keyed `(topic_id, partition_id, dead, ...)`
and every probe bounds its scan by index conditions (`dead = false`, `local_offset` below the
partition's first backing-off row), so neither a backing-off head nor dead letters make a claim read
the rows behind them. Every pending row has `dead = (retry_count >= cap)` before every claim: the
statements that raise `retry_count` (a failure ack, a lost attempt counted by the claim) set `dead`
with it, replay clears both, and a full sync (two index ranges per partition, so
O(partitions with pending rows)) runs only when the flags may disagree with the cap: on the worker's
first claim, on a schema found current again, after a reload that changed `shadow_max_retries` (dead
letters below a raised cap are due again, rows at a lowered one stop), and after a sync that did not
commit. A dead letter whose `retry_count` is lowered by hand (not by replay) is claimed again only after
the next worker start or cap change. A full claim requests another tick at once (at least 5 ms after
the last), unless every ack the tick applied was `NotAttempted`: the forwarder is answering without
sending, and the rows it gave back are due again at once, so an immediate tick would only claim them
again. While `pg_kafka.shadow_bootstrap_servers` is empty nothing is claimed at all (the forwarder
would answer every record `NotAttempted`): produces keep writing outbox rows, and they are forwarded
once a broker is configured.

Acks are applied in three statements per tick (delivered, failed, not attempted). Delivered sets
`external_offset` and counts `messages_forwarded` once per row (a duplicate ack matches nothing).
Failed bumps `retry_count`, records the error, starts the backoff and counts `messages_failed`; at the
cap the row is a dead letter, logged once. Not attempted only closes the attempt. A row whose attempt
is still open but that this worker no longer tracks (worker restart, or an in-flight entry evicted
after 150 s, above the forwarder's 120 s delivery timeout) lost its ack: the claim takes it again and
counts the lost attempt as a failure, so a forward that never answers still reaches the cap. A dead
letter stays pending until it is replayed (`kafka.replay_shadow_messages`) or the cap is raised.

At-least-once and duplicates: the idempotent producer suppresses duplicates of its own retries
within one producer session. A record re-sent by a new producer (rebuilt after a fatal error or a
settings change) or after a lost ack can land twice. Consumers that need exactly-once should
deduplicate on an application id.

`DROP EXTENSION` takes the outbox with it. A re-created extension starts `kafka.topics.id` again,
so its first rows reuse the keys of rows the old outbox had dispatched: when the worker finds the
schema again it forgets every forward still in flight, moves to a new schema epoch and tells the
forwarder first, which drops the old forwards' fences and queued records, releases the produce
responses it holds for them (`sync` mode: they are sent without waiting any longer for the external
ack; their records are committed locally) and stamps its acks with the epoch. A late ack of an old forward is then ignored instead of finalizing (or
charging an attempt to) the new row that shares its key; the old records may still reach the
external broker.

### Replay

`kafka.replay_shadow_messages(p_topic_id INT, p_from_offset BIGINT DEFAULT 0, p_to_offset BIGINT DEFAULT NULL)`
inserts (or resets to pending, closing any open attempt) a `kafka.shadow_tracking` row for every
committed or non-transactional message of that topic in `[p_from_offset, p_to_offset)` (`NULL` = to
the end), across all partitions, and returns the number of rows re-queued.

The re-queued rows stay locked until the caller's transaction ends. The outbox tick never waits
for such a row: the claim locks its candidates `FOR UPDATE SKIP LOCKED` (one primary-key probe
each) and takes, in each partition, only the candidates below that partition's first row another
transaction holds, so a held row stops its own partition at that row (its records still go out in
offset order) and every other partition is claimed as usual; the ack statements skip held rows too,
and an ack they skip stays queued, its row in flight, until a tick after the replay ends applies it.
The dead-flag sync skips held rows and runs again at the next claim. So an open replay delays the
partitions whose rows it holds, from their first held row on, and nothing else; once it commits
or rolls back, the next tick (within about 250 ms) forwards them.

The tick runs with a transaction-local `lock_timeout` of 50 ms (or `pg_kafka.worker_lock_timeout_ms`,
if lower) for the waits that remain: a relation lock on an outbox table (DDL on
`kafka.shadow_tracking`, or a `LOCK TABLE`). Each of the tick's statements
waits at most that long; a wait that runs out ends its subtransaction (the acks or the poll), and
the tick runs those two, so a tick stops the DB thread for at most about
2 x 50 ms of lock waits (plus a wait that ended just short of the timeout in an earlier statement
of the same subtransaction). `kafka.shadow_metrics` is not among them: its write comes last and
has its own, much shorter bound (see "Metrics"). A tick
that ran out of a lock wait keeps its acks (their rows in flight) and is followed by the next one
after the usual 250 ms: it does not back off, since the wait ends when its holder commits, not
when the outbox recovers. The tick cannot stay in a lock cycle with a session that locks the
same rows in another order: its wait ends within the timeout, long before that session's deadlock
check.

### Metrics

`kafka.shadow_metrics` rows are shared counters, one per partition, that another session can hold
(an operator's `SELECT ... FOR UPDATE` or `UPDATE` in an open transaction), in a table another
session can lock. No client request writes them: a Produce, or an EndTxn commit, to a sampled topic
counts its sampled-out records in memory, and the delivery and failure acks count theirs in memory
once the tick that applied them committed.

The tick writes every count not written yet **last**, after its acks and its claim and after its
own outcome is decided, so the write has no say in when the next tick runs or what it claims. It
is up to three steps, each in a subtransaction of its own under a `lock_timeout` of 1 ms:

1. Add the counts to the partitions' existing rows, each locked `FOR UPDATE SKIP LOCKED`. A row
   another session holds is skipped and its counts stay in memory until a write finds it free;
   the writes leave it out for a second after finding it held, so a held row is probed about
   once a second however often the other partitions' counts are written.
   A write covers at most 1,000 partitions (about 13 ms on the test host), the next in key order after where the
   last one ended, wrapping round, each partition's counts whole; the others wait in memory for
   the next ticks. So after a long hold over many partitions the catch-up is spread over ticks
   (100,000 partitions: 100 ticks) instead of one statement that stopped the DB thread for over a
   second, and every partition is reached within its share of them however busy the others are.
2. Only if a partition has no row yet: insert those rows. This is the one statement that can meet
   a row inserted by a transaction still open (an insert waits for that transaction whatever its
   `ON CONFLICT` says); it then gives up after the 1 ms, and step 1's updates stand. A partition
   whose topic no longer exists gets no row and its counts are dropped.
3. When a sweep is due: delete the rows whose topic no longer exists (below).

What can be held, and what it costs:

| Held by another session | The write | Cost to the DB thread |
|-------------------------|-----------|-----------------------|
| `LOCK TABLE` in ACCESS SHARE, ROW SHARE, ROW EXCLUSIVE or SHARE UPDATE EXCLUSIVE mode (also autovacuum, `ANALYZE`, `REINDEX CONCURRENTLY`) | Not affected (no conflict with the write's ROW EXCLUSIVE) | None |
| `LOCK TABLE` in SHARE, SHARE ROW EXCLUSIVE, EXCLUSIVE or ACCESS EXCLUSIVE mode; `VACUUM FULL`, `ALTER TABLE`, `TRUNCATE`, `REINDEX`; any of them queued behind a reader's open transaction | Step 1 gives up after 1 ms; every count stays in memory | 1 ms per attempt, one attempt a second |
| A partition's row (`SELECT ... FOR UPDATE`, `UPDATE`, `DELETE` in an open transaction) | That partition is skipped, and left out of the writes for a second; the others are written | One probe of each held row a second (about 7 ms for 1,000 held rows on the test host); a write that found every row it was to update held waits a second before the next, as after a failure |
| A row inserted by an open transaction for a partition that has counts and no row yet | Step 2 gives up after 1 ms; the partitions that have a row are written by step 1 | 1 ms per attempt, one attempt a second |

A write that failed (a lock wait that ran out, or any other error) is tried again one second
later, not at the next tick, and is logged at the 1st, 2nd, 4th, 8th... failure in a row
(`Shadow metrics: counts not written ...`, with the error's message and SQLSTATE, or that a lock
wait ran out). After three failed writes in a row the next one starts after the partitions the
failing one covered, whose counts stay in memory and come round again in their turn: a partition
whose counts make the statement fail (none should) holds back only the partitions written with it
(all of them while there are no more than a write covers). So whatever is held on the table, for
however long, the acks are applied and the records claimed and forwarded as if nothing were, sync-mode responses
are released as usual, and the counters catch up, exactly once, within about a second of the
holder's commit or rollback (more partitions than a write covers: a write a tick, 250 ms, after
that). `last_forwarded_at` is when the forwarder learned of the partition's latest delivery, not
when its count reached the table. It is a `TIMESTAMP`, local time in the worker's `TimeZone`, and
moves only to a later delivery, compared as instants: when the clocks go back, a later delivery
has an earlier local time, and the column follows it (a stored time from the repeated hour is taken
as the earlier of the two instants it can stand for). Changing the worker's `TimeZone` while it
runs (a reload) reinterprets the stored local times: after a change westward (to a zone whose
offset is lower, e.g. from `Asia/Tokyo` to `UTC`) a stored time reads as a later instant than it
was, and `last_forwarded_at` does not move until a delivery is later than that, i.e. it stays
frozen for the difference of the offsets (9 hours in that example); after a change eastward it
moves at the next delivery. Set `TimeZone` once, or `UPDATE kafka.shadow_metrics SET
last_forwarded_at = NULL` after a change (the next delivery sets it).

The table has no foreign key to `kafka.topics`, and DeleteTopics does not touch it (a delete inside
the request would wait for a held row, on the DB thread). The worker removes the rows of deleted
topics in step 3: a sweep of the whole table (one row per partition that ever had a count, read
twice; at most 10,000 rows deleted per sweep, rows another session holds skipped). It runs when the
worker starts, at the first tick after a DeleteTopics commits, and every 10 minutes (which is when
the rows of a topic deleted by SQL, `DELETE FROM kafka.topics`, go); never more often than every
5 s, which is also when a sweep that left rows behind runs again.

With `pg_kafka.shadow_mode_enabled` off nothing is claimed, but the tick still runs, every 250 ms,
while the worker holds something to settle: acks of forwards dispatched before the switch went off
(applied as usual, so their rows are not sent again when it comes back on), counts not written
yet, or a due sweep. With nothing left it does not run.

The counts not written yet live in the worker's memory (one entry per partition): a worker restart
loses them, so the counters can fall short by what the last ticks before a crash, or a write that
never got its locks, had not written (the outbox rows themselves, and so forwarding and `lag`, are
unaffected).

```sql
SELECT kafka.replay_shadow_messages(
    (SELECT id FROM kafka.topics WHERE name = 'orders'), 0, NULL);
```

### Observability

- `kafka.shadow_partition_status` (view, one row per partition that has outbox rows or metrics):
  `lag` = records of the partition still to forward (pending rows under the cap; exact under
  sampling, since sampled-out records are never queued, and 0 when caught up), `dead_lettered`,
  `in_flight`, `oldest_pending_offset`, `last_forwarded_offset`, and the three counters.
- `kafka.shadow_status` (view, per topic): config, summed counters, `lag` (sum of the partition
  lags), `dead_lettered`, `max_partition_lag`.
- `kafka.shadow_metrics`: per-partition `messages_forwarded`, `messages_failed`, `messages_skipped`,
  `last_forwarded_offset`, `last_forwarded_at` (the latest delivery's time), written only while
  `shadow_metrics_enabled`; the rows of a deleted topic are removed by the worker.
- `kafka.metrics`, category `shadow`: `forwarded`, `failed`, `lag` (all pending rows, dead letters
  included).
- Logs: no per-produce lines; a failing outbox tick (for example after `DROP EXTENSION`; not a lock wait that ran out, which retries every tick) pauses up to 30 s and logs at the
  1st, 2nd, 4th, 8th... failure in a row. A `kafka.shadow_metrics` write that fails is logged the
  same way and pauses only itself.

## E2E Test Setup Sequence

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         E2E TEST SETUP SEQUENCE                                  │
├─────────────────────────────────────────────────────────────────────────────────┤
│                                                                                  │
│   ┌─────────────────────────────────────────────────────────────────────────┐   │
│   │  ONE-TIME SETUP (shadow_test_setup, kafka_test/src/shadow/helpers.rs)    │   │
│   │  Runs once per test process via an AtomicBool guard                     │   │
│   │                                                                          │   │
│   │  ┌─────────────────────────────────────────────────────────────────┐    │   │
│   │  │  1. ALTER SYSTEM SET pg_kafka.config_reload_interval_ms = 2000  │    │   │
│   │  │  2. SELECT pg_reload_conf()   (SIGHUP → immediate reload)       │    │   │
│   │  │  3. Sleep 500 ms              (worker loop wakes every 100 ms)  │    │   │
│   │  └─────────────────────────────────────────────────────────────────┘    │   │
│   └─────────────────────────────────────────────────────────────────────────┘   │
│                                        │                                         │
│                                        ▼                                         │
│   ┌─────────────────────────────────────────────────────────────────────────┐   │
│   │  PER-TEST SETUP (enable_shadow_mode)                                     │   │
│   │                                                                          │   │
│   │  ┌─────────────────────────────────────────────────────────────────┐    │   │
│   │  │  1. Ensure topic exists (get/create topic_id)                    │    │   │
│   │  │  2. ALTER SYSTEM SET pg_kafka.shadow_mode_enabled = true         │    │   │
│   │  │  3. ALTER SYSTEM SET pg_kafka.shadow_bootstrap_servers =         │    │   │
│   │  │       get_internal_bootstrap_servers()  (172.18.0.2:9095)       │    │   │
│   │  │  4. ALTER SYSTEM SET pg_kafka.shadow_security_protocol =         │    │   │
│   │  │       'PLAINTEXT'                                                │    │   │
│   │  │  5. INSERT INTO kafka.shadow_config ... ON CONFLICT (topic_id)   │    │   │
│   │  │       DO UPDATE  (BEFORE the reload, so the reload sees it)      │    │   │
│   │  │  6. SELECT pg_reload_conf()                                      │    │   │
│   │  │  7. Sleep 500 ms                                                 │    │   │
│   │  └─────────────────────────────────────────────────────────────────┘    │   │
│   └─────────────────────────────────────────────────────────────────────────┘   │
│                                        │                                         │
│                                        ▼                                         │
│   ┌─────────────────────────────────────────────────────────────────────────┐   │
│   │  TEST EXECUTION                                                          │   │
│   │                                                                          │   │
│   │  1. Verify external Kafka ready (producer.fetch_metadata, 10s timeout)  │   │
│   │  2. Produce message to pg_kafka (port 9092)                             │   │
│   │  3. Verify in local DB (ctx.db().query)                                 │   │
│   │  4. Verify in external Kafka (consumer from localhost:9093)             │   │
│   └─────────────────────────────────────────────────────────────────────────┘   │
│                                        │                                         │
│                                        ▼                                         │
│   ┌─────────────────────────────────────────────────────────────────────────┐   │
│   │  CLEANUP (TestContext::cleanup)                                          │   │
│   │                                                                          │   │
│   │  - Delete messages from kafka.messages                                  │   │
│   │  - Delete topic from kafka.topics (cascades kafka.shadow_config and     │   │
│   │    kafka.shadow_tracking rows)                                          │   │
│   │  - Delete consumer offsets for created groups                           │   │
│   │  - GUCs are deliberately NOT reset (a reset SIGHUP could race the next  │   │
│   │    test's setup); disable_shadow_mode() resets them when a test asks    │   │
│   └─────────────────────────────────────────────────────────────────────────┘   │
│                                                                                  │
└─────────────────────────────────────────────────────────────────────────────────┘
```

## Channel Capacity

Neither channel between the DB thread and the forwarder loses anything. The DB thread dispatches
at most 8192 records in flight, below the forward channel's 10 000, so a record send does not fail
for lack of room (if it ever does, the attempt is closed without counting it and the row is claimed
again). The forwarder keeps acks the ack channel cannot take yet and sends them later instead of
dropping them.

## Running the Shadow Tests

The shadow E2E tests need the external broker (`docker compose up -d external-kafka`, which CI does
before the `shadow` category) and run sequentially (`parallel_safe: false`), because each one sets
global shadow GUCs. The broker's listeners, the static address pg_kafka forwards to and the
troubleshooting steps are in [SHADOW_MODE_TESTING.md](SHADOW_MODE_TESTING.md).
