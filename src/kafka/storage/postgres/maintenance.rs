//! Background maintenance SQL: the retention sweep, time-partition maintenance,
//! timed-out transactions and aborted-row cleanup.
//!
//! The sweep's decisions (which window applies, what to do with a leaf, when to stop)
//! are pure functions in [`retention`]; this module runs the statements they call for.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::time::{Duration, Instant};

use super::producers::{bump_producer_epoch, reset_producer_sequences};
use super::{internal, PostgresStore};
use crate::kafka::error::{KafkaError, Result};
use crate::kafka::storage::retention::{
    self, ExpiryItem, FoundWork, Lap, LeafAction, MaintenanceLockWait, PassClock, PassStep,
    SweepClock, TimePartition, MAINTENANCE_LOCK_KEY, MAX_CONTENTS_PROBES_PER_PASS,
    MAX_PARTITION_DROPS_PER_PASS, MAX_RETENTION_WINDOW_MS, RETENTION_DELETE_BATCH, SWEEP_STATE,
    TERMINAL_TXN_ID_BYTES_PER_BATCH,
};
use pgrx::pg_sys::panic::CaughtError;
use pgrx::prelude::*;
use pgrx::spi::{SpiClient, SpiTupleTable};

// Only the messages-table retention (the policy an operator tunes) is a GUC,
// `pg_kafka.message_retention_hours`; the auxiliary windows below are constants that
// match Kafka's own defaults where one exists (DR-1/DR-2, DEEP-REVIEW-2026-07).

/// Grace period before physically deleting `txn_state='aborted'` rows. Aborted rows
/// are already invisible to consumers; the grace only avoids churning rows a
/// concurrent diagnostic query might be looking at.
pub const ABORTED_MESSAGE_GRACE: Duration = Duration::from_secs(60);
/// Idle window after which a producer id (and its sequences) is reclaimed.
/// Kafka: `transactional.id.expiration.ms` defaults to 7 days.
pub(super) const PRODUCER_ID_RETENTION: Duration = Duration::from_hours(168);
/// How far a producer's `last_active_at` may fall behind its appends: half the
/// expiration window (`producers::read_producer_state` refreshes it once it is older).
pub(super) const PRODUCER_ACTIVITY_REFRESH: Duration =
    Duration::from_secs(PRODUCER_ID_RETENTION.as_secs() / 2);
/// How old a producer's `last_active_at` is when the sweep prunes it:
/// [`PRODUCER_ID_RETENTION`] plus [`PRODUCER_ACTIVITY_REFRESH`]. A producer's last append
/// is at most the refresh interval newer than its `last_active_at`, so one this idle has
/// appended nothing for the whole retention window, and the prune knows that from the
/// producer row alone: it does not read the producer's sequence rows (one per partition
/// it wrote) to find a recent one. A producer is therefore pruned once it has been idle
/// for between 7 and 10.5 days.
pub(super) const PRODUCER_PRUNE_IDLE: Duration =
    Duration::from_secs(PRODUCER_ID_RETENTION.as_secs() + PRODUCER_ACTIVITY_REFRESH.as_secs());
/// Age after which terminal (`CompleteCommit`/`CompleteAbort`) transaction rows are
/// deleted. Matches [`PRODUCER_ID_RETENTION`] so a transaction row never outlives its
/// producer.
const TERMINAL_TXN_RETENTION: Duration = PRODUCER_ID_RETENTION;
/// Age after which successfully forwarded shadow-outbox rows are deleted.
const SHADOW_DELIVERED_RETENTION: Duration = Duration::from_hours(24);

/// The sweep's pass budget ([`retention::RETENTION_PASS_BUDGET`], or the test-only
/// `pg_kafka.test_retention_pass_budget_ms`).
fn pass_budget() -> Duration {
    retention::pass_budget(crate::config::TEST_RETENTION_PASS_BUDGET_MS.get())
}

/// Row counts deleted by one retention sweep (see [`PostgresStore::run_retention_sweep`]).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RetentionSweepStats {
    pub aborted_messages: u64,
    pub expired_messages: u64,
    /// Whole time partitions (leaves of kafka.messages) dropped by retention.
    pub dropped_partitions: u64,
    pub stale_producers: u64,
    pub terminal_transactions: u64,
    pub shadow_delivered_rows: u64,
    /// Shadow-outbox rows below their partition's log start: their message is gone
    /// (retention, DeleteRecords), so they can never be forwarded.
    pub shadow_orphaned_rows: u64,
}

impl RetentionSweepStats {
    /// Every row (and leaf) the sweep removed.
    pub fn total(&self) -> u64 {
        self.aborted_messages
            + self.expired_messages
            + self.dropped_partitions
            + self.stale_producers
            + self.terminal_transactions
            + self.shadow_delivered_rows
            + self.shadow_orphaned_rows
    }
}

/// A leaf of kafka.messages as the sweep sees it: the pure-planning view plus its
/// bounds as timestamptz datums, which go back into SQL unchanged. Never as text: a
/// timestamptz printed under DateStyle SQL, Postgres or German carries a zone
/// abbreviation that reads back through `timezone_abbreviations`, not TimeZone, so it
/// can come back hours away from the bound (IST as +02:00 instead of +05:30).
struct Leaf {
    partition: TimePartition,
    lower: Option<TimestampWithTimeZone>,
    upper: Option<TimestampWithTimeZone>,
}

/// What one batch of row deletes removes from its leaf.
#[derive(Debug, Clone, Copy)]
enum BatchFilter {
    /// `topic_id`'s rows older than `window_ms`, except pending transactional rows.
    Expired { topic_id: i32, window_ms: i64 },
    /// Aborted transactional rows older than `grace_ms`, of every topic.
    Aborted { grace_ms: i64 },
}

impl BatchFilter {
    /// The batch's row predicate on the alias `m`; `$1` is the topic, `$2` the age in
    /// milliseconds (`$1` is unused by [`BatchFilter::Aborted`]). The aborted predicate
    /// matches the partial index idx_messages_txn_aborted (created_at) WHERE txn_state =
    /// 'aborted', so a leaf with no aborted rows costs one probe of an empty index.
    fn predicate(self) -> &'static str {
        match self {
            BatchFilter::Expired { .. } => {
                "m.topic_id = $1
                 AND m.created_at < NOW() - $2::bigint * INTERVAL '1 millisecond'
                 AND (m.txn_state IS NULL OR m.txn_state <> 'pending')"
            }
            BatchFilter::Aborted { .. } => {
                "m.txn_state = 'aborted'
                 AND m.created_at < NOW() - $2::bigint * INTERVAL '1 millisecond'"
            }
        }
    }

    /// `($1, $2)` for [`BatchFilter::predicate`].
    fn args(self) -> (i32, i64) {
        match self {
            BatchFilter::Expired {
                topic_id,
                window_ms,
            } => (topic_id, window_ms),
            BatchFilter::Aborted { grace_ms } => (0, grace_ms),
        }
    }
}

/// Every topic's effective retention window.
struct TopicWindows {
    /// `None`: kept forever.
    by_topic: HashMap<i32, Option<i64>>,
    /// The topics with a window.
    finite: Vec<(i32, i64)>,
}

impl TopicWindows {
    fn window(&self, topic_id: i32) -> Option<i64> {
        self.by_topic.get(&topic_id).copied().flatten()
    }
}

/// The partitions a sweep removed rows from, each with the offset after the last one
/// it removed: their log start must advance, and their offset counter must stay past
/// the removed offsets (a partition written without a `kafka.partition_offsets` row
/// would otherwise restart at 0 once retention empties it).
#[derive(Debug, Default)]
struct AffectedPartitions(HashMap<(i32, i32), i64>);

impl AffectedPartitions {
    /// Record that offsets before `next_offset` were removed from the partition.
    fn removed(&mut self, topic_id: i32, partition_id: i32, next_offset: i64) {
        let entry = self
            .0
            .entry((topic_id, partition_id))
            .or_insert(next_offset);
        *entry = (*entry).max(next_offset);
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Parallel `(topic_ids, partition_ids, next_offsets)` columns for unnest().
    fn into_columns(self) -> (Vec<i32>, Vec<i32>, Vec<i64>) {
        let mut topic_ids = Vec::with_capacity(self.0.len());
        let mut partition_ids = Vec::with_capacity(self.0.len());
        let mut next_offsets = Vec::with_capacity(self.0.len());
        for ((topic_id, partition_id), next_offset) in self.0 {
            topic_ids.push(topic_id);
            partition_ids.push(partition_id);
            next_offsets.push(next_offset);
        }
        (topic_ids, partition_ids, next_offsets)
    }
}

/// A whole number of seconds for SQL interval arithmetic.
fn whole_seconds(d: Duration) -> i64 {
    i64::try_from(d.as_secs()).unwrap_or(i64::MAX)
}

/// Row count of a `DELETE ... RETURNING` result.
fn row_count(rows: usize) -> u64 {
    u64::try_from(rows).unwrap_or(u64::MAX)
}

impl PostgresStore {
    /// One pass of the storage-lifecycle sweep (DR-1/DR-2, DEEP-REVIEW-2026-07): the
    /// worker calls it every retention interval, and `pg_kafka_run_retention_sweep()`
    /// runs the same pass on demand. It deletes aborted rows past `aborted_grace`,
    /// expired messages, stale producer ids and sequences, terminal transaction rows,
    /// shadow-outbox rows whose message is gone, and delivered shadow-outbox rows.
    ///
    /// Cost: the pass runs on the single worker DB thread, whatever the retention
    /// settings (with `message_retention_hours = 0` too), so its cost must not grow
    /// with the stored data when there is little to do. Every step is index-driven
    /// (the aborted rows through the partial index idx_messages_txn_aborted, the
    /// delivered and orphaned outbox rows through idx_shadow_tracking_delivered and the
    /// primary key, the producer and transaction prunes through indexes on
    /// last_active_at, last_updated_at and transactions.producer_id) and works in turns
    /// of one bounded statement ([`RETENTION_DELETE_BATCH`] rows of each table it
    /// touches, one leaf, one probe, one drop; the producer and transaction prunes count
    /// the rows below their parents too, [`PRUNE_CHILD_ROWS_PER_BATCH`] of a child table,
    /// and none of their deletes fires a per-row cascade that finds a row), which [`retention::run_pass`] schedules: one turn per step with work,
    /// then the rest of [`retention::RETENTION_PASS_BUDGET`] to the steps that still
    /// have work, least-served first, each step resuming at the next pass where this one
    /// left it. The module docs of [`retention`] state and prove the guarantees: every
    /// item of every step within a bounded number of passes at any budget, a pass at
    /// most the budget plus one turn per step, no budget left idle while a step has
    /// work, and found drops and trims kept until done. The full contents probe of a leaf
    /// runs only where some topic can be wholly expired, at most
    /// [`MAX_CONTENTS_PROBES_PER_PASS`] per pass; the other past leaves get one
    /// emptiness check (a single statement for all of them).
    ///
    /// Expired messages (ADR-001: kafka.messages is time-partitioned):
    /// * a past time leaf whose every topic is wholly expired (the leaf's upper bound
    ///   is older than the topic's window) and that holds no pending transactional row
    ///   is DROPPED whole (`kafka.drop_message_partition`, which re-checks under its
    ///   lock);
    /// * a past leaf that must stay (a topic with a longer or infinite window, or a
    ///   pending row) gets the bounded row delete for its wholly expired topics;
    /// * a topic whose window is shorter than one leaf (`partition_minutes`) is
    ///   expired row by row everywhere; longer windows are enforced a leaf at a time
    ///   (Kafka segment semantics, see [`retention::row_level_expiry`]), and rows still
    ///   in the DEFAULT leaf are always expired row by row.
    ///
    /// `message_retention_hours` <= 0 disables the global window (per-topic
    /// `retention.ms` still applies); pending transactional rows are never deleted
    /// regardless of age.
    ///
    /// Offset monotonicity: neither deletes nor drops touch
    /// `kafka.partition_offsets.next_offset`, and every offset producer/read path
    /// takes `GREATEST(next_offset, MAX+1)` (BUG-3), so removing rows cannot cause
    /// offset reuse or a high-watermark regression. Both advance `log_start_offset`
    /// (forward only) for every partition they touched, so the reported earliest
    /// offset tracks retention. Consumers positioned before a retention cutoff get a
    /// standard Kafka out-of-range reset, as with a real broker's retention.
    ///
    /// Concurrency: the whole pass runs under the partition-maintenance lock
    /// ([`MAINTENANCE_LOCK_KEY`]), taken before its first statement, so sweeps (the
    /// worker's and on-demand ones) and partition maintenance never overlap. Without it
    /// one sweep, holding ROW EXCLUSIVE on kafka.messages and the row locks of its
    /// deletes, waits for ACCESS EXCLUSIVE to drop a leaf, while another, holding ROW
    /// EXCLUSIVE too, waits for those rows or for the lock: a deadlock. `lock` says
    /// whether to queue for the lock or, if another session holds it, skip the pass
    /// (`Ok(None)`). A drop's ACCESS EXCLUSIVE lock on kafka.messages is held until the
    /// pass commits: once a session has waited [`WAITER_GRACE`] for it (or for any lock
    /// the pass holds), the pass ends after the turn in progress
    /// ([`SweepPass::after_turn`]).
    ///
    /// Lock waits: the pass is one transaction, which holds every row it deleted or
    /// locked until it commits, and `pg_kafka_run_retention_sweep()` runs it in a session
    /// of its own beside the worker, whose group commit holds the rows of every request
    /// of a batch until one commit (and beside the shadow forwarder's acks, operators'
    /// SQL). So once a pass holds a row, none of its statements waits for a row lock
    /// another transaction holds: waiting for one while holding a row the other
    /// transaction then writes (a Produce that upserts a counter the pass needs and then
    /// refreshes a producer the pass pruned; an ack batch that updates an outbox row the
    /// reaper waits for and then one it deleted) closed a cycle, and the deadlock detector
    /// failed a client's request or the sweep. Every row delete and lock of the pass
    /// skips the rows other transactions hold (`FOR UPDATE SKIP LOCKED`). The prunes
    /// delete from the leaves up, so no delete of theirs reaches a row through ON DELETE
    /// CASCADE that the statement did not lock itself: a statement locks and deletes a
    /// bounded number of the child rows of its parents (a terminal transaction's
    /// partitions, groups and pending offsets, a producer's cached batches and then its
    /// sequence rows: a DeleteTopics deletes a topic's rows of them without the parent),
    /// and deletes a parent only once its snapshot shows no child of it
    /// ([`terminal_transactions_batch`], [`producer_prune_sql`]); a parent whose child
    /// another transaction holds, or adds, stays for a later pass. The exception is the
    /// offset counters whose log start it moves ([`advance_log_start`]), which it cannot
    /// skip and polls for instead, never queueing; a drop, which queues for its table
    /// locks, runs after the pass holds a row only while no session waits for the pass
    /// and with one short attempt ([`DropStep`]). A turn that finds a
    /// counter still held, or a session waiting for this transaction, rolls back its own
    /// statements and ends the pass ([`PassClock::ended`]), whose commit then frees the
    /// rows that session waits for; what it left goes to the next pass. A session that
    /// has waited [`WAITER_GRACE`] for a lock of the pass (a row it deleted or locked,
    /// kafka.messages after a drop) ends the pass the same way, after the turn in
    /// progress ([`SweepPass::after_turn`]): a worker statement waits for the pass at
    /// most the grace plus one turn (one bounded statement, or one drop) and the poll of
    /// one counter, not the rest of the budget, and it can no longer be the end of a
    /// cycle through the pass. Waits for the maintenance lock do not count: a sweep
    /// queued for it waits for the whole pass by design ([`waiting_for_pass`]).
    /// Relation locks are taken as by any statement: a delete's ROW EXCLUSIVE on
    /// kafka.messages and its leaf can queue behind a session that waits for a stronger
    /// lock on them (DDL such as ALTER TABLE, or LOCK TABLE), until that session's
    /// lock_timeout or the holder it waits for ends. With a worker batch also waiting for
    /// a row of the pass, that DDL closes a three-way cycle (pass, DDL, batch), which
    /// deadlock detection breaks by failing one of them: run such DDL as the ADR-001
    /// section "Your own DDL on kafka.messages" says, with a lock_timeout.
    pub fn run_retention_sweep(
        &self,
        message_retention_hours: i32,
        aborted_grace: Duration,
        partition_minutes: i32,
        lock: MaintenanceLockWait,
    ) -> Result<Option<RetentionSweepStats>> {
        if !Self::take_maintenance_lock(lock)? {
            return Ok(None);
        }
        let pass_start = Instant::now();
        let width_ms = retention::partition_width_ms(partition_minutes);

        Spi::connect_mut(|client| {
            let windows = load_topic_windows(client, message_retention_hours)?;
            let now_ms = database_now_ms(client)?;
            let partitioned = has_time_partitions(client)?;
            let leaves = list_leaves(client, partitioned)?;
            let default_has_rows = default_leaf_has_rows(client, partitioned)?;
            let partitions: Vec<TimePartition> =
                leaves.iter().map(|l| l.partition.clone()).collect();
            let by_oid: HashMap<u32, &Leaf> = leaves.iter().map(|l| (l.partition.oid, l)).collect();
            let state = &SWEEP_STATE;
            let mut found = state.found();
            found.retain_current(&partitions, now_ms, |t| windows.window(t));

            let shortest = windows.finite.iter().map(|&(_, w)| w).min();
            let (probe, check_empty) = retention::split_past_leaves(&partitions, now_ms, shortest);
            let check_empty: Vec<&Leaf> = check_empty
                .iter()
                .filter_map(|p| by_oid.get(&p.oid).copied())
                .collect();
            for oid in empty_leaves(client, &check_empty)? {
                if let Some(leaf) = by_oid.get(&oid) {
                    found.record_empty(&leaf.partition);
                }
            }

            let mut aborted =
                AbortedStep::new(&leaves, partitioned, now_ms, aborted_grace, &state.aborted);
            let mut probes = ProbeStep {
                lap: Lap::new(
                    probe.iter().map(|l| (retention::leaf_key(l), *l)).collect(),
                    &state.probe,
                    MAX_CONTENTS_PROBES_PER_PASS,
                ),
                windows: &windows,
                now_ms,
            };
            let items = retention::expiry_items(
                &partitions,
                &windows.finite,
                SweepClock { now_ms, width_ms },
                default_has_rows,
                &found,
            );
            let mut expiry = ExpiryStep {
                lap: Lap::new(
                    items.into_iter().map(|i| (i.key(), i)).collect(),
                    &state.expiry,
                    usize::MAX,
                ),
                leaves: &by_oid,
                partitioned,
            };
            let drops_allowed = read_committed(client)?;
            if !drops_allowed {
                crate::pg_warning!(
                    "pg_kafka: this retention sweep drops no time partition: it runs outside \
                     READ COMMITTED, and its snapshot cannot see rows committed while a drop \
                     waits for its locks; a READ COMMITTED sweep drops them"
                );
            }
            let mut drops = DropStep {
                lap: Lap::new(found.drops(), &state.drop, MAX_PARTITION_DROPS_PER_PASS),
                blocked: !drops_allowed,
            };
            let mut terminal = BatchStep::new(Batch::TerminalTransactions);
            let mut producers = BatchStep::new(Batch::StaleProducers);
            let mut delivered = BatchStep::new(Batch::DeliveredShadowRows);
            let mut orphaned = BatchStep::new(Batch::OrphanedShadowRows);

            let mut pass = SweepPass::new(client, pass_start, &mut found);
            // The probes (reads only) lead (phase 0, their share of the budget), so the
            // drops they find are known before any step holds a row. Phase 1 order: the
            // drops first, while the pass holds no row: a pass that holds one (an offset
            // counter of a partition it trimmed, which a Produce then waits for while it
            // holds ROW EXCLUSIVE on kafka.messages) can take no drop's lock until it
            // commits, and an on-demand pass in a fresh session has no later pass that
            // remembers what its probes found. After the first drop the pass holds
            // kafka.messages, so no worker statement waits for its rows and later drops
            // keep their gate open ([`DropStep`]); the pass ends once a session has
            // waited [`WAITER_GRACE`] for it ([`SweepPass::after_turn`]). Then terminal
            // transactions before the producer prune (their foreign key on producer_ids
            // keeps those producers); the orphaned outbox rows after the row deletes
            // whose log starts they read.
            retention::run_pass_led(
                &mut [
                    &mut probes,
                    &mut drops,
                    &mut aborted,
                    &mut expiry,
                    &mut terminal,
                    &mut producers,
                    &mut delivered,
                    &mut orphaned,
                ],
                &mut pass,
                pass_budget(),
                1,
            )?;
            Ok(Some(pass.stats))
        })
        .map_err(internal("run_retention_sweep"))
    }

    /// Take the partition-maintenance lock for this transaction ([`MaintenanceLockWait`]);
    /// returns whether it is held.
    fn take_maintenance_lock(lock: MaintenanceLockWait) -> Result<bool> {
        Spi::connect(|client| {
            let row = client.select(lock.lock_sql(), Some(1), &[MAINTENANCE_LOCK_KEY.into()])?;
            Ok(row
                .first()
                .get_by_name::<bool, _>("locked")?
                .unwrap_or(false))
        })
        .map_err(internal("take_maintenance_lock"))
    }

    /// ADR-001 partition maintenance: make sure time partitions of `partition_minutes`
    /// exist for now and the next [`retention::PARTITIONS_AHEAD`] widths, and move any
    /// row the DEFAULT leaf caught into its proper leaf. The DDL runs inside the
    /// SECURITY DEFINER function `kafka.ensure_message_partitions`, so the worker role
    /// needs only EXECUTE on it. Returns the number of leaves created. The worker
    /// calls this at start and every retention interval; the SQL function
    /// `pg_kafka_run_partition_maintenance()` runs it on demand.
    pub fn ensure_time_partitions(&self, partition_minutes: i32) -> Result<i64> {
        let minutes = partition_minutes.clamp(
            retention::MIN_PARTITION_MINUTES,
            retention::MAX_PARTITION_MINUTES,
        );
        Spi::connect_mut(|client| {
            let table = client.update(
                "SELECT kafka.ensure_message_partitions($1, $2)::bigint AS created",
                None,
                &[minutes.into(), retention::PARTITIONS_AHEAD.into()],
            )?;
            Ok(table.first().get_by_name::<i64, _>("created")?.unwrap_or(0))
        })
        .map_err(internal("ensure_time_partitions"))
    }

    pub(super) fn abort_timed_out_transactions(timeout: Duration) -> Result<Vec<String>> {
        // RV-7: each transaction's own timeout_ms (the client's transaction.timeout.ms
        // from InitProducerId) applies; `timeout` is only the fallback for a NULL one.
        let default_timeout_ms = i64::try_from(timeout.as_millis()).unwrap_or(i64::MAX);
        crate::pg_debug!(
            "PostgresStore::abort_timed_out_transactions: default_timeout={default_timeout_ms}ms"
        );

        Spi::connect_mut(|client| {
            let table = client.select(
                "SELECT transactional_id, producer_id, producer_epoch
                 FROM kafka.transactions
                 WHERE state = 'Ongoing'
                   AND started_at < NOW() - (COALESCE(timeout_ms, $1) || ' milliseconds')::interval",
                None,
                &[default_timeout_ms.into()],
            )?;

            let mut aborted = Vec::new();
            for row in table {
                // NOT NULL columns of a row that exists: the fallbacks are unreachable.
                let txn_id: String = row.get_by_name("transactional_id")?.unwrap_or_default();
                let producer_id: i64 = row.get_by_name("producer_id")?.unwrap_or(0);
                let producer_epoch: i16 = row.get_by_name("producer_epoch")?.unwrap_or(0);

                client.update(
                    "UPDATE kafka.messages SET txn_state = 'aborted'
                     WHERE producer_id = $1 AND producer_epoch = $2 AND txn_state = 'pending'",
                    None,
                    &[producer_id.into(), producer_epoch.into()],
                )?;
                client.update(
                    "DELETE FROM kafka.txn_pending_offsets WHERE transactional_id = $1",
                    None,
                    &[txn_id.as_str().into()],
                )?;

                // Fence the timed-out producer, as Kafka does, by moving it to its next
                // epoch: otherwise the stalled producer could resume with the same epoch
                // (AddPartitionsToTxn accepts CompleteAbort -> Ongoing), add more
                // partitions and commit only the part written after the abort. An
                // exhausted epoch gets a fresh producer id instead (bump_producer_epoch,
                // as for InitProducerId); the transaction row follows it through its ON
                // UPDATE CASCADE foreign key. An epoch that already moved is left alone.
                let current = client.select(
                    "SELECT epoch FROM kafka.producer_ids WHERE producer_id = $1",
                    Some(1),
                    &[producer_id.into()],
                )?;
                let still_current = !current.is_empty()
                    && current.first().get_by_name::<i16, _>("epoch")? == Some(producer_epoch);
                let new_epoch = if still_current {
                    bump_producer_epoch(client, producer_id, producer_epoch)?.1
                } else {
                    producer_epoch
                };
                // The new epoch (or id) restarts sequence numbers.
                reset_producer_sequences(client, producer_id)?;
                client.update(
                    "UPDATE kafka.transactions
                     SET state = 'CompleteAbort', producer_epoch = $2, last_updated_at = NOW()
                     WHERE transactional_id = $1",
                    None,
                    &[txn_id.as_str().into(), new_epoch.into()],
                )?;

                crate::pg_debug!("Aborted timed-out transaction: {txn_id}");
                aborted.push(txn_id);
            }
            Ok(aborted)
        })
        .map_err(internal("abort_timed_out_transactions"))
    }

    /// The aborted-row part of the sweep on its own (`MaintenanceStore`), with the
    /// same per-leaf, index-driven, budgeted turns as in [`Self::run_retention_sweep`].
    pub(super) fn cleanup_aborted_messages(older_than: Duration) -> Result<u64> {
        crate::pg_debug!(
            "PostgresStore::cleanup_aborted_messages: older_than={}s",
            older_than.as_secs()
        );
        let pass_start = Instant::now();
        Spi::connect_mut(|client| {
            let now_ms = database_now_ms(client)?;
            let partitioned = has_time_partitions(client)?;
            let leaves = list_leaves(client, partitioned)?;
            let mut aborted = AbortedStep::new(
                &leaves,
                partitioned,
                now_ms,
                older_than,
                &SWEEP_STATE.aborted,
            );
            let mut found = FoundWork::new();
            let mut pass = SweepPass::new(client, pass_start, &mut found);
            retention::run_pass(&mut [&mut aborted], &mut pass, pass_budget())?;
            Ok(pass.stats.aborted_messages)
        })
        .map_err(internal("cleanup_aborted_messages"))
    }
}

/// Each topic's effective window ([`retention::effective_retention_window_ms`]): the
/// per-topic `retention.ms` (settable with IncrementalAlterConfigs) overrides the
/// global GUC; >= 0 enforces that window even when the global sweep is off, < 0 pins
/// the topic to infinite retention, NULL falls back to the GUC.
fn load_topic_windows(
    client: &SpiClient<'_>,
    message_retention_hours: i32,
) -> Result<TopicWindows> {
    let topics = client.select(
        "SELECT id, retention_ms FROM kafka.topics ORDER BY id",
        None,
        &[],
    )?;
    let mut by_topic = HashMap::new();
    let mut finite = Vec::new();
    for row in topics {
        let id: i32 = row.get_by_name("id")?.unwrap_or(0);
        let retention_ms: Option<i64> = row.get_by_name("retention_ms")?;
        let window =
            retention::effective_retention_window_ms(retention_ms, message_retention_hours);
        by_topic.insert(id, window);
        if let Some(window_ms) = window {
            finite.push((id, window_ms));
        }
    }
    Ok(TopicWindows { by_topic, finite })
}

/// The database clock, in epoch milliseconds.
fn database_now_ms(client: &SpiClient<'_>) -> Result<i64> {
    Ok(client
        .select(
            "SELECT (EXTRACT(EPOCH FROM NOW()) * 1000)::bigint AS now_ms",
            None,
            &[],
        )?
        .first()
        .get_by_name("now_ms")?
        .unwrap_or(0))
}

/// Whether the schema has time partitions. A schema older than 0.1.0 (a new binary
/// before ALTER EXTENSION UPDATE) has none and no kafka.message_partitions(): the
/// sweep then treats the whole table as one DEFAULT-like leaf (expiry row by row,
/// nothing to drop).
fn has_time_partitions(client: &SpiClient<'_>) -> Result<bool> {
    Ok(client
        .select(
            "SELECT to_regprocedure('kafka.message_partitions()') IS NOT NULL AS p",
            None,
            &[],
        )?
        .first()
        .get_by_name("p")?
        .unwrap_or(false))
}

/// Whether the DEFAULT leaf holds any row (one probe; an unpartitioned table counts as
/// non-empty). Row expiry has a work item in the DEFAULT leaf for every topic with a
/// window, so when it is empty (the usual case: partition maintenance moves its rows
/// out) those items are left out instead of each costing a statement.
fn default_leaf_has_rows(client: &SpiClient<'_>, partitioned: bool) -> Result<bool> {
    if !partitioned {
        return Ok(true);
    }
    Ok(client
        .select(
            "SELECT EXISTS (SELECT 1 FROM kafka.messages_default) AS e",
            None,
            &[],
        )?
        .first()
        .get_by_name("e")?
        .unwrap_or(true))
}

/// The leaves, oldest first (DEFAULT and the upgrade's MINVALUE leaf first).
fn list_leaves(client: &SpiClient<'_>, partitioned: bool) -> Result<Vec<Leaf>> {
    let sql = if partitioned {
        "SELECT partition_oid::bigint AS oid, partition_name, is_default,
                lower_bound, upper_bound,
                (EXTRACT(EPOCH FROM lower_bound) * 1000)::bigint AS lower_ms,
                (EXTRACT(EPOCH FROM upper_bound) * 1000)::bigint AS upper_ms
         FROM kafka.message_partitions()
         ORDER BY lower_bound NULLS FIRST, upper_bound"
    } else {
        "SELECT 0::bigint AS oid, 'messages'::text AS partition_name, true AS is_default,
                NULL::timestamptz AS lower_bound, NULL::timestamptz AS upper_bound,
                NULL::bigint AS lower_ms, NULL::bigint AS upper_ms"
    };
    let mut leaves = Vec::new();
    for row in client.select(sql, None, &[])? {
        let oid: i64 = row.get_by_name("oid")?.unwrap_or(0);
        let oid = u32::try_from(oid)
            .map_err(|_| KafkaError::Internal(format!("partition oid {oid} out of range")))?;
        leaves.push(Leaf {
            partition: TimePartition {
                oid,
                name: row.get_by_name("partition_name")?.unwrap_or_default(),
                lower_ms: row.get_by_name("lower_ms")?,
                upper_ms: row.get_by_name("upper_ms")?,
                is_default: row.get_by_name("is_default")?.unwrap_or(false),
            },
            lower: row.get_by_name("lower_bound")?,
            upper: row.get_by_name("upper_bound")?,
        });
    }
    Ok(leaves)
}

/// Where one batch of row deletes in `leaf` runs.
fn delete_target(leaf: &Leaf, partitioned: bool) -> DeleteTarget<'_> {
    if !partitioned {
        DeleteTarget::Unpartitioned
    } else if leaf.partition.is_default {
        DeleteTarget::DefaultLeaf
    } else {
        DeleteTarget::Leaf(Some(leaf))
    }
}

/// The state the steps of one pass share ([`retention::run_pass`]'s context).
struct SweepPass<'p, 'conn> {
    client: &'p mut SpiClient<'conn>,
    pass_start: Instant,
    /// What earlier passes and this one found to drop or trim.
    found: &'p mut FoundWork,
    /// Trims and drops this pass's probes found, for the expiry and drop steps to take
    /// in the same pass.
    new_trims: Vec<ExpiryItem>,
    new_drops: Vec<(i64, retention::FoundDrop)>,
    /// A turn deleted or locked a row: another transaction may now wait for this one,
    /// so a drop (which queues for its table locks) runs in the rest of the pass only
    /// with one short attempt and while no session waits for a row of the pass
    /// ([`DropStep`]).
    holds_rows: bool,
    /// A log start moved since the orphaned-outbox reaper's last turn.
    log_start_moved: bool,
    /// A turn gave up on a row another transaction holds: the pass ends.
    contended: bool,
    /// The pass dropped a leaf: it holds ACCESS EXCLUSIVE on kafka.messages and the
    /// counters of the leaf's partitions, so later drops run as with [`Self::holds_rows`].
    dropped: bool,
    /// A session waits for a lock the pass holds: the pass ends.
    waited_for: bool,
    stats: RetentionSweepStats,
}

impl<'p, 'conn> SweepPass<'p, 'conn> {
    fn new(
        client: &'p mut SpiClient<'conn>,
        pass_start: Instant,
        found: &'p mut FoundWork,
    ) -> Self {
        SweepPass {
            client,
            pass_start,
            found,
            new_trims: Vec::new(),
            new_drops: Vec::new(),
            holds_rows: false,
            log_start_moved: false,
            contended: false,
            dropped: false,
            waited_for: false,
            stats: RetentionSweepStats::default(),
        }
    }

    /// Run a turn's removal `remove` (which records the partitions it removed from in
    /// the [`AffectedPartitions`] it is given) and the log-start update of those
    /// partitions ([`advance_log_start`]) in one subtransaction: if the update cannot
    /// have a counter row, the removal is rolled back with it, the pass ends, and
    /// `Ok(None)` is returned; nothing was removed whose log start did not move.
    fn remove_and_advance<T>(
        &mut self,
        remove: impl FnOnce(&mut SpiClient<'conn>, &mut AffectedPartitions) -> Result<T>,
    ) -> Result<Option<T>> {
        let client = &mut *self.client;
        let done = in_subtransaction(|| {
            let mut affected = AffectedPartitions::default();
            let removed = remove(client, &mut affected)?;
            let moved = !affected.is_empty();
            if !advance_log_start(client, affected)? {
                return Ok(None);
            }
            Ok(Some((removed, moved)))
        })?;
        if let Some((removed, moved)) = done {
            self.log_start_moved |= moved;
            Ok(Some(removed))
        } else {
            self.contended = true;
            Ok(None)
        }
    }
}

impl PassClock for SweepPass<'_, '_> {
    fn elapsed(&self) -> Duration {
        self.pass_start.elapsed()
    }

    fn ended(&self) -> bool {
        self.contended || self.waited_for
    }

    /// End the pass once another session has waited [`WAITER_GRACE`] for a lock it
    /// holds: the rows it deleted or locked, or kafka.messages after a drop (every write
    /// and read through the parent, the worker's Produce and Fetch among them, then waits
    /// until this transaction ends). The pass commits then instead of running the rest
    /// of its budget while they wait; what it left goes to the next pass. Checked only
    /// once the pass holds something (a pass that has deleted nothing and dropped nothing
    /// holds no lock a client statement needs). Cost: one read of pg_locks per turn
    /// ([`waiting_for_pass`]), against a turn of one bounded statement.
    fn after_turn(&mut self) {
        if self.waited_for || !(self.holds_rows || self.dropped) {
            return;
        }
        // A failed check ends the pass too: committing early is always safe.
        self.waited_for =
            waiting_for_pass(self.client, WAITER_GRACE, Waits::AnyLock).unwrap_or(true);
    }
}

/// Which waits [`waiting_for_pass`] counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Waits {
    /// A wait for any lock of the pass (rows, kafka.messages after a drop): what keeps
    /// another session, the worker's Produce and Fetch above all, from going on.
    AnyLock,
    /// A wait for a row the pass deleted or locked (`transactionid` or `tuple` locks):
    /// the only waits that can close a cycle with a wait of the pass, which waits for
    /// row locks (an offset counter) or, in a drop, for kafka.messages. A session blocked
    /// on a relation lock the pass's own drop holds (ACCESS EXCLUSIVE on kafka.messages
    /// and the leaf, SHARE ROW EXCLUSIVE on kafka.topics) cannot hold a counter of a
    /// partition the pass touched while it also writes kafka.messages: the drop's lock
    /// was granted only after every such writer committed. Counting such a waiter made a
    /// drop of a partition without a counter row (or with one a worker batch held for a
    /// moment) give up its counter poll at once, roll the drop back and end the pass,
    /// whenever any Produce or Fetch came in after the drop.
    RowLocks,
}

/// How long a session may wait for a lock of a pass that holds rows or a dropped leaf
/// before the pass ends ([`SweepPass::after_turn`]). Ending at the first waiter made a
/// pass under any steady traffic (a Produce or Fetch waits for kafka.messages behind a
/// drop's ACCESS EXCLUSIVE lock) drop one leaf and do nothing else; with the grace a pass
/// keeps going for a few more turns (a drop takes 10-30 ms), and a writer waits for it at
/// most the grace plus one turn.
const WAITER_GRACE: Duration = Duration::from_millis(100);

/// Whether another session has waited at least `min_wait` for a lock this transaction
/// holds, other than the partition-maintenance lock ([`MAINTENANCE_LOCK_KEY`]): a sweep
/// or a maintenance pass queued for that one waits for the whole pass by design (and
/// holds nothing this pass can need: it queues before it takes any lock but the
/// extension's), so neither ending the pass nor giving up a counter poll for it does
/// anything but hand the work to it. One read of pg_locks, and `pg_blocking_pids` for
/// each waiting session only. A wait whose start Postgres has not recorded yet
/// (`waitstart` NULL for a moment) counts as just begun; before PG14 (no `waitstart`)
/// every wait counts as at least `min_wait` old.
fn waiting_for_pass(client: &SpiClient<'_>, min_wait: Duration, kind: Waits) -> Result<bool> {
    #[cfg(feature = "pg13")]
    const OLD_ENOUGH: &str = "$2 >= 0";
    #[cfg(not(feature = "pg13"))]
    const OLD_ENOUGH: &str =
        "$2 <= 0 OR l.waitstart <= clock_timestamp() - $2 * INTERVAL '1 millisecond'";
    let min_wait_ms = i64::try_from(min_wait.as_millis()).unwrap_or(i64::MAX);
    Ok(client
        .select(
            &format!(
                "SELECT EXISTS (
                     SELECT 1 FROM (SELECT DISTINCT l.pid FROM pg_locks l
                                    WHERE NOT l.granted AND l.pid IS NOT NULL
                                      AND l.pid <> pg_backend_pid()
                                      AND NOT (l.locktype = 'advisory' AND l.objsubid = 1
                                               AND ((l.classid::int8 << 32) | l.objid::int8) = $1)
                                      AND ({OLD_ENOUGH})
                                      AND ($3 OR l.locktype IN ('transactionid', 'tuple'))) w
                     WHERE pg_backend_pid() = ANY (pg_blocking_pids(w.pid))) AS waits"
            ),
            Some(1),
            &[
                MAINTENANCE_LOCK_KEY.into(),
                min_wait_ms.into(),
                matches!(kind, Waits::AnyLock).into(),
            ],
        )?
        .first()
        .get_by_name::<bool, _>("waits")?
        .unwrap_or(false))
}

/// Run `f` in an internal subtransaction (the sequence PL/pgSQL's exception blocks
/// use): `Ok(Some(_))` releases it into the pass, `Ok(None)` and `Err(_)` roll it back.
/// A lock-not-available ERROR inside it (`FOR UPDATE NOWAIT`, a `lock_timeout`) is
/// caught and rolled back as `Ok(None)`; any other ERROR is rolled back and raised
/// again.
fn in_subtransaction<T>(f: impl FnOnce() -> Result<Option<T>>) -> Result<Option<T>> {
    // SAFETY: called inside a transaction on the backend's main thread; every path
    // releases or rolls back the subtransaction begun here and restores the memory
    // context and resource owner saved first, as PL/pgSQL's exception blocks do.
    let outcome = unsafe {
        let old_context = pg_sys::CurrentMemoryContext;
        let old_owner = pg_sys::CurrentResourceOwner;
        pg_sys::BeginInternalSubTransaction(std::ptr::null());
        pg_sys::MemoryContextSwitchTo(old_context);
        let outcome = match catch_unwind(AssertUnwindSafe(f)) {
            Ok(Ok(Some(value))) => {
                pg_sys::ReleaseCurrentSubTransaction();
                Ok(Ok(Some(value)))
            }
            Ok(other) => {
                pg_sys::RollbackAndReleaseCurrentSubTransaction();
                Ok(other)
            }
            Err(payload) => {
                pg_sys::FlushErrorState();
                pg_sys::RollbackAndReleaseCurrentSubTransaction();
                Err(payload)
            }
        };
        pg_sys::MemoryContextSwitchTo(old_context);
        pg_sys::CurrentResourceOwner = old_owner;
        outcome
    };
    match outcome {
        Ok(result) => result,
        Err(payload) if is_lock_not_available(payload.as_ref()) => Ok(None),
        Err(payload) => resume_unwind(payload),
    }
}

/// Whether a caught panic payload is a Postgres lock-not-available ERROR (55P03).
fn is_lock_not_available(payload: &(dyn std::any::Any + Send)) -> bool {
    match payload.downcast_ref::<CaughtError>() {
        Some(
            CaughtError::PostgresError(r)
            | CaughtError::ErrorReport(r)
            | CaughtError::RustPanic { ereport: r, .. },
        ) => r.sql_error_code() == PgSqlErrorCode::ERRCODE_LOCK_NOT_AVAILABLE,
        None => false,
    }
}

/// Delete aborted transactional rows older than the grace, leaf by leaf (leaves that
/// start after the cutoff cannot hold any), one [`RETENTION_DELETE_BATCH`] batch a
/// turn, a leaf until caught up. Each batch is confined to one leaf and found through
/// that leaf's partial index idx_messages_txn_aborted, so the cost follows the aborted
/// rows, not the leaf's size: a leaf without any costs one probe of an empty index. The
/// leaves are a [`Lap`] ([`retention::SweepState::aborted`]): starting from the oldest
/// every time, passes on many retained leaves (or with the budget spent elsewhere)
/// would never reach the newest. Aborted rows are invisible to every reader, so their
/// removal moves no log start.
struct AbortedStep<'l> {
    lap: Lap<'static, i64, &'l Leaf>,
    filter: BatchFilter,
    partitioned: bool,
}

impl<'l> AbortedStep<'l> {
    fn new(
        leaves: &'l [Leaf],
        partitioned: bool,
        now_ms: i64,
        grace: Duration,
        cursor: &'static retention::KeyCursor<i64>,
    ) -> Self {
        let grace_ms = i64::try_from(grace.as_millis())
            .unwrap_or(i64::MAX)
            .min(MAX_RETENTION_WINDOW_MS);
        let eligible = leaves
            .iter()
            .filter(|l| retention::may_hold_expired(&l.partition, now_ms, grace_ms))
            .map(|l| (retention::leaf_key(&l.partition), l))
            .collect();
        AbortedStep {
            lap: Lap::new(eligible, cursor, usize::MAX),
            filter: BatchFilter::Aborted { grace_ms },
            partitioned,
        }
    }
}

impl PassStep<SweepPass<'_, '_>, KafkaError> for AbortedStep<'_> {
    fn has_work(&self, _: &SweepPass<'_, '_>) -> bool {
        !self.lap.is_done()
    }

    fn turn(&mut self, ctx: &mut SweepPass<'_, '_>) -> Result<()> {
        let Some(&(_, leaf)) = self.lap.current() else {
            return Ok(());
        };
        let n = delete_batch(
            ctx.client,
            self.filter,
            delete_target(leaf, self.partitioned),
            None,
        )?;
        ctx.holds_rows |= n > 0;
        ctx.stats.aborted_messages += n;
        self.lap
            .served(!retention::batch_was_full(n, RETENTION_DELETE_BATCH));
        Ok(())
    }
}

/// Whether this transaction runs at READ COMMITTED. Only there does
/// `kafka.drop_message_partition` re-check a leaf with a snapshot taken after its lock
/// wait; at REPEATABLE READ or SERIALIZABLE it refuses every drop, so the sweep skips
/// its drop step and keeps the found leaves for a later pass.
fn read_committed(client: &SpiClient<'_>) -> Result<bool> {
    Ok(client
        .select(
            "SELECT current_setting('transaction_isolation') = 'read committed' AS rc",
            Some(1),
            &[],
        )?
        .first()
        .get_by_name::<bool, _>("rc")?
        .unwrap_or(false))
}

/// The past leaves among `candidates` that hold no row: one statement for all of
/// them, each probe pruned to its own leaf by the bounds (run-time pruning) and
/// stopping at the first live row.
fn empty_leaves(client: &SpiClient<'_>, candidates: &[&Leaf]) -> Result<Vec<u32>> {
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let oids: Vec<i64> = candidates
        .iter()
        .map(|l| i64::from(l.partition.oid))
        .collect();
    let lowers: Vec<Option<TimestampWithTimeZone>> = candidates.iter().map(|l| l.lower).collect();
    let uppers: Vec<Option<TimestampWithTimeZone>> = candidates.iter().map(|l| l.upper).collect();
    let mut empty = Vec::new();
    for row in client.select(
        // LATERAL ... LIMIT 1, not NOT EXISTS: the planner turns NOT EXISTS into a
        // hash anti join that reads every leaf whole; the LIMIT keeps a nested loop
        // whose rescans prune the Append to the one leaf (run-time pruning) and stop
        // at its first row.
        "SELECT l.oid
         FROM unnest($1::int8[], $2::timestamptz[], $3::timestamptz[]) AS l(oid, lo, up)
         LEFT JOIN LATERAL (
             SELECT true AS found FROM kafka.messages m
             WHERE m.created_at >= COALESCE(l.lo, '-infinity')
               AND m.created_at < COALESCE(l.up, 'infinity')
               AND m.tableoid = l.oid::oid
             LIMIT 1) e ON true
         WHERE e.found IS NULL",
        None,
        &[oids.into(), lowers.into(), uppers.into()],
    )? {
        let oid: i64 = row.get_by_name("oid")?.unwrap_or(0);
        if let Ok(oid) = u32::try_from(oid) {
            empty.push(oid);
        }
    }
    Ok(empty)
}

/// The contents probes: for a past leaf where some topic can be wholly expired
/// ([`retention::needs_contents_probe`]), `kafka.message_partition_contents` (one btree
/// descent per (topic, partition) it holds) and [`retention::classify_leaf`], one leaf a
/// turn, at most [`MAX_CONTENTS_PROBES_PER_PASS`] per pass, rotating over the
/// candidates ([`retention::SweepState::probe`]). What a probe finds goes to
/// [`FoundWork`], where the expiry and drop steps take it from, in this pass or a later
/// one. Every other past leaf can only be dropped if it is empty: one statement before
/// the pass checks them all. With no finite window anywhere (the default), no leaf is
/// probed.
struct ProbeStep<'l> {
    lap: Lap<'static, i64, &'l TimePartition>,
    windows: &'l TopicWindows,
    now_ms: i64,
}

impl PassStep<SweepPass<'_, '_>, KafkaError> for ProbeStep<'_> {
    fn has_work(&self, _: &SweepPass<'_, '_>) -> bool {
        !self.lap.is_done()
    }

    fn turn(&mut self, ctx: &mut SweepPass<'_, '_>) -> Result<()> {
        let Some(&(key, leaf)) = self.lap.current() else {
            return Ok(());
        };
        let row = ctx.client.select(
            "SELECT topic_ids, has_pending
             FROM kafka.message_partition_contents($1::bigint::oid::regclass)",
            None,
            &[i64::from(leaf.oid).into()],
        )?;
        let row = row.first();
        let present: Vec<Option<i32>> = row.get_by_name("topic_ids")?.unwrap_or_default();
        let present: Vec<i32> = present.into_iter().flatten().collect();
        let has_pending: bool = row.get_by_name("has_pending")?.unwrap_or(true);
        let action = retention::classify_leaf(key, self.now_ms, &present, has_pending, |t| {
            self.windows.window(t)
        });
        ctx.found.record_probe(leaf, &action);
        match action {
            LeafAction::Drop { expired_topics } => ctx.new_drops.push((
                key,
                retention::FoundDrop {
                    oid: leaf.oid,
                    expired_topics,
                },
            )),
            LeafAction::Trim { topics } => {
                ctx.new_trims
                    .extend(topics.into_iter().filter_map(|topic_id| {
                        self.windows.window(topic_id).map(|window_ms| ExpiryItem {
                            topic_id,
                            window_ms,
                            leaf_oid: leaf.oid,
                            leaf_key: key,
                        })
                    }));
            }
            LeafAction::Keep => {}
        }
        self.lap.served(true);
        Ok(())
    }
}

/// Row expiry: the row deletes of [`retention::expiry_items`] (the found trims and the
/// row-level items) plus the trims this pass's probes found, one
/// [`RETENTION_DELETE_BATCH`] batch a turn, an item until caught up (a short batch: a
/// trim is then done). The items are a [`Lap`] keyed by (topic, leaf)
/// ([`retention::SweepState::expiry`]), so a pass with little budget left still moves on
/// through them, and an item with a large backlog takes a turn per rotation instead of
/// every pass.
///
/// Each statement is confined to one leaf: through the parent with the leaf's bounds
/// (so the planner prunes to it) and its tableoid (ctid is only unique within one
/// table), or directly on kafka.messages_default. The per-topic cutoff is one constant
/// per statement, so the planner can use the leaf's idx_messages_created_at_brin or
/// its topic_id-prefixed unique index. Pending transactional rows are never deleted.
/// The window is built by multiplication: PG14 rejects a text 'N milliseconds' literal
/// above the int32 range.
///
/// Cost per turn: the statement, a hash lookup of its leaf, and pushing the trims this
/// pass's probes found since the last turn (O(log n) each, [`Lap::push`]).
struct ExpiryStep<'l> {
    lap: Lap<'static, (i32, i64), ExpiryItem>,
    /// The leaves by oid.
    leaves: &'l HashMap<u32, &'l Leaf>,
    partitioned: bool,
}

impl PassStep<SweepPass<'_, '_>, KafkaError> for ExpiryStep<'_> {
    fn has_work(&self, ctx: &SweepPass<'_, '_>) -> bool {
        !self.lap.is_done() || !ctx.new_trims.is_empty()
    }

    fn turn(&mut self, ctx: &mut SweepPass<'_, '_>) -> Result<()> {
        for item in ctx.new_trims.drain(..) {
            self.lap.push(item.key(), item);
        }
        let Some(&(key, item)) = self.lap.current() else {
            return Ok(());
        };
        let leaf = self.leaves.get(&item.leaf_oid).copied();
        let target = match leaf {
            Some(leaf) => delete_target(leaf, self.partitioned),
            None if !self.partitioned => DeleteTarget::Unpartitioned,
            None => DeleteTarget::Leaf(None),
        };
        let filter = BatchFilter::Expired {
            topic_id: item.topic_id,
            window_ms: item.window_ms,
        };
        let Some(n) = ctx.remove_and_advance(|client, affected| {
            delete_batch(client, filter, target, Some(affected))
        })?
        else {
            // A counter stayed held: the batch is rolled back and the pass ends; this
            // item stays current for the next pass.
            return Ok(());
        };
        ctx.holds_rows |= n > 0;
        ctx.stats.expired_messages += n;
        let caught_up = !retention::batch_was_full(n, RETENTION_DELETE_BATCH);
        if caught_up {
            ctx.found.trim_done(key);
        }
        self.lap.served(caught_up);
        Ok(())
    }
}

/// Where one batch of row deletes runs.
#[derive(Clone, Copy)]
enum DeleteTarget<'a> {
    /// `kafka.messages` is a plain table.
    Unpartitioned,
    /// `kafka.messages_default`, directly.
    DefaultLeaf,
    /// One time leaf, through the parent (its bounds and tableoid; `None` when the
    /// leaf is not in the listing, which leaves the bounds open).
    Leaf(Option<&'a Leaf>),
}

/// Delete one batch of at most [`RETENTION_DELETE_BATCH`] rows matching `filter`
/// from `target`, record the partitions they came from in `affected` (when given), and
/// return how many were deleted.
///
/// The batch skips the rows another transaction holds (a DeleteRecords or an EndTxn of
/// the worker's open batch, a session's own DML): it never waits for them (see "Lock
/// waits" on [`PostgresStore::run_retention_sweep`]). A skipped row stays, so the log
/// start stops at it, and a later batch or pass takes it.
///
/// Two statements: the first finds and locks the batch's rows (`FOR UPDATE SKIP
/// LOCKED`, through the indexes the predicate names) and returns their ctids; the
/// second deletes exactly those, by TID ([`TID_DELETE_SETTINGS_SQL`]). In one statement
/// (`ctid = ANY (ARRAY(subquery))`) the planner did not know the array and was free to
/// read the leaf another way and test every row against it: under stale statistics it
/// chose a BRIN bitmap scan of the whole leaf (47 s for one batch on a 990 000-row
/// leaf). Cost: the first statement's index reads, then one heap fetch per row deleted;
/// the ctids travel as one text array of at most [`RETENTION_DELETE_BATCH`] entries
/// (about 15 bytes each).
fn delete_batch(
    client: &mut SpiClient<'_>,
    filter: BatchFilter,
    target: DeleteTarget<'_>,
    affected: Option<&mut AffectedPartitions>,
) -> Result<u64> {
    let predicate = filter.predicate();
    let (topic_id, age_ms) = filter.args();
    let leaf = match target {
        DeleteTarget::Leaf(leaf) => Some(leaf),
        DeleteTarget::Unpartitioned | DeleteTarget::DefaultLeaf => None,
    };
    let lower = leaf.flatten().and_then(|l| l.lower);
    let upper = leaf.flatten().and_then(|l| l.upper);
    let oid = leaf.flatten().map_or(0, |l| i64::from(l.partition.oid));
    let (lock_sql, delete_sql) = match target {
        DeleteTarget::Unpartitioned | DeleteTarget::DefaultLeaf => {
            let table = if matches!(target, DeleteTarget::Unpartitioned) {
                "kafka.messages"
            } else {
                "kafka.messages_default"
            };
            (
                format!(
                    "SELECT COALESCE(array_agg(s.ctid::text), '{{}}') AS ctids
                     FROM (SELECT m.ctid FROM {table} m WHERE {predicate} LIMIT $3
                           FOR UPDATE OF m SKIP LOCKED) s"
                ),
                format!(
                    "DELETE FROM {table} WHERE ctid = ANY ($1::text[]::tid[])
                     RETURNING topic_id, partition_id, partition_offset"
                ),
            )
        }
        DeleteTarget::Leaf(_) => (
            format!(
                "SELECT COALESCE(array_agg(s.ctid::text), '{{}}') AS ctids
                 FROM (SELECT m.ctid FROM kafka.messages m
                       WHERE m.created_at >= COALESCE($4::timestamptz, '-infinity')
                         AND m.created_at < COALESCE($5::timestamptz, 'infinity')
                         AND m.tableoid = $6::bigint::oid
                         AND {predicate}
                       LIMIT $3
                       FOR UPDATE OF m SKIP LOCKED) s"
            ),
            "DELETE FROM kafka.messages
             WHERE created_at >= COALESCE($2::timestamptz, '-infinity')
               AND created_at < COALESCE($3::timestamptz, 'infinity')
               AND tableoid = $4::bigint::oid
               AND ctid = ANY ($1::text[]::tid[])
             RETURNING topic_id, partition_id, partition_offset"
                .to_string(),
        ),
    };
    let lock_args: Vec<pgrx::datum::DatumWithOid> = match target {
        DeleteTarget::Leaf(_) => vec![
            topic_id.into(),
            age_ms.into(),
            RETENTION_DELETE_BATCH.into(),
            lower.into(),
            upper.into(),
            oid.into(),
        ],
        DeleteTarget::Unpartitioned | DeleteTarget::DefaultLeaf => {
            vec![
                topic_id.into(),
                age_ms.into(),
                RETENTION_DELETE_BATCH.into(),
            ]
        }
    };
    let ctids: Vec<Option<String>> = client
        .update(&lock_sql, Some(1), &lock_args)?
        .first()
        .get_by_name("ctids")?
        .unwrap_or_default();
    if ctids.is_empty() {
        return Ok(0);
    }
    let saved: Vec<Option<String>> = client
        .update(TID_DELETE_SETTINGS_SQL, Some(1), &[])?
        .first()
        .get_by_name("saved")?
        .unwrap_or_default();
    let table = match target {
        DeleteTarget::Leaf(_) => client.update(
            &delete_sql,
            None,
            &[ctids.into(), lower.into(), upper.into(), oid.into()],
        )?,
        DeleteTarget::Unpartitioned | DeleteTarget::DefaultLeaf => {
            client.update(&delete_sql, None, &[ctids.into()])?
        }
    };
    let mut deleted = 0u64;
    let mut affected = affected;
    for row in table {
        deleted += 1;
        if let Some(affected) = affected.as_deref_mut() {
            let topic_id: i32 = row.get_by_name("topic_id")?.unwrap_or(0);
            let partition_id: i32 = row.get_by_name("partition_id")?.unwrap_or(0);
            let offset: i64 = row.get_by_name("partition_offset")?.unwrap_or(-1);
            affected.removed(topic_id, partition_id, offset.saturating_add(1));
        }
    }
    client.update(RESTORE_TID_DELETE_SETTINGS_SQL, None, &[saved.into()])?;
    Ok(deleted)
}

/// The planner settings under which [`delete_batch`]'s delete can only be a TID scan
/// (every other scan disabled, TID scans enabled whatever the session says), set
/// transaction-locally; returns the five settings as they were (`saved`), in the order
/// [`RESTORE_TID_DELETE_SETTINGS_SQL`] puts them back. The delete names the rows by
/// ctid, so a TID scan reads exactly them; the settings make that the plan whatever
/// the statistics say about the leaf.
const TID_DELETE_SETTINGS_SQL: &str = "
    SELECT ARRAY[o.tid, o.seq, o.bitmap, o.idx, o.ios] AS saved,
           set_config('enable_tidscan', 'on', true),
           set_config('enable_seqscan', 'off', true),
           set_config('enable_bitmapscan', 'off', true),
           set_config('enable_indexscan', 'off', true),
           set_config('enable_indexonlyscan', 'off', true)
    FROM (SELECT current_setting('enable_tidscan') AS tid,
                 current_setting('enable_seqscan') AS seq,
                 current_setting('enable_bitmapscan') AS bitmap,
                 current_setting('enable_indexscan') AS idx,
                 current_setting('enable_indexonlyscan') AS ios
          OFFSET 0) o";

/// Put back what [`TID_DELETE_SETTINGS_SQL`] read (`$1`, in its order).
const RESTORE_TID_DELETE_SETTINGS_SQL: &str = "
    SELECT set_config('enable_tidscan', $1[1], true),
           set_config('enable_seqscan', $1[2], true),
           set_config('enable_bitmapscan', $1[3], true),
           set_config('enable_indexscan', $1[4], true),
           set_config('enable_indexonlyscan', $1[5], true)";

/// Drop the found leaves (each re-checked under its lock by
/// `kafka.drop_message_partition`), one a turn, at most
/// [`MAX_PARTITION_DROPS_PER_PASS`] per pass, rotating over them
/// ([`retention::SweepState::drop`]). The step stops for the pass after a drop that ran
/// out of a lock wait: each call can wait its 2 s lock_timeout for a session that holds
/// a lock on kafka.messages or a leaf (a reader idle in transaction, a long query,
/// autovacuum), and that session blocks every further drop of the pass just as long, so
/// continuing would only stall the DB thread. That leaf stays found, and the next pass
/// starts after it; a leaf the re-check refuses is forgotten until a probe finds it
/// droppable again.
///
/// A drop queues for its table locks (in attempts of 50 ms, `kafka.lock_message_tables`).
/// Once the pass holds a row another transaction could be waiting for (it deleted or
/// locked one, [`SweepPass::holds_rows`], or it dropped a leaf, which locked the
/// counters of the leaf's partitions, [`SweepPass::dropped`]), a transaction that holds
/// ROW EXCLUSIVE on kafka.messages and waits for that row closes a cycle with a drop
/// waiting for kafka.messages. So such a drop runs only when no session waits for a row
/// of the pass ([`waiting_for_pass`]; one that does ends the drops of this pass), with
/// a transaction-local `lock_timeout` of [`DROP_LOCK_ATTEMPT_WHILE_HOLDING`]: one
/// attempt (`kafka.drop_message_partition` takes the caller's lock_timeout when it is
/// below its 2 s), so a transaction that starts waiting for the pass during the attempt
/// has the attempt over long before its deadlock check (deadlock_timeout, 1 s by
/// default), and the wait cannot close a cycle that check would see (as in
/// [`poll_without_waiting`]). After a drop the pass also holds kafka.messages itself,
/// and every write and read through it waits for the pass: a later drop's attempt can
/// still wait for a session that holds its leaf (a reader that names the leaf,
/// autovacuum, pg_dump), and with one attempt that writer waits at most 50 ms longer, not
/// the 2 s of a drop that holds nothing. The drops come first in a pass, before any step
/// holds a row ([`PostgresStore::run_retention_sweep`]); once a session has waited
/// [`WAITER_GRACE`] for the pass, it ends ([`SweepPass::after_turn`]). The log start of
/// the dropped leaf's partitions moves in the drop's own subtransaction
/// ([`SweepPass::remove_and_advance`]): if a counter stays held, the drop is rolled back
/// and the pass ends.
///
/// Cost per turn: one read of pg_locks when the pass holds something, one call of
/// `kafka.drop_message_partition` (its contents re-check is linear in the leaf's
/// (topic, partition) pairs), and the log-start update of those partitions.
struct DropStep {
    lap: Lap<'static, i64, retention::FoundDrop>,
    blocked: bool,
}

/// The `lock_timeout` of a drop while the pass holds rows or a dropped leaf: one attempt of
/// `kafka.lock_message_tables`, far below deadlock_timeout (see [`DropStep`]).
const DROP_LOCK_ATTEMPT_WHILE_HOLDING: &str = "50ms";

impl PassStep<SweepPass<'_, '_>, KafkaError> for DropStep {
    fn has_work(&self, ctx: &SweepPass<'_, '_>) -> bool {
        !self.blocked && (!self.lap.is_done() || !ctx.new_drops.is_empty())
    }

    fn turn(&mut self, ctx: &mut SweepPass<'_, '_>) -> Result<()> {
        for (key, found) in ctx.new_drops.drain(..) {
            self.lap.push(key, found);
        }
        let Some((key, found)) = self.lap.current().cloned() else {
            return Ok(());
        };
        let expired_topics = found.expired_topics;
        // A pass that dropped a leaf holds it, kafka.messages and the counters of its
        // partitions, just as a pass that deleted rows holds them.
        let holding = ctx.holds_rows || ctx.dropped;
        if holding && waiting_for_pass(ctx.client, Duration::ZERO, Waits::RowLocks)? {
            // A session waits for a row of the pass: no drop may wait for it now. The
            // leaf stays found for the next pass.
            self.lap.stop();
            self.blocked = true;
            return Ok(());
        }
        let Some((dropped, lock_timed_out)) = ctx.remove_and_advance(|client, affected| {
            let saved: Option<String> = if holding {
                client
                    .update(
                        "SELECT current_setting('lock_timeout') AS saved,
                                set_config('lock_timeout', $1, true)",
                        Some(1),
                        &[DROP_LOCK_ATTEMPT_WHILE_HOLDING.into()],
                    )?
                    .first()
                    .get_by_name("saved")?
            } else {
                None
            };
            let row = client.update(
                "SELECT dropped, topic_ids, partition_ids, next_offsets, lock_timed_out
                 FROM kafka.drop_message_partition($1::bigint::oid::regclass, $2::int4[])",
                None,
                &[i64::from(found.oid).into(), expired_topics.into()],
            )?;
            let row = row.first();
            let lock_timed_out = row
                .get_by_name::<bool, _>("lock_timed_out")?
                .unwrap_or(false);
            let dropped = row.get_by_name::<bool, _>("dropped")?.unwrap_or(false);
            if dropped {
                let topic_ids: Vec<Option<i32>> = row.get_by_name("topic_ids")?.unwrap_or_default();
                let partition_ids: Vec<Option<i32>> =
                    row.get_by_name("partition_ids")?.unwrap_or_default();
                let next_offsets: Vec<Option<i64>> =
                    row.get_by_name("next_offsets")?.unwrap_or_default();
                for ((t, p), next) in topic_ids.into_iter().zip(partition_ids).zip(next_offsets) {
                    if let (Some(t), Some(p), Some(next)) = (t, p, next) {
                        affected.removed(t, p, next);
                    }
                }
            }
            if let Some(saved) = saved {
                client.update(
                    "SELECT set_config('lock_timeout', $1, true)",
                    None,
                    &[saved.into()],
                )?;
            }
            Ok((dropped, lock_timed_out))
        })?
        else {
            // A counter stayed held: the drop is rolled back and the pass ends; the leaf
            // stays found.
            return Ok(());
        };
        if dropped {
            ctx.stats.dropped_partitions += 1;
            ctx.dropped = true;
        }
        if lock_timed_out {
            self.lap.served(false);
            self.lap.stop();
            self.blocked = true;
        } else {
            ctx.found.drop_done(key);
            self.lap.served(true);
        }
        Ok(())
    }
}

/// How long [`advance_log_start`] polls for a counter row another transaction holds
/// before it gives up and the pass ends, or the session's `lock_timeout` when that is
/// lower ([`held_counter_poll`]). A worker batch holds one for its group commit (tens of
/// milliseconds); the poll outlasts that, but not a session that holds the row on
/// purpose.
const HELD_COUNTER_POLL: Duration = Duration::from_secs(1);

/// [`HELD_COUNTER_POLL`], or the session's `lock_timeout` when that is set and lower.
/// The worker's own pass runs with a short one: no worker request runs during it (one
/// DB thread), so a counter it finds held is held by another session (an operator's
/// transaction), and every client waits while the pass polls.
fn held_counter_poll(client: &SpiClient<'_>) -> Result<Duration> {
    let ms: i64 = client
        .select(
            "SELECT COALESCE((EXTRACT(EPOCH FROM
                        NULLIF(current_setting('lock_timeout'), '0')::interval) * 1000)::int8,
                    0) AS ms",
            Some(1),
            &[],
        )?
        .first()
        .get_by_name("ms")?
        .unwrap_or(0);
    Ok(u64::try_from(ms)
        .ok()
        .filter(|&ms| ms > 0)
        .map_or(HELD_COUNTER_POLL, |ms| {
            HELD_COUNTER_POLL.min(Duration::from_millis(ms))
        }))
}

/// The pause between two attempts of the poll, in seconds (`pg_sleep`).
const HELD_COUNTER_RETRY_PAUSE_S: f64 = 0.02;

/// Advance the durable log start of every partition a delete or drop touched: like
/// DeleteRecords, retention must move `partition_offsets.log_start_offset`, or a
/// partition emptied by retention reports EARLIEST = 0 and a consumer resets to offsets
/// retention already removed. Offsets grow with created_at, so retention removes an
/// offset-contiguous prefix; the new log start is the oldest surviving offset, or
/// next_offset (the high watermark) when the partition is now empty. Returns false when
/// a counter row stays held by another transaction (or a session waits for this one):
/// the caller rolls back its removal ([`SweepPass::remove_and_advance`]).
///
/// Concurrency: `pg_kafka_run_retention_sweep()` runs this in its own session while the
/// worker produces. A Produce inserts its records and then upserts the counter row,
/// holding both until it commits. So every affected counter row is locked first, and
/// the log-start UPDATE runs after, with a snapshot taken once all are held (READ
/// COMMITTED: a fresh snapshot per statement): its MIN sees the committed records whose
/// offsets its next_offset counts, and it updates rows this transaction already holds,
/// so nothing re-evaluates it against a newer counter. A Produce that reaches a counter
/// after it is locked waits for the sweep's commit, and its records are at or past the
/// next_offset the sweep read. Keep the lock before the UPDATE: an UPDATE that waited
/// for the Produce itself would re-read next_offset from the committed counter while its
/// MIN kept the old snapshot, and move the log start past the new record. Under
/// REPEATABLE READ or SERIALIZABLE a counter updated since the snapshot fails the lock
/// with a serialization error instead.
///
/// The locks never wait in the lock manager (see "Lock waits" on
/// [`PostgresStore::run_retention_sweep`]): the free counters are locked `SKIP LOCKED`
/// in one statement; each held one is polled with `FOR UPDATE NOWAIT`, one attempt every
/// [`HELD_COUNTER_RETRY_PAUSE_S`] for at most [`held_counter_poll`], each attempt after
/// checking that no session waits for a row of this transaction ([`waiting_for_pass`],
/// [`Waits::RowLocks`]): a session that does may hold the counter until it gets that
/// row, so the poll stops and the pass commits. A partition without a counter row gets one from the upsert;
/// that INSERT can only meet another transaction inserting the same row (a Produce of
/// a partition first written by direct SQL), so it runs under a 1 ms lock_timeout, once
/// no session waits for this one: a transaction that starts waiting for it afterwards
/// has the sweep's wait ended long before its deadlock check (deadlock_timeout, 1 s by
/// default), so the wait cannot close a cycle that check would see.
///
/// Cost: two statements for the affected partitions (at most the rows the turn
/// removed), the upsert and the UPDATE; a held counter adds at most
/// `HELD_COUNTER_POLL / HELD_COUNTER_RETRY_PAUSE_S` attempts of two small statements
/// each (the waiter check reads pg_locks), and there are no more held counters than
/// transactions holding them.
fn advance_log_start(client: &mut SpiClient<'_>, affected: AffectedPartitions) -> Result<bool> {
    if affected.is_empty() {
        return Ok(true);
    }
    let (topic_ids, partition_ids, next_offsets) = affected.into_columns();
    let free: HashSet<(i32, i32)> = keys_of(client.update(
        "SELECT po.topic_id, po.partition_id
         FROM kafka.partition_offsets po
         JOIN unnest($1::int4[], $2::int4[]) AS a(topic_id, partition_id)
           ON po.topic_id = a.topic_id AND po.partition_id = a.partition_id
         FOR UPDATE OF po SKIP LOCKED",
        None,
        &[topic_ids.clone().into(), partition_ids.clone().into()],
    )?)?;
    let present: HashSet<(i32, i32)> = keys_of(client.select(
        "SELECT po.topic_id, po.partition_id
         FROM kafka.partition_offsets po
         JOIN unnest($1::int4[], $2::int4[]) AS a(topic_id, partition_id)
           ON po.topic_id = a.topic_id AND po.partition_id = a.partition_id",
        None,
        &[topic_ids.clone().into(), partition_ids.clone().into()],
    )?)?;
    let held = present.difference(&free).count() > 0;
    let poll = if held || present.len() != topic_ids.len() {
        held_counter_poll(client)?
    } else {
        HELD_COUNTER_POLL
    };
    let deadline = Instant::now() + poll;
    for &(topic_id, partition_id) in present.difference(&free) {
        let locked = poll_without_waiting(client, deadline, |client| {
            client.update(
                "SELECT 1 FROM kafka.partition_offsets
                 WHERE topic_id = $1 AND partition_id = $2
                 FOR UPDATE NOWAIT",
                None,
                &[topic_id.into(), partition_id.into()],
            )?;
            Ok(())
        })?;
        if !locked {
            return Ok(false);
        }
    }
    // A partition written without a counter row (direct SQL, rows older than the
    // counter) gets one now: once its rows are gone nothing else remembers its log end.
    let upsert = |client: &mut SpiClient<'_>| -> Result<()> {
        client.update(
            "INSERT INTO kafka.partition_offsets (topic_id, partition_id, next_offset)
             SELECT a.topic_id, a.partition_id, a.next_offset
             FROM unnest($1::int4[], $2::int4[], $3::int8[]) AS a(topic_id, partition_id, next_offset)
             ON CONFLICT (topic_id, partition_id) DO UPDATE
                 SET next_offset = GREATEST(kafka.partition_offsets.next_offset,
                                            EXCLUDED.next_offset)",
            None,
            &[
                topic_ids.clone().into(),
                partition_ids.clone().into(),
                next_offsets.clone().into(),
            ],
        )?;
        Ok(())
    };
    if present.len() == topic_ids.len() {
        // Every row is held by this transaction: the upsert updates them only.
        upsert(client)?;
    } else {
        let inserted = poll_without_waiting(client, deadline, |client| {
            // Set back below on success; a failed attempt's rollback restores it.
            let saved: String = client
                .update(
                    "SELECT current_setting('lock_timeout') AS saved,
                            set_config('lock_timeout', '1ms', true)",
                    Some(1),
                    &[],
                )?
                .first()
                .get_by_name("saved")?
                .unwrap_or_default();
            upsert(client)?;
            client.update(
                "SELECT set_config('lock_timeout', $1, true)",
                None,
                &[saved.into()],
            )?;
            Ok(())
        })?;
        if !inserted {
            return Ok(false);
        }
    }
    client.update(
        "UPDATE kafka.partition_offsets po
         SET log_start_offset = GREATEST(
                 po.log_start_offset,
                 COALESCE((SELECT MIN(m.partition_offset) FROM kafka.messages m
                           WHERE m.topic_id = po.topic_id AND m.partition_id = po.partition_id),
                          po.next_offset))
         FROM unnest($1::int4[], $2::int4[]) AS a(topic_id, partition_id)
         WHERE po.topic_id = a.topic_id AND po.partition_id = a.partition_id",
        None,
        &[topic_ids.into(), partition_ids.into()],
    )?;
    Ok(true)
}

/// The `(topic_id, partition_id)` pairs of a result.
fn keys_of(table: SpiTupleTable<'_>) -> Result<HashSet<(i32, i32)>> {
    let mut keys = HashSet::new();
    for row in table {
        let topic_id: i32 = row.get_by_name("topic_id")?.unwrap_or(0);
        let partition_id: i32 = row.get_by_name("partition_id")?.unwrap_or(0);
        keys.insert((topic_id, partition_id));
    }
    Ok(keys)
}

/// Run `attempt` (which must not wait in the lock manager beyond a lock_timeout of a
/// few milliseconds) in a subtransaction until it takes its lock, pausing
/// [`HELD_COUNTER_RETRY_PAUSE_S`] between attempts; gives up (false) at `deadline` or
/// as soon as a session waits for a row of this transaction. Every attempt is made after that
/// check, so an attempt's own wait, if any, never closes a cycle another session's
/// deadlock check could see (see [`advance_log_start`]).
fn poll_without_waiting(
    client: &mut SpiClient<'_>,
    deadline: Instant,
    mut attempt: impl FnMut(&mut SpiClient<'_>) -> Result<()>,
) -> Result<bool> {
    loop {
        if waiting_for_pass(client, Duration::ZERO, Waits::RowLocks)? {
            return Ok(false);
        }
        if in_subtransaction(|| attempt(client).map(Some))?.is_some() {
            return Ok(true);
        }
        if Instant::now() >= deadline {
            return Ok(false);
        }
        client.update(
            "SELECT pg_sleep($1)",
            None,
            &[HELD_COUNTER_RETRY_PAUSE_S.into()],
        )?;
    }
}

/// The steps that delete one batch of an auxiliary table's due rows a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Batch {
    /// [`terminal_transactions_batch`].
    TerminalTransactions,
    /// [`stale_producers_batch`].
    StaleProducers,
    /// [`delivered_shadow_rows_batch`].
    DeliveredShadowRows,
    /// [`orphaned_shadow_rows_batch`], after the log-start update it reads.
    OrphanedShadowRows,
}

/// A [`Batch`] step: it has work until a batch comes back short (the prunes: until a
/// batch neither stopped at a limit nor deleted child rows, which uncovers parents for
/// the next one); the orphaned-row reaper also
/// whenever this pass has moved a log start since its last turn, so the outbox rows of
/// the messages this pass removed go in the same pass when the budget allows. Every
/// batch skips the rows other transactions hold, so a turn never waits.
struct BatchStep {
    batch: Batch,
    caught_up: bool,
}

impl BatchStep {
    fn new(batch: Batch) -> Self {
        BatchStep {
            batch,
            caught_up: false,
        }
    }
}

impl PassStep<SweepPass<'_, '_>, KafkaError> for BatchStep {
    fn has_work(&self, ctx: &SweepPass<'_, '_>) -> bool {
        !self.caught_up || (self.batch == Batch::OrphanedShadowRows && ctx.log_start_moved)
    }

    fn turn(&mut self, ctx: &mut SweepPass<'_, '_>) -> Result<()> {
        let full = |n| retention::batch_was_full(n, RETENTION_DELETE_BATCH);
        // `locked`: the batch holds a row (one it deleted, or a candidate it kept
        // because a child row was held).
        let (locked, caught_up) = match self.batch {
            Batch::TerminalTransactions => {
                let (n, locked, more) = terminal_transactions_batch(ctx.client)?;
                ctx.stats.terminal_transactions += n;
                (locked, !more)
            }
            Batch::StaleProducers => {
                let (n, locked, progress) =
                    stale_producers_batch(ctx.client, SWEEP_STATE.producer_prune.get())?;
                SWEEP_STATE.producer_prune.set(progress.cursor);
                ctx.stats.stale_producers += n;
                (locked, !progress.more)
            }
            Batch::DeliveredShadowRows => {
                let n = delivered_shadow_rows_batch(ctx.client)?;
                ctx.stats.shadow_delivered_rows += n;
                (n > 0, !full(n))
            }
            Batch::OrphanedShadowRows => {
                // It reads the log starts the turns before it moved.
                ctx.log_start_moved = false;
                let n = orphaned_shadow_rows_batch(ctx.client)?;
                ctx.stats.shadow_orphaned_rows += n;
                (n > 0, !full(n))
            }
        };
        ctx.holds_rows |= locked;
        self.caught_up = caught_up;
        Ok(())
    }
}

/// Planner settings under which a statement reads its tables only through the indexes
/// and TIDs it names, whatever the statistics say: every scan that reads a table whole
/// and every join that would (hash, merge) is disabled, index, TID and nested-loop plans
/// are enabled whatever the session says. A prune names its rows by `= ANY (ARRAY(..))`
/// of an array the planner cannot see; with statistics that call a table small (analyzed
/// when nearly empty, then filled) it chose a sequential scan that compared every row
/// with every array element, 10,000 of them: one batch took 101 s where it takes 0.8 s.
const PROBE_SETTINGS: [(&str, &str); 8] = [
    ("enable_tidscan", "on"),
    ("enable_indexscan", "on"),
    ("enable_indexonlyscan", "on"),
    ("enable_nestloop", "on"),
    ("enable_seqscan", "off"),
    ("enable_bitmapscan", "off"),
    ("enable_hashjoin", "off"),
    ("enable_mergejoin", "off"),
];

/// Run `f` under [`PROBE_SETTINGS`], set transaction-locally and put back as they were
/// right after it (an on-demand sweep runs in the caller's transaction, which goes on).
///
/// The settings stay in force while the statement runs, so they also apply to the
/// queries of the foreign keys' triggers, which run inside it and are planned at their
/// first use (the cascade of each deleted kafka.transactions row to its three child
/// tables, of each deleted sequence row to its cached batches, and for each deleted
/// producer id both the check against kafka.transactions and the NO ACTION re-check
/// that no other producer_ids row holds the key, a query of kafka.producer_ids itself).
/// That is what they are kept for: the statements' own plans no longer depend on them
/// (rows deleted by TID, each check below a candidate a scalar subquery), but a trigger
/// query does. Without the settings, with the statistics of kafka.producer_ids at
/// reltuples 3 over 706 pages and 40,000 idle producers without transactions, that
/// re-check read the whole table once for each producer deleted: one statement of the
/// prune made 10,002 sequential scans of kafka.producer_ids and took 20 to 29 s, against
/// 1.3 to 1.8 s under the settings (PG18, interleaved), and the cost grows with the
/// table. What they cost: for an empty child table an index probe costs more than
/// reading its empty heap (about 60 against 25 µs a trigger call on PG18: a bare DELETE
/// of 10,000 transactions whose child tables are all empty takes 1.9 s under the
/// settings and 0.75 s without), and the round-17 review measured one statement of each
/// prune over 40,000 producers with their terminal transactions (empty child tables) at
/// about twice the time without them (493 against 922 ms with stale statistics, 380
/// against 843 ms with fresh ones). They are kept for the whole statement because a
/// trigger's query cannot be given settings of its own.
fn with_probe_settings<T>(
    client: &mut SpiClient<'_>,
    f: impl FnOnce(&mut SpiClient<'_>) -> Result<T>,
) -> Result<T> {
    let names: Vec<&str> = PROBE_SETTINGS.iter().map(|(n, _)| *n).collect();
    let values: Vec<&str> = PROBE_SETTINGS.iter().map(|(_, v)| *v).collect();
    let saved: Vec<Option<String>> = client
        .update(
            "SELECT array_agg(o.old ORDER BY o.i) AS saved,
                    count(set_config(o.n, o.v, true))
             FROM (SELECT u.n, u.v, u.i, current_setting(u.n) AS old
                   FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS u(n, v, i)
                   OFFSET 0) o",
            Some(1),
            &[names.clone().into(), values.into()],
        )?
        .first()
        .get_by_name("saved")?
        .unwrap_or_default();
    let result = f(client);
    let restored = client.update(
        "SELECT count(set_config(u.n, u.v, true)) FROM unnest($1::text[], $2::text[]) AS u(n, v)",
        Some(1),
        &[names.into(), saved.into()],
    );
    let value = result?;
    restored?;
    Ok(value)
}

/// Child rows of one table a prune statement deletes at most: with the parents' own cap
/// ([`RETENTION_DELETE_BATCH`]) it bounds the rows a statement reads, locks and deletes,
/// whatever the fan-out below a parent.
const PRUNE_CHILD_ROWS_PER_BATCH: i64 = RETENTION_DELETE_BATCH;

/// A table whose rows hang below a pruned parent (through ON DELETE CASCADE), keyed by
/// the parent's id.
struct ChildTable {
    /// The name of the CTE that locks its rows.
    cte: &'static str,
    table: &'static str,
}

/// The children of a terminal transaction (all cascade from kafka.transactions; their
/// primary keys lead with the transactional id).
const TXN_CHILDREN: [ChildTable; 3] = [
    ChildTable {
        cte: "parts_locked",
        table: "kafka.txn_partitions",
    },
    ChildTable {
        cte: "groups_locked",
        table: "kafka.txn_groups",
    },
    ChildTable {
        cte: "offsets_locked",
        table: "kafka.txn_pending_offsets",
    },
];

/// The tables below a producer: its sequences (no foreign key; the prune deletes them)
/// and their cached batches (which cascade from the sequences). Both primary keys lead
/// with the producer id.
const PRODUCER_SEQUENCES: ChildTable = ChildTable {
    cte: "seqs_locked",
    table: "kafka.producer_sequences",
};
const PRODUCER_BATCHES: ChildTable = ChildTable {
    cte: "batches_locked",
    table: "kafka.producer_batches",
};

/// Which of `children` exist in this schema (a 0.0.0 schema, which an on-demand sweep can
/// run against, has neither kafka.txn_partitions, kafka.txn_groups nor
/// kafka.producer_batches). One catalog lookup per table.
fn present_children<'a>(
    client: &SpiClient<'_>,
    children: &'a [ChildTable],
) -> Result<Vec<&'a ChildTable>> {
    let names: Vec<&str> = children.iter().map(|c| c.table).collect();
    let table = client.select(
        "SELECT to_regclass(u.n) IS NOT NULL AS present
         FROM unnest($1::text[]) WITH ORDINALITY AS u(n, i) ORDER BY u.i",
        None,
        &[names.into()],
    )?;
    let mut present = Vec::with_capacity(children.len());
    for (child, row) in children.iter().zip(table) {
        if row.get_by_name::<bool, _>("present")?.unwrap_or(false) {
            present.push(child);
        }
    }
    Ok(present)
}

/// `NOT EXISTS (SELECT 1 FROM {from_where})` as a scalar subquery, for the prunes' probes
/// of a table below a candidate. The planner turns a correlated NOT EXISTS into an anti
/// join and then chooses how to run it from the statistics; under [`PROBE_SETTINGS`] (no
/// hash or merge join) a table the statistics call empty (emptied, analyzed, filled
/// again) made that a nested loop over one materialized scan of the whole table: 10,000
/// candidates each compared with every transaction row, 8 s for a batch that takes 0.3 s.
/// A scalar subquery is not turned into a join: it runs once per candidate, and the only
/// index path it has is the probe by the candidate's key.
fn no_row(from_where: &str) -> String {
    format!("(SELECT 1 FROM {from_where} LIMIT 1) IS NULL")
}

/// The CTEs that trim one child table of a prune: `{cte}` locks, without waiting, at
/// most `$cap` of the rows `read` selects (a query of their ctids, itself limited to
/// `$cap` rows, so the statement reads no more of the table whatever hangs below its
/// parents and whoever holds those rows), and `{cte}_gone` deletes the rows locked, by
/// TID. A row another transaction holds is not locked and stays, and with it its parent.
/// A row updated since the snapshot is not locked either (its newest version has another
/// TID, which the lock's re-check refuses). Ends with a comma.
fn trim_child_ctes(child: &ChildTable, read: &str) -> String {
    format!(
        "{cte} AS MATERIALIZED (
             SELECT k.ctid AS row_id FROM {table} k
             WHERE k.ctid = ANY (ARRAY({read}))
             FOR UPDATE OF k SKIP LOCKED
         ),
         {cte}_gone AS (
             DELETE FROM {table} k
             WHERE k.ctid = ANY (ARRAY(SELECT x.row_id FROM {cte} x))
             RETURNING 1
         ),
         ",
        cte = child.cte,
        table = child.table,
    )
}

/// `(SELECT count(*) FROM {cte}_gone)` summed over `children` (`0` for none): the child
/// rows a prune statement deleted.
fn trimmed_count_sql(children: &[&ChildTable]) -> String {
    if children.is_empty() {
        return "0".to_string();
    }
    children
        .iter()
        .map(|c| format!("(SELECT count(*) FROM {}_gone)", c.cte))
        .collect::<Vec<_>>()
        .join(" + ")
}

/// The terminal-transaction prune's statement ([`terminal_transactions_batch`]) for the
/// child tables of `children` this schema has. `$1`: the retention window in seconds,
/// `$2`: the row cap, `$3`: the id byte cap, `$4`: the child-row cap per child table.
/// Run under [`PROBE_SETTINGS`].
///
/// `locked` takes up to `$2` due rows through idx_transactions_terminal, locked without
/// waiting, keeping their TIDs and their ids as stored (a long id is not decompressed or
/// fetched); the candidates are the first of them whose ids before them total under `$3`
/// bytes (at least one), by a window over their lengths (`octet_length` reads a stored
/// id's length from its header). A locked row past the cap stays locked to the end of
/// the pass and the pass's next batch takes it again (its own locks are not skipped).
///
/// Then it works from the leaves up, and deletes a row only when the statement's
/// snapshot shows nothing below it:
/// * of each child table, at most `$4` rows of the candidates are read (through the
///   primary key, which leads with the transactional id), locked without waiting and
///   deleted by TID ([`trim_child_ctes`]);
/// * a candidate goes, by TID, when the snapshot shows no child row of it at all (one
///   primary-key probe per child table), so its ON DELETE CASCADE finds nothing to
///   delete and nothing to wait for. A candidate with children stays locked; this
///   statement deleted up to `$4` of them, and a later batch takes the rest and then the
///   candidate.
///
/// So a statement reads, locks and deletes at most `$2` transactions and `$4` rows of
/// each child table, whatever a transaction keeps below it (the partitions and groups
/// of its last transaction stay registered until its next one begins: 2,000 partitions
/// under each of 1,000 terminal transactions made one statement of the earlier prune,
/// which locked and compared every child row of its batch, 5.2 s on the DB thread).
fn terminal_txn_prune_sql(children: &[&ChildTable]) -> String {
    let mut trims = String::new();
    let mut childless = String::new();
    for c in children {
        trims.push_str(&trim_child_ctes(
            c,
            &format!(
                "SELECT r.ctid FROM {table} r
                 WHERE r.transactional_id = ANY (ARRAY(
                     SELECT c.transactional_id FROM candidates c))
                 LIMIT $4",
                table = c.table
            ),
        ));
        // Writing to a String cannot fail.
        let _ = write!(
            childless,
            "{}{}",
            if childless.is_empty() {
                "WHERE "
            } else {
                "\n                   AND "
            },
            no_row(&format!(
                "{} n WHERE n.transactional_id = c.transactional_id",
                c.table
            ))
        );
    }
    let trimmed = trimmed_count_sql(children);
    format!(
        "WITH locked AS MATERIALIZED (
             SELECT t.ctid AS row_id, t.transactional_id FROM kafka.transactions t
             WHERE t.state IN ('CompleteCommit', 'CompleteAbort', 'Empty')
               AND t.last_updated_at < NOW() - ($1 || ' seconds')::interval
             LIMIT $2
             FOR UPDATE SKIP LOCKED
         ),
         -- The first of them whose ids before them total under $3 bytes (at least one).
         candidates AS MATERIALIZED (
             SELECT s.row_id, s.transactional_id FROM (
                 SELECT l.row_id, l.transactional_id,
                        sum(octet_length(l.transactional_id)) OVER (ROWS UNBOUNDED PRECEDING)
                        - octet_length(l.transactional_id) AS bytes_before
                 FROM locked l) s
             WHERE s.bytes_before < $3
         ),
         -- At most $4 rows of each child table, locked without waiting and deleted.
         {trims}
         -- The candidates the snapshot shows no child row of.
         doomed AS (
             DELETE FROM kafka.transactions t
             WHERE t.ctid = ANY (ARRAY(
                 SELECT c.row_id FROM candidates c
                 {childless}))
             RETURNING 1
         )
         SELECT (SELECT count(*) FROM doomed)::bigint AS deleted,
                (SELECT count(*) FROM locked)::bigint AS locked,
                (SELECT count(*) FROM locked)::bigint AS examined,
                (SELECT count(*) FROM candidates)::bigint AS picked,
                ({trimmed})::bigint AS trimmed"
    )
}

/// Terminal transaction rows idle past [`TERMINAL_TXN_RETENTION`], one batch; returns
/// the rows deleted, whether the batch locked any (a candidate it keeps stays locked)
/// and whether more may be due ([`retention::terminal_batch_has_more`]). They go before
/// the producer prune in a pass's first turns, since their foreign key on producer_ids
/// keeps those producers (the prune skips a producer still referenced and examines it
/// again on its next lap). A producer that resumes a terminal transactional id within
/// the window keeps its row; one that resumes after the prune re-creates it with
/// InitProducerId, matching Kafka's transactional.id expiration.
///
/// Index-driven and bounded in every row it touches ([`terminal_txn_prune_sql`]): the
/// partial index idx_transactions_terminal (last_updated_at) WHERE the state is terminal
/// holds exactly the rows this deletes, so a pass with none due costs one descent;
/// batches of [`RETENTION_DELETE_BATCH`] rows and [`TERMINAL_TXN_ID_BYTES_PER_BATCH`]
/// bytes of transactional ids (the ids are client-chosen, so their number and their
/// length, up to 32,767 bytes, are too), and of [`PRUNE_CHILD_ROWS_PER_BATCH`] rows of
/// each of kafka.txn_partitions, kafka.txn_groups and kafka.txn_pending_offsets, found
/// through their primary keys (all lead with the transactional id). The batch's ids are
/// copied into one array per child table and probed once more per candidate: time and
/// memory linear in the batch's id bytes, and in no more child rows than the cap. The
/// index hands out the due rows in last_updated_at order, but a batch is not the oldest
/// rows: it skips the rows other transactions hold, and after a batch that kept
/// candidates (their children are not all gone yet) the next one starts with those
/// again. Without the byte cap one statement copied each of 10,000 ids of 32 KB into
/// seven arrays and hashed set operations: 1.6 GB and 13 s on the DB thread. The plan is
/// fixed by [`PROBE_SETTINGS`], not chosen from statistics.
///
/// Concurrency: rows another transaction holds (InitProducerId, EndTxn and
/// AddPartitionsToTxn update or reference them) are skipped, not waited for, and taken
/// by a later batch: the worker's group commit holds the rows of every request in its
/// batch until one commit, so an on-demand sweep that waited for one of them while
/// holding another the batch then needs was a deadlock. The same holds for the child
/// rows: a worker batch's DeleteTopics deletes a topic's txn_partitions and
/// txn_pending_offsets rows through their foreign keys on kafka.topics without touching
/// the transaction row, and an operator's transaction can hold any of them. So the
/// child rows are deleted by this statement itself, each locked `FOR UPDATE SKIP LOCKED`
/// first, and a transaction goes only once the snapshot shows no child of it: its
/// cascade deletes nothing. A child row added since the snapshot needs a KEY SHARE lock
/// on its transaction row, which conflicts with the candidate lock, so it was either
/// committed before that lock (and nothing holds it) or is not added before this
/// commits. Skipping keeps only this statement out of such a cycle: the rows it deletes
/// or locks stay held to the end of the pass, which is why no later statement of the
/// pass waits for a row either ("Lock waits" on [`PostgresStore::run_retention_sweep`]).
fn terminal_transactions_batch(client: &mut SpiClient<'_>) -> Result<(u64, bool, bool)> {
    let children = present_children(client, &TXN_CHILDREN)?;
    let sql = terminal_txn_prune_sql(&children);
    with_probe_settings(client, |client| {
        let table = client.update(
            &sql,
            None,
            &[
                whole_seconds(TERMINAL_TXN_RETENTION).into(),
                RETENTION_DELETE_BATCH.into(),
                TERMINAL_TXN_ID_BYTES_PER_BATCH.into(),
                PRUNE_CHILD_ROWS_PER_BATCH.into(),
            ],
        )?;
        let row = table.first();
        let count = |name: &str| -> Result<u64> {
            let n: i64 = row.get_by_name(name)?.unwrap_or(0);
            Ok(u64::try_from(n).unwrap_or(0))
        };
        let deleted = count("deleted")?;
        let more = retention::terminal_batch_has_more(
            retention::TerminalBatch {
                examined: count("examined")?,
                picked: count("picked")?,
                deleted,
                trimmed: count("trimmed")?,
            },
            RETENTION_DELETE_BATCH,
        );
        Ok((deleted, count("locked")? > 0, more))
    })
}

/// The stale-producer prune's statement: examine the next [`RETENTION_DELETE_BATCH`]
/// producer ids idle past the prune window (`$1` seconds) in (last_active_at,
/// producer_id) order through idx_producer_ids_last_active, after the cursor (`$4`, `$5`:
/// last_active_at in epoch microseconds and the id) when there is one, lock those no
/// transaction row references, and delete what the snapshot shows nothing below, from
/// the leaves up: at most `$3` of their cached batches, at most `$3` of their sequence
/// rows that have no cached batch, and the producers that have no sequence row. Returns
/// the producers deleted, the producer rows locked, the candidates examined, the child
/// rows deleted and the key of the last candidate. `batches`: whether this schema has
/// kafka.producer_batches. Run under [`PROBE_SETTINGS`].
///
/// Bounded in every row it touches: `$2` producers, and of each child table `$3` rows
/// read (through the primary keys, which lead with producer_id), locked and deleted,
/// whatever hangs below a producer (a sequence row for every partition it wrote, up to 5
/// cached batches under each) and whoever holds it. The earlier statement locked every
/// child row of its batch, read them twice and deleted every sequence row, each firing
/// the foreign key's cascade to its batches: with 10,000 idle producers that had written
/// 100 partitions each, one statement took 29 s on the DB thread. A producer with
/// children goes over several statements (its batches, then its sequences, then
/// itself), [`stale_producers_batch`] repeating the same candidates while a statement
/// deleted child rows. The idle window is [`PRODUCER_PRUNE_IDLE`], which a producer
/// reaches only after its last append is older than [`PRODUCER_ID_RETENTION`], so the
/// statement does not read a producer's sequence rows to learn whether it is idle.
///
/// The rows are named by `= ANY (ARRAY(...))` and TIDs, not a join with the CTE, and
/// the plan is fixed by [`PROBE_SETTINGS`]: an array is probed through the primary keys,
/// and each check that a candidate has no row in a table ([`no_row`]) is one probe of
/// idx_transactions_producer or of a primary key.
///
/// Concurrency: `pg_kafka_run_retention_sweep()` runs this in its own session, beside
/// the worker, whose group commit holds the rows of every request in a batch until one
/// commit (a batch of Produce or InitProducerId requests updates several producer rows,
/// in request order). So the statement never waits for a producer row: it locks the
/// candidates it would delete with `FOR UPDATE SKIP LOCKED` and leaves a row another
/// transaction holds to the next lap. Waiting for one row while holding another, in
/// whatever order its index scan met them, closed a cycle with such a batch (or with
/// any session writing producer rows in another order): a deadlock. (The producers it
/// locks stay held to the end of the pass, so no later statement of the pass may wait
/// for a row either: "Lock waits" on [`PostgresStore::run_retention_sweep`].) Locking
/// re-checks the lock query's own WHERE on the newest version of a row updated since the
/// statement's snapshot (the CTEs and subqueries keep the snapshot), so the idle
/// condition on producer_ids itself is repeated there: InitProducerId, an epoch bump
/// (KIP-360, a transactional re-init) and the Produce of a producer idle for more than
/// [`PRODUCER_ACTIVITY_REFRESH`] set last_active_at (`producers::read_producer_state`)
/// before they write anything else of the producer, and the producer they revived
/// stays: a Produce open while this runs holds the producer row, which this skips; one
/// that comes after this locked the row waits for this commit and, if the producer is
/// gone, starts it afresh. The sequence and batch rows of a locked producer are not
/// only written through the producer row: a worker batch's DeleteTopics deletes a
/// topic's rows of both through their foreign keys on kafka.topics, and an operator's
/// transaction can hold any of them. So each is locked `FOR UPDATE SKIP LOCKED` before
/// this deletes it, a sequence row goes only when the snapshot shows no batch below it
/// (its cascade deletes nothing) and a producer only when it shows no sequence row. A
/// child row added since the snapshot needs the producer row, so it is not added before
/// this commits, or its Produce committed a newer producer version the lock re-check
/// keeps. The foreign key of kafka.transactions on each deleted id is checked without a
/// wait: a transaction row visible to the snapshot keeps the producer above, and one
/// added since holds a KEY SHARE lock on the producer row until it commits, which the
/// candidate lock skips.
///
/// `test_pause_ms` > 0 (`pg_kafka.test_producer_prune_pause_ms`, tests only) adds a
/// one-time sleep to the candidates, between the statement's snapshot and the victims'
/// locks.
fn producer_prune_sql(with_cursor: bool, test_pause_ms: i32, batches: bool) -> String {
    const OF_VICTIMS: &str = "r.producer_id = ANY (ARRAY(SELECT v.producer_id FROM victims v))";
    let after = if with_cursor {
        "AND (p.last_active_at, p.producer_id)
             > (TIMESTAMP 'epoch' + $4::bigint * INTERVAL '1 microsecond', $5::bigint)"
    } else {
        ""
    };
    let pause = if test_pause_ms > 0 {
        format!(
            "AND EXISTS (SELECT 1 FROM pg_sleep({}))",
            f64::from(test_pause_ms) / 1000.0
        )
    } else {
        String::new()
    };
    let (trim_batches, without_batches) = if batches {
        (
            trim_child_ctes(
                &PRODUCER_BATCHES,
                &format!(
                    "SELECT r.ctid FROM kafka.producer_batches r
                     WHERE {OF_VICTIMS}
                     LIMIT $3"
                ),
            ),
            format!(
                "WHERE {}",
                no_row(
                    "kafka.producer_batches b
                         WHERE b.producer_id = f.producer_id AND b.topic_id = f.topic_id
                           AND b.partition_id = f.partition_id"
                )
            ),
        )
    } else {
        (String::new(), String::new())
    };
    let unreferenced = no_row("kafka.transactions t WHERE t.producer_id = p.producer_id");
    let without_sequences =
        no_row("kafka.producer_sequences s WHERE s.producer_id = v.producer_id");
    let trim_sequences = trim_child_ctes(
        &PRODUCER_SEQUENCES,
        &format!(
            "SELECT f.row_id FROM (
                         SELECT r.ctid AS row_id, r.producer_id, r.topic_id, r.partition_id
                         FROM kafka.producer_sequences r
                         WHERE {OF_VICTIMS}
                         LIMIT $3) f
                     {without_batches}"
        ),
    );
    let children: Vec<&ChildTable> = if batches {
        vec![&PRODUCER_BATCHES, &PRODUCER_SEQUENCES]
    } else {
        vec![&PRODUCER_SEQUENCES]
    };
    let trimmed = trimmed_count_sql(&children);
    format!(
        "WITH candidates AS (
             SELECT p.producer_id, p.last_active_at FROM kafka.producer_ids p
             WHERE p.last_active_at < NOW() - ($1 || ' seconds')::interval
               {after}
               {pause}
             ORDER BY p.last_active_at, p.producer_id
             LIMIT $2
         ),
         -- The candidates to delete, row-locked; a row another transaction holds is
         -- skipped (examined again on the next lap), so this statement never waits
         -- for a producer row and cannot close a lock cycle with a transaction that
         -- writes several of them.
         victims AS MATERIALIZED (
             SELECT p.ctid AS row_id, p.producer_id FROM kafka.producer_ids p
             WHERE p.producer_id = ANY (ARRAY(SELECT c.producer_id FROM candidates c))
               -- Repeated from candidates: the lock re-checks this condition on the
               -- newest version of a row updated since the statement's snapshot, so
               -- an InitProducerId, an epoch bump or a Produce that revived an idle
               -- producer and committed meanwhile keeps it. It is the only re-check:
               -- the DELETE below takes only rows locked here, which nothing changes
               -- before it.
               AND p.last_active_at < NOW() - ($1 || ' seconds')::interval
               AND {unreferenced}
             FOR UPDATE OF p SKIP LOCKED
         ),
         -- At most $3 of their cached batches, then at most $3 of their sequence rows
         -- the snapshot shows no batch below, each locked without waiting and deleted.
         {trim_batches}{trim_sequences}
         -- The victims the snapshot shows no sequence row of.
         doomed AS (
             DELETE FROM kafka.producer_ids p
             WHERE p.ctid = ANY (ARRAY(
                 SELECT v.row_id FROM victims v
                 WHERE {without_sequences}))
             RETURNING 1
         )
         SELECT (SELECT count(*) FROM doomed)::bigint AS deleted,
                (SELECT count(*) FROM victims)::bigint AS locked,
                (SELECT count(*) FROM candidates)::bigint AS examined,
                ({trimmed})::bigint AS trimmed,
                last.at_us, last.producer_id
         FROM (SELECT 1) AS one
         LEFT JOIN LATERAL (
             SELECT (EXTRACT(EPOCH FROM c.last_active_at) * 1000000)::bigint AS at_us,
                    c.producer_id
             FROM candidates c
             ORDER BY c.last_active_at DESC, c.producer_id DESC
             LIMIT 1) AS last ON true"
    )
}

/// What one producer-prune batch did: the producers it deleted, whether it locked any
/// producer row, and where the step goes on ([`retention::PruneProgress`]).
type PruneBatch = (u64, bool, retention::PruneProgress<(i64, i64)>);

/// Producers idle past [`PRODUCER_PRUNE_IDLE`] and not referenced by any remaining
/// transaction row, one batch from `cursor`; returns the ids deleted, whether it locked
/// any producer row, and where the next batch starts ([`retention::prune_progress`]).
/// Their sequences and cached batches go before them, in the same statements (no
/// foreign key between producers and sequences, so the statement that deletes a
/// producer is the one that saw no sequence row of it).
///
/// Index-driven and bounded: producer ids are client-driven (every InitProducerId
/// without a transactional id makes one) and so is what hangs below them, so each
/// statement examines at most [`RETENTION_DELETE_BATCH`] candidates through
/// idx_producer_ids_last_active (a pass with none idle costs one descent) and deletes at
/// most [`PRUNE_CHILD_ROWS_PER_BATCH`] rows of each child table; every candidate costs
/// index probes only ([`producer_prune_sql`]), including the foreign key of
/// kafka.transactions on each deleted id, checked through idx_transactions_producer.
/// Candidates it keeps (still referenced) stay idle by last_active_at, so the step
/// resumes after the last one it examined ([`retention::SweepState::producer_prune`])
/// and starts from the oldest again once it reaches the end; after a statement that
/// deleted child rows it examines the same candidates again, which deletes what that
/// statement uncovered.
fn stale_producers_batch(
    client: &mut SpiClient<'_>,
    cursor: Option<(i64, i64)>,
) -> Result<PruneBatch> {
    let window = whole_seconds(PRODUCER_PRUNE_IDLE);
    let pause_ms = crate::config::TEST_PRODUCER_PRUNE_PAUSE_MS.get();
    let batches = !present_children(client, std::slice::from_ref(&PRODUCER_BATCHES))?.is_empty();
    let sql = producer_prune_sql(cursor.is_some(), pause_ms, batches);
    with_probe_settings(client, |client| {
        let mut args: Vec<pgrx::datum::DatumWithOid> = vec![
            window.into(),
            RETENTION_DELETE_BATCH.into(),
            PRUNE_CHILD_ROWS_PER_BATCH.into(),
        ];
        if let Some((at_us, producer_id)) = cursor {
            args.push(at_us.into());
            args.push(producer_id.into());
        }
        let table = client.update(&sql, None, &args)?;
        let row = table.first();
        let count = |name: &str| -> Result<u64> {
            let n: i64 = row.get_by_name(name)?.unwrap_or(0);
            Ok(u64::try_from(n).unwrap_or(0))
        };
        let last = match (
            row.get_by_name::<i64, _>("at_us")?,
            row.get_by_name::<i64, _>("producer_id")?,
        ) {
            (Some(at_us), Some(producer_id)) => Some((at_us, producer_id)),
            _ => None,
        };
        Ok((
            count("deleted")?,
            count("locked")? > 0,
            retention::prune_progress(
                count("examined")?,
                RETENTION_DELETE_BATCH,
                last,
                cursor,
                count("trimmed")?,
            ),
        ))
    })
}

/// Shadow-outbox rows forwarded (external_offset set) more than
/// [`SHADOW_DELIVERED_RETENTION`] ago: a day of history for diagnostics, then reaped.
///
/// Index-driven and bounded, never a scan of the outbox: the partitions with delivered
/// rows are found by a loose scan of idx_shadow_tracking_delivered (topic_id,
/// partition_id, local_offset) WHERE external_offset IS NOT NULL, and each partition's
/// delivered rows are walked in offset order while they are old enough, one index
/// step per row, so a partition with nothing due costs one descent. The forwarder
/// delivers a partition in offset order, so delivery time grows with the offset; a
/// row delivered again later (a replay) holds back the rows after it until it is due
/// too (at most one more [`SHADOW_DELIVERED_RETENTION`]). The index keys columns no
/// UPDATE changes and its predicate column (external_offset) already keys the pending
/// indexes, so it costs the outbox's hot UPDATEs nothing but one index entry per ack:
/// claims stay HOT. One batch of [`RETENTION_DELETE_BATCH`] rows.
///
/// Rows another transaction holds (a `kafka.replay_shadow_messages` re-queueing them)
/// are skipped, not waited for: one TID-scan lock per row the batch deletes.
fn delivered_shadow_rows_batch(client: &mut SpiClient<'_>) -> Result<u64> {
    let table = client.update(
        "WITH RECURSIVE parts AS (
             (SELECT s.topic_id, s.partition_id FROM kafka.shadow_tracking s
              WHERE s.external_offset IS NOT NULL
              ORDER BY s.topic_id, s.partition_id LIMIT 1)
             UNION ALL
             SELECT n.topic_id, n.partition_id
             FROM parts p CROSS JOIN LATERAL (
                 SELECT s.topic_id, s.partition_id FROM kafka.shadow_tracking s
                 WHERE s.external_offset IS NOT NULL
                   AND (s.topic_id, s.partition_id) > (p.topic_id, p.partition_id)
                 ORDER BY s.topic_id, s.partition_id LIMIT 1) n
         ),
         walk AS (
             SELECT f.topic_id, f.partition_id, f.local_offset, f.row_id, 1 AS depth
             FROM parts p CROSS JOIN LATERAL (
                 SELECT s.topic_id, s.partition_id, s.local_offset, s.ctid AS row_id,
                        s.forwarded_at
                 FROM kafka.shadow_tracking s
                 WHERE s.topic_id = p.topic_id AND s.partition_id = p.partition_id
                   AND s.external_offset IS NOT NULL
                 ORDER BY s.local_offset LIMIT 1) f
             WHERE f.forwarded_at < NOW() - ($1 || ' seconds')::interval
             UNION ALL
             SELECT f.topic_id, f.partition_id, f.local_offset, f.row_id, w.depth + 1
             FROM walk w CROSS JOIN LATERAL (
                 SELECT s.topic_id, s.partition_id, s.local_offset, s.ctid AS row_id,
                        s.forwarded_at
                 FROM kafka.shadow_tracking s
                 WHERE s.topic_id = w.topic_id AND s.partition_id = w.partition_id
                   AND s.external_offset IS NOT NULL
                   AND s.local_offset > w.local_offset
                 ORDER BY s.local_offset LIMIT 1) f
             WHERE f.forwarded_at < NOW() - ($1 || ' seconds')::interval
               AND w.depth < $2
         )
         DELETE FROM kafka.shadow_tracking
         WHERE ctid = ANY (ARRAY(
             SELECT s.ctid FROM kafka.shadow_tracking s
             WHERE s.ctid = ANY (ARRAY(SELECT row_id FROM walk LIMIT $2))
               AND s.external_offset IS NOT NULL
             FOR UPDATE OF s SKIP LOCKED))
         RETURNING 1",
        None,
        &[
            whole_seconds(SHADOW_DELIVERED_RETENTION).into(),
            RETENTION_DELETE_BATCH.into(),
        ],
    )?;
    Ok(row_count(table.len()))
}

/// Shadow-outbox rows below their partition's log start (`kafka.partition_offsets`):
/// retention or DeleteRecords removed their message, so they can never be forwarded
/// (the claim skips them), and left behind they would keep a dead letter (an
/// `external_only` topic served locally for good, a replay unable to clear it) or a
/// pending row (lag that never reaches 0) forever. One primary-key range per
/// partition, so a partition with none costs one descent; one batch of
/// [`RETENTION_DELETE_BATCH`] rows. Its turns run after [`advance_log_start`] (see
/// [`BatchStep`]), so the rows of messages this pass removed go in the same pass when
/// the budget allows, else at the next, and DeleteRecords' (which advances the log
/// start itself) at the next pass.
///
/// Rows another transaction holds (the forwarder's ack batch of the worker's outbox
/// tick, which updates its rows in arrival order, or a replay) are skipped, not waited
/// for: one TID-scan lock per row the batch deletes. Waiting for one while holding a row
/// an earlier turn deleted closed a cycle with an ack batch that then updated that row.
fn orphaned_shadow_rows_batch(client: &mut SpiClient<'_>) -> Result<u64> {
    let table = client.update(
        "DELETE FROM kafka.shadow_tracking
         WHERE ctid = ANY (ARRAY(
             SELECT s.ctid FROM kafka.shadow_tracking s
             WHERE s.ctid = ANY (ARRAY(
                 SELECT o.row_id FROM kafka.partition_offsets po
                 CROSS JOIN LATERAL (
                     SELECT s.ctid AS row_id FROM kafka.shadow_tracking s
                     WHERE s.topic_id = po.topic_id AND s.partition_id = po.partition_id
                       AND s.local_offset < po.log_start_offset
                     ORDER BY s.local_offset LIMIT $1) o
                 WHERE po.log_start_offset > 0
                 LIMIT $1))
             FOR UPDATE OF s SKIP LOCKED))
         RETURNING 1",
        None,
        &[RETENTION_DELETE_BATCH.into()],
    )?;
    Ok(row_count(table.len()))
}

#[cfg(test)]
mod tests {
    use super::{
        producer_prune_sql, terminal_txn_prune_sql, AffectedPartitions, PROBE_SETTINGS,
        PRODUCER_BATCHES, PRODUCER_SEQUENCES, TXN_CHILDREN,
    };

    fn all<T>(children: &[T]) -> Vec<&T> {
        children.iter().collect()
    }

    /// The text between `from` and `to` in `sql` (empty when either is missing).
    fn between<'a>(sql: &'a str, from: &str, to: &str) -> &'a str {
        sql.split(from)
            .nth(1)
            .and_then(|rest| rest.split(to).next())
            .unwrap_or_default()
    }

    /// The prunes lock their child tables' rows FOR UPDATE, which needs UPDATE, and
    /// delete them, which needs DELETE: the worker role has both on each (the privileges
    /// test's scan of the worker's SQL does not see table names built into a statement).
    #[test]
    fn worker_may_lock_and_delete_every_child_table() {
        use crate::kafka::storage::privileges::WORKER_TABLE_GRANTS;
        for child in TXN_CHILDREN
            .iter()
            .chain([&PRODUCER_SEQUENCES, &PRODUCER_BATCHES])
        {
            for privilege in ["UPDATE", "DELETE", "SELECT"] {
                assert!(
                    WORKER_TABLE_GRANTS
                        .iter()
                        .any(|(t, privs)| *t == child.table && privs.contains(&privilege)),
                    "{} needs {privilege}",
                    child.table
                );
            }
        }
    }

    /// A schema without a child table (0.0.0 has no txn_partitions, txn_groups or
    /// producer_batches) gets statements that do not name it.
    #[test]
    fn prunes_name_only_the_child_tables_present() {
        let sql = terminal_txn_prune_sql(&[&TXN_CHILDREN[2]]);
        assert!(!sql.contains("kafka.txn_partitions") && !sql.contains("kafka.txn_groups"));
        assert!(sql.contains("kafka.txn_pending_offsets"));
        let sql = terminal_txn_prune_sql(&[]);
        assert!(!sql.contains("_locked") && sql.contains("(0)::bigint AS trimmed"));
        assert!(
            between(&sql, "doomed AS (", "RETURNING").contains("SELECT c.row_id FROM candidates c"),
            "{sql}"
        );
        let sql = producer_prune_sql(false, 0, false);
        assert!(!sql.contains("kafka.producer_batches") && !sql.contains("batches_locked"));
        assert!(sql.contains("seqs_locked AS MATERIALIZED"));
    }

    /// A prune's statement, the CTE and table of each child, and the parent's table.
    type Prune = (String, Vec<(&'static str, &'static str)>, &'static str);

    /// Both prunes.
    fn prunes() -> [Prune; 2] {
        [
            (
                terminal_txn_prune_sql(&all(&TXN_CHILDREN)),
                TXN_CHILDREN.iter().map(|c| (c.cte, c.table)).collect(),
                "kafka.transactions",
            ),
            (
                producer_prune_sql(false, 0, true),
                vec![
                    (PRODUCER_BATCHES.cte, PRODUCER_BATCHES.table),
                    (PRODUCER_SEQUENCES.cte, PRODUCER_SEQUENCES.table),
                ],
                "kafka.producer_ids",
            ),
        ]
    }

    /// Every child row a prune deletes is locked without waiting first, and it deletes
    /// them itself, by TID: nothing is left to a cascade, which would wait for a row a
    /// DeleteTopics in a worker batch holds without its parent.
    #[test]
    fn prunes_lock_every_child_row_without_waiting() {
        for (sql, children, _) in prunes() {
            for (cte, table) in children {
                let lock = between(
                    &sql,
                    &format!("{cte} AS MATERIALIZED ("),
                    &format!("{cte}_gone"),
                );
                assert!(
                    lock.contains(&format!("FROM {table} k"))
                        && lock.contains("WHERE k.ctid = ANY (ARRAY(")
                        && lock.contains("FOR UPDATE OF k SKIP LOCKED"),
                    "{cte} must lock rows of {table} by TID without waiting: {lock}"
                );
                let gone = between(&sql, &format!("{cte}_gone AS ("), "RETURNING");
                assert!(
                    gone.contains(&format!("DELETE FROM {table} k"))
                        && gone.contains(&format!(
                            "WHERE k.ctid = ANY (ARRAY(SELECT x.row_id FROM {cte} x))"
                        )),
                    "{cte}_gone must delete exactly the rows {cte} locked: {gone}"
                );
            }
        }
    }

    /// Finding 1 of the round-16 review: a statement is bounded in the child rows it
    /// reads, not only in its parents. Each child table is read once, through a LIMIT of
    /// the child cap that sits below the lock (so rows another transaction holds do not
    /// extend the read), and a parent is deleted only when no child row is left, by a
    /// probe per parent, so no cascade deletes an unbounded number of rows.
    #[test]
    fn prunes_bound_the_child_rows_of_a_statement() {
        for (sql, children, parent) in prunes() {
            let cap = if parent == "kafka.transactions" {
                "LIMIT $4"
            } else {
                "LIMIT $3"
            };
            for (cte, table) in &children {
                let lock = between(
                    &sql,
                    &format!("{cte} AS MATERIALIZED ("),
                    &format!("{cte}_gone"),
                );
                let (read, lock_clause) = (lock.find(&format!("FROM {table} r")), lock.find(cap));
                assert!(
                    matches!((read, lock_clause, lock.find("FOR UPDATE OF k")),
                             (Some(r), Some(c), Some(l)) if r < c && c < l),
                    "{cte} must read at most the child cap of {table}, below its lock: {lock}"
                );
                assert_eq!(
                    sql.matches(&format!("FROM {table} r")).count(),
                    1,
                    "{table} is read for its rows once: {sql}"
                );
            }
            let doomed = between(&sql, "doomed AS (", "RETURNING");
            assert!(
                doomed.contains(&format!("DELETE FROM {parent}"))
                    && (doomed.contains("WHERE t.ctid = ANY (ARRAY(")
                        || doomed.contains("WHERE p.ctid = ANY (ARRAY(")),
                "the parents go by TID: {doomed}"
            );
            assert!(
                doomed.contains("LIMIT 1) IS NULL"),
                "a parent goes only when it has no child row: {doomed}"
            );
            // Not an anti join the planner may run as a nested loop over one scan of
            // the whole table when the statistics call it empty.
            assert!(
                !sql.contains("NOT EXISTS"),
                "every probe below a candidate is a scalar subquery: {sql}"
            );
            assert!(
                !sql.contains("EXCEPT"),
                "no set operation over all the child rows: {sql}"
            );
        }
        // A transaction waits for every child table to be empty of it.
        let sql = terminal_txn_prune_sql(&all(&TXN_CHILDREN));
        let doomed = between(&sql, "doomed AS (", "RETURNING");
        for c in &TXN_CHILDREN {
            assert!(
                doomed.contains(&format!(
                    "(SELECT 1 FROM {} n WHERE n.transactional_id = c.transactional_id LIMIT 1) IS NULL",
                    c.table
                )),
                "{doomed}"
            );
        }
        // A sequence row waits for its cached batches, a producer for its sequence rows.
        let sql = producer_prune_sql(true, 0, true);
        let seqs = between(&sql, "seqs_locked AS MATERIALIZED (", "seqs_locked_gone");
        assert!(
            seqs.contains("LIMIT 1) IS NULL")
                && seqs.contains("FROM kafka.producer_batches b")
                && seqs.find("LIMIT $3") < seqs.find("FROM kafka.producer_batches b"),
            "the batch check filters the rows the cap let through: {seqs}"
        );
        let doomed = between(&sql, "doomed AS (", "RETURNING");
        assert!(
            doomed.contains("FROM kafka.producer_sequences s"),
            "{doomed}"
        );
    }

    /// Finding 2 of the round-16 review: no delete or lock of a prune names its rows in a
    /// way the planner may answer with a scan of the whole table. Every parent and child
    /// delete goes by TID, and the settings the statements run under leave the planner
    /// only index, TID and nested-loop plans.
    #[test]
    fn prunes_delete_by_tid_under_probe_settings() {
        for (sql, _, parent) in prunes() {
            for delete in sql.split("DELETE FROM ").skip(1) {
                let target = delete.split_whitespace().nth(1).unwrap_or_default();
                assert!(
                    delete
                        .split("RETURNING")
                        .next()
                        .unwrap_or_default()
                        .contains(&format!("WHERE {target}.ctid = ANY (ARRAY(")),
                    "every delete of the {parent} prune goes by TID: {delete}"
                );
            }
        }
        let setting = |name: &str| {
            PROBE_SETTINGS
                .iter()
                .find(|(n, _)| *n == name)
                .map(|(_, v)| *v)
        };
        for off in [
            "enable_seqscan",
            "enable_bitmapscan",
            "enable_hashjoin",
            "enable_mergejoin",
        ] {
            assert_eq!(setting(off), Some("off"), "{off}");
        }
        for on in [
            "enable_tidscan",
            "enable_indexscan",
            "enable_indexonlyscan",
            "enable_nestloop",
        ] {
            assert_eq!(setting(on), Some("on"), "{on}");
        }
    }

    /// A transactional id is client-chosen and up to 32,767 bytes: the batch locks its
    /// due rows, then keeps those within `$3` bytes of ids, counted from their stored
    /// lengths; each child table is probed with one array of the ids kept.
    #[test]
    fn terminal_prune_caps_its_batch_by_id_bytes() {
        let sql = terminal_txn_prune_sql(&all(&TXN_CHILDREN));
        let locked = between(&sql, "locked AS MATERIALIZED (", "),");
        assert!(
            locked.contains("LIMIT $2") && locked.contains("FOR UPDATE SKIP LOCKED"),
            "{locked}"
        );
        let candidates = between(&sql, "candidates AS MATERIALIZED (", "),");
        assert!(
            candidates.contains("sum(octet_length(l.transactional_id))")
                && candidates.contains("FROM locked l")
                && candidates.contains("WHERE s.bytes_before < $3"),
            "the cap reads the stored lengths of the locked rows: {candidates}"
        );
        assert!(!sql.contains("LATERAL"), "no lateral probe: {sql}");
        assert_eq!(
            sql.matches("SELECT c.transactional_id FROM candidates c")
                .count(),
            TXN_CHILDREN.len(),
            "one array of the ids per child table: {sql}"
        );
    }

    /// The prune locks its victims without waiting and repeats the idle condition on
    /// the row itself: it is all the lock re-checks on a concurrently revived producer.
    /// It decides from the producer row alone (no read of the producer's sequence rows
    /// for a recent one).
    #[test]
    fn producer_prune_locks_without_waiting_and_rechecks_the_idle_window() {
        for with_cursor in [false, true] {
            let sql = producer_prune_sql(with_cursor, 0, true);
            assert!(
                !sql.contains("pg_sleep"),
                "the production statement never sleeps"
            );
            let victims = between(&sql, "victims AS MATERIALIZED (", "batches_locked AS");
            assert!(
                victims.contains("AND p.last_active_at < NOW() - ($1 || ' seconds')::interval"),
                "the lock must re-check last_active_at: {victims}"
            );
            assert!(
                victims.contains("FOR UPDATE OF p SKIP LOCKED"),
                "the prune must skip rows others hold: {victims}"
            );
            assert!(
                !victims.contains("producer_sequences") && !sql.contains("updated_at"),
                "idleness is read from the producer row only: {victims}"
            );
            let delete = between(&sql, "DELETE FROM kafka.producer_ids p", "RETURNING");
            assert!(
                delete.contains("FROM victims v"),
                "the DELETE must take only locked rows: {delete}"
            );
            assert_eq!(sql.contains("$5"), with_cursor, "{sql}");
        }
    }

    /// A producer the prune takes has appended nothing for the whole retention window:
    /// its idle window is the retention plus the interval its last_active_at may lag.
    #[test]
    fn producer_prune_window_covers_the_activity_refresh() {
        use super::{PRODUCER_ACTIVITY_REFRESH, PRODUCER_ID_RETENTION, PRODUCER_PRUNE_IDLE};
        assert_eq!(
            PRODUCER_PRUNE_IDLE,
            PRODUCER_ID_RETENTION + PRODUCER_ACTIVITY_REFRESH
        );
        assert!(PRODUCER_ACTIVITY_REFRESH > std::time::Duration::ZERO);
    }

    /// The test pause sits in the candidates, before the victims take their locks.
    #[test]
    fn producer_prune_test_pause_precedes_the_locks() {
        let sql = producer_prune_sql(false, 1500, true);
        let pause = sql.find("pg_sleep(1.5)");
        let victims = sql.find("victims AS MATERIALIZED (");
        assert!(
            matches!((pause, victims), (Some(p), Some(v)) if p < v),
            "{sql}"
        );
    }

    #[test]
    fn affected_partitions_keep_the_highest_removed_offset() {
        let mut affected = AffectedPartitions::default();
        assert!(affected.is_empty());
        affected.removed(1, 0, 5);
        affected.removed(1, 0, 3);
        affected.removed(1, 0, 9);
        affected.removed(2, 1, 1);
        let (topics, partitions, next) = affected.into_columns();
        let mut rows: Vec<(i32, i32, i64)> = topics
            .into_iter()
            .zip(partitions)
            .zip(next)
            .map(|((t, p), n)| (t, p, n))
            .collect();
        rows.sort_unstable();
        assert_eq!(rows, vec![(1, 0, 9), (2, 1, 1)]);
    }
}
