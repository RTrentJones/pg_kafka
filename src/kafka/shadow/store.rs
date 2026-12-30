// Copyright (c) 2026 Robert Trent Jones.
// This file is part of the "Shadow Mode" feature of pg_kafka.
//
// Use of this source code for production purposes is governed by the
// Commercial License found in the LICENSE file in this directory.
// Development and evaluation use is permitted.
//
// GitHub Sponsors: https://github.com/sponsors/RTrentJones

//! `ShadowStore`: the [`KafkaStore`] decorator that adds shadow forwarding to
//! the store it wraps (`PostgresStore` in production). It runs on the worker's
//! DB thread.
//!
//! - **Writes** are stored locally first (a real local offset), whatever the
//!   topic's `write_mode`. Each record that percentage routing selects then
//!   gets a pending `kafka.shadow_tracking` row in the SAME transaction: the
//!   durable outbox, exactly consistent with what was persisted. No payload is
//!   copied; it stays in `kafka.messages`. Nothing is kept for an open
//!   transaction: its commit enqueues the records it selects straight from
//!   `kafka.messages` (an `INSERT ... SELECT` over the producer's pending rows;
//!   a sampled topic's rows are routed a chunk at a time through a cursor), in
//!   the commit's own transaction.
//! - **The outbox tick** (driven by the worker) claims due rows, joins
//!   `kafka.messages` for the payload, and hands them to the network thread,
//!   which owns the idempotent rdkafka producer (`forwarder_task`). Its acks
//!   come back over a channel and finalize the rows (`external_offset` on
//!   success, `retry_count + 1` on failure, dead letter at the cap). Delivery
//!   is at-least-once: a crash before the ack re-forwards the row.
//! - **Sync mode** changes only when the response goes out, never whether the
//!   forward is durable: after the request's transaction commits, its
//!   response is held by the forwarder until the rows are delivered or
//!   `pg_kafka.shadow_sync_timeout_ms` passes. Forwarding only after commit
//!   means a request that rolls back never leaves a copy on the external broker.
//! - **Metrics** (`kafka.shadow_metrics`, when `pg_kafka.shadow_metrics_enabled`)
//!   are counted in memory: a request's sampled-out records once its
//!   transaction committed, the forward acks once the tick that applied them
//!   committed. The worker writes them to the table after everything else an
//!   outbox tick does (`write_metrics`): a row another session holds is skipped,
//!   any other lock ends the write within a millisecond, and the counts wait in
//!   memory for the next attempt (`metrics_pacing`). No client request writes the
//!   table and no lock on it changes when the next tick runs, so nothing held on
//!   it makes a request or a forward wait. The rows of deleted topics are removed
//!   by the same write (DeleteTopics does not touch the table).
//! - **Reads** of an external-primary topic (`ExternalOnly`) are suppressed, so
//!   consumers cut over to the external cluster; a dead-lettered forward lifts
//!   the suppression unless `pg_kafka.shadow_external_primary_strict`.
//!
//! Shadow mode is switched on and off by `pg_kafka.shadow_mode_enabled`, read
//! on every produce, so `ALTER SYSTEM` + `pg_reload_conf()` takes effect without
//! a restart. Every SQL statement and GUC read goes through the [`ShadowDb`]
//! trait (`SpiShadowDb` in production, an in-memory fake in the unit tests).

use super::config::{SyncMode, TopicConfigCache, TopicShadowConfig, WriteMode};
use super::license::LicenseValidator;
use super::metrics_pacing::{
    next_counts_chunk, CountsPause, HeldRows, OrphanSweep, COUNTS_RETRY_PAUSE, COUNTS_WRITE_CHUNK,
};
use super::outbox::{
    MetricsDelta, MetricsDeltas, OrphansDeleted, OutboxClaim, ShadowDb, SpiShadowDb,
    OUTBOX_MAX_BACKOFF_MS,
};
use super::primary::PrimaryStatus;
use super::routing::{make_forward_decision, ForwardDecision};
use super::{
    lock, read_lock, write_lock, ForwardAck, ForwardOutcome, ForwardRequest, HeldRelease, RowKey,
    SyncHold,
};
use crate::kafka::error::{KafkaError, Result};
use crate::kafka::messages::Record;
use crate::kafka::storage::{
    delegate_maintenance_store, delegate_offset_store, delegate_producer_store,
    delegate_topic_store, DeletedRecords, FetchedMessage, FetchedRecords, IsolationLevel,
    KafkaStore, LogStore, MaintenanceStore, OffsetStore, ProducerStore, TopicStore,
    TransactionState, TransactionStore, TxnPartitions,
};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

/// A request's sampled-out records: the xid of its (sub)transaction and the partition.
type BatchSkipKey = (u32, (i32, i32));

/// In-memory forwarding counters since the last [`ShadowStore::flush_metrics_to_db`]
/// (the durable per-partition counts are in `kafka.shadow_metrics`).
#[derive(Debug, Default)]
pub struct ShadowMetrics {
    /// Messages delivered to the external cluster.
    pub forwarded: AtomicU64,
    /// Messages sampled out by percentage routing.
    pub skipped: AtomicU64,
    /// Failed forward attempts.
    pub failed: AtomicU64,
}

/// How often the worker's outbox tick runs when nothing asked for an earlier one.
pub const OUTBOX_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Least time between two outbox ticks, even when one is requested at once: a
/// requested tick that finds the same rows due again (answered without being
/// sent, say) then costs at most 200 claims a second instead of the whole DB
/// thread, and a backlog still drains at up to 200 batches a second.
pub const OUTBOX_MIN_TICK_SPACING: Duration = Duration::from_millis(5);

/// Max forwards outstanding at once (dispatched, ack not yet applied). The poll
/// claims no more than the remaining room, so the forward channel (capacity
/// 10 000, see `worker::network`) never fills with records and a sync hold always finds
/// room; it also bounds the in-flight key arrays the claim passes to SQL.
const MAX_INFLIGHT: usize = 8_192;

/// Max acks applied per outbox tick (the rest wait for the next tick, which is
/// requested at once).
const MAX_ACKS_PER_TICK: usize = 20_000;

/// How long an in-flight forward blocks re-dispatch of its outbox row before
/// the entry is presumed lost and evicted. Sized above the forwarder's delivery
/// timeout (`shadow::producer::DELIVERY_TIMEOUT`, 120 s), which runs from when
/// the forwarder receives the record, so it covers the time the record waits in
/// the forwarder's backlog for room in librdkafka's queue as well as its time on
/// a producer: by then every dispatched record has been answered. An entry older
/// than this means the ack itself was lost (forwarder crash) and the row is
/// claimed again, counting the lost attempt. The margin covers the channel hops
/// and the forwarder's 20 ms timeout check; were an entry evicted while its
/// record was still held by the forwarder, the claim would count an attempt
/// that never failed and send the record a second time beside the first.
const INFLIGHT_EVICT_AFTER: Duration = Duration::from_secs(150);
const _: () = assert!(
    INFLIGHT_EVICT_AFTER.as_secs() > super::producer::DELIVERY_TIMEOUT.as_secs(),
    "in-flight entries must outlive the delivery timeout"
);

/// Cap on sync-mode responses waiting for their batch's commit. Entries beyond
/// it are not held (their records are forwarded by the poll as usual).
const SYNC_PENDING_CAP: usize = 10_000;

/// Longest pause of the outbox tick after repeated failures (for example the
/// schema was dropped): the tick backs off exponentially instead of failing,
/// and logging, every 250 ms.
const OUTBOX_FAILURE_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// A KafkaStore wrapper that adds shadow mode forwarding
///
/// Wraps an inner store (typically PostgresStore) and writes the durable
/// forwarding outbox for produce operations based on per-topic configuration.
/// The external producer lives on the network thread (`forwarder_task`).
pub struct ShadowStore<S: KafkaStore, D: ShadowDb = SpiShadowDb> {
    /// The wrapped inner store
    inner: S,
    /// Shadow mode's own SQL and GUC reads (outbox, config, dead letters)
    db: D,
    /// Topic configuration cache
    topic_cache: TopicConfigCache,
    /// Primary status checker
    primary_status: Mutex<PrimaryStatus>,
    /// Shadow forwarding metrics
    metrics: ShadowMetrics,
    /// Channel to the network-thread forwarder (records and sync holds)
    forward_tx: RwLock<Option<crossbeam_channel::Sender<ForwardRequest>>>,
    /// Channel on which the network thread returns forward results (acks) for
    /// the durable outbox. Drained on the DB thread by the outbox tick to
    /// finalize `kafka.shadow_tracking` rows.
    forward_ack_rx: RwLock<Option<crossbeam_channel::Receiver<ForwardAck>>>,
    /// License validator for shadow mode (Commercial License)
    license: RwLock<Option<LicenseValidator>>,
    /// Outbox rows dispatched to the network thread whose ack has not yet
    /// been applied; the claim excludes them, so a slow ack never produces a
    /// duplicate delivery.
    inflight: super::inflight::InflightTracker,
    /// The request the worker is running (see `begin_request`).
    current_slot: AtomicU64,
    /// Sync-mode outbox rows written by requests of the current batch, each with
    /// its request slot and the xid of the subtransaction that wrote it.
    sync_pending: Mutex<Vec<SyncPending>>,
    /// Set when the outbox tick should run at the next loop iteration instead of
    /// waiting `OUTBOX_POLL_INTERVAL` (sync rows committed, a full claim).
    poll_requested: AtomicBool,
    /// The last [`drain_forward_acks`](Self::drain_forward_acks) took acks and
    /// every one was `NotAttempted`: the forwarder is answering without sending
    /// (fenced partitions, shadow mode off on the network thread), so a claim
    /// that leaves rows due does not ask for the next tick at once.
    acks_only_not_attempted: AtomicBool,
    /// Consecutive failed outbox ticks and the pause they imposed.
    outbox_failures: Mutex<TickFailures>,
    /// Acks taken off the channel and not yet applied for good. They stay here
    /// until the transaction that applied them commits, so an ERROR (which rolls
    /// the ack application back), a failed statement or a failed COMMIT
    /// re-applies them on the next tick instead of losing them.
    unapplied_acks: Mutex<Vec<ForwardAck>>,
    /// What the current tick's ack application did, made final by
    /// `commit_applied_acks` once its transaction committed.
    staged_acks: Mutex<Option<StagedAcks>>,
    /// The cap of the last full dead-flag sync whose transaction committed:
    /// `kafka.shadow_tracking.dead` agrees with it on every pending row. `None`
    /// until the first claim, and whenever the flags may disagree with the cap the
    /// claims use (see `DEAD_LETTER_SYNC_SQL` in `outbox.rs`).
    dead_flags: Mutex<Option<i64>>,
    /// The cap of a sync run by the current tick's poll, made final by
    /// `commit_applied_acks` once its transaction committed (as the acks are), so
    /// no transaction's status is ever looked up after the fact.
    staged_dead_flags: Mutex<Option<i64>>,
    /// Sampled-out records of the requests of the current batch, by the xid of the
    /// (sub)transaction that routed them and partition: they count once that
    /// transaction committed (see `take_sync_holds`).
    batch_skips: Mutex<HashMap<BatchSkipKey, u64>>,
    /// Counts for `kafka.shadow_metrics` whose transaction committed and that are not
    /// in the table yet: the outbox tick adds them (`write_metrics`).
    unwritten_metrics: Mutex<MetricsDeltas>,
    /// What the current tick's `write_metrics` did, made final (the written counts
    /// leave `unwritten_metrics`, the sweep is rescheduled) by `commit_applied_acks`.
    staged_metrics: Mutex<StagedMetrics>,
    /// The pause of the counts write after one that failed.
    counts_pause: Mutex<CountsPause>,
    /// Where the last counts write's chunk ended: the next one starts after it
    /// (`metrics_pacing::next_counts_chunk`).
    counts_cursor: Mutex<Option<(i32, i32)>>,
    /// Partitions whose row a write found held by another transaction: the writes leave
    /// them out until their pause is over (`metrics_pacing::HeldRows`).
    held_rows: Mutex<HeldRows>,
    /// When the rows of deleted topics are next removed from `kafka.shadow_metrics`.
    orphan_sweep: Mutex<OrphanSweep>,
    /// The schema epoch: moved by [`forget_dropped_schema`](Self::forget_dropped_schema).
    /// Acks of another epoch answer forwards of a dropped schema and are ignored.
    epoch: AtomicU64,
    /// The forwarder has not been told of the current epoch yet
    /// ([`ForwardRequest::Reset`]): nothing else is sent before it.
    reset_pending: AtomicBool,
}

/// The effects of one ack application that must wait for its transaction's
/// commit: until then the rows stay in flight (a rolled-back ack would
/// otherwise let the poll re-send a delivered row and count a lost attempt),
/// and nothing is counted or logged (a rolled-back tick would count twice).
#[derive(Debug, Default)]
struct StagedAcks {
    /// The acks whose statement failed, or whose row another transaction holds
    /// (`AcksApplied::held`): still to apply after the commit.
    retry: Vec<ForwardAck>,
    /// Rows whose ack was applied: they leave the in-flight set.
    resolved: Vec<RowKey>,
    /// Rows the delivery acks marked delivered.
    forwarded: u64,
    /// Rows the failure acks recorded a failure on.
    failed: u64,
    /// Rows that reached the dead-letter cap, with their error.
    dead_lettered: Vec<(RowKey, String)>,
    /// `pg_kafka.shadow_max_retries` when they were applied (for the WARNING).
    max_retries: i64,
    /// What the applied acks add to `kafka.shadow_metrics` (empty while
    /// `pg_kafka.shadow_metrics_enabled` is off).
    metrics: MetricsDeltas,
}

/// What one `write_metrics` did inside the tick's transaction: final once it committed.
#[derive(Debug, Default)]
struct StagedMetrics {
    /// The counts the write took: those not written yet plus the tick's acks'.
    deltas: MetricsDeltas,
    /// Partitions whose counts are settled: their row was updated or inserted, or their
    /// topic is gone and the counts were dropped.
    settled: Vec<(i32, i32)>,
    /// Partitions that have no row yet (the update step found none).
    missing: Vec<(i32, i32)>,
    /// Partitions whose row another transaction holds (the update step skipped it):
    /// their counts wait in memory.
    held: usize,
    /// The update step took a chunk (set before its statement runs).
    chunk_taken: bool,
    /// Where that chunk ends: the cursor moves there when the step succeeds, or after it
    /// failed `COUNTS_FAILURES_BEFORE_SKIP` times in a row.
    chunk_last: Option<(i32, i32)>,
    /// What the orphan sweep found, if it ran.
    swept: Option<OrphansDeleted>,
}

/// The outbox tick's failure backoff.
#[derive(Debug, Default)]
struct TickFailures {
    /// Failed ticks in a row.
    consecutive: u32,
    /// Ticks in a row that gave up a lock wait (see [`TickOutcome::LockTimedOut`]).
    lock_timeouts: u32,
    /// No tick runs before this instant.
    paused_until: Option<Instant>,
}

/// How an outbox tick ended ([`ShadowStore::note_outbox_tick`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TickOutcome {
    Ok,
    /// A statement ran out of the tick's short lock_timeout: another session holds a
    /// lock the tick needs (DDL or `LOCK TABLE` on an outbox table; never one on
    /// kafka.shadow_metrics, whose write has no say in the tick's outcome, see
    /// `write_metrics`). That is no fault of the outbox, and it ends as soon as the
    /// holder commits, so the next tick comes after the usual interval instead of an
    /// exponential backoff, which kept forwarding stopped up to 30 s after the holder
    /// was gone.
    LockTimedOut,
    /// Any other failure (a dropped schema, a failed statement): exponential backoff.
    Failed,
}

/// One sync-mode outbox row waiting for its request's commit.
struct SyncPending {
    slot: u64,
    xid: u32,
    key: RowKey,
}

/// The counts of `only` (or of every partition), in key order: two writes never lock
/// the same rows in another order.
fn sorted_deltas(
    deltas: &MetricsDeltas,
    only: Option<&[(i32, i32)]>,
) -> Vec<((i32, i32), MetricsDelta)> {
    let mut out: Vec<((i32, i32), MetricsDelta)> = match only {
        Some(keys) => keys
            .iter()
            .filter_map(|key| deltas.get(key).map(|delta| (*key, *delta)))
            .collect(),
        None => deltas.iter().map(|(key, delta)| (*key, *delta)).collect(),
    };
    out.sort_unstable_by_key(|(partition, _)| *partition);
    out
}

impl<S: KafkaStore> ShadowStore<S> {
    /// Create a new ShadowStore wrapping the given inner store
    ///
    /// # Arguments
    /// * `inner` - The store to wrap (typically PostgresStore)
    pub fn new(inner: S) -> Self {
        Self::with_db(inner, SpiShadowDb)
    }
}

impl<S: KafkaStore, D: ShadowDb> ShadowStore<S, D> {
    /// Create a ShadowStore over `inner` whose own SQL goes through `db`.
    pub fn with_db(inner: S, db: D) -> Self {
        Self {
            inner,
            db,
            topic_cache: TopicConfigCache::new(),
            primary_status: Mutex::new(PrimaryStatus::new()),
            metrics: ShadowMetrics::default(),
            forward_tx: RwLock::new(None),
            forward_ack_rx: RwLock::new(None),
            license: RwLock::new(None),
            inflight: super::inflight::InflightTracker::new(INFLIGHT_EVICT_AFTER),
            current_slot: AtomicU64::new(0),
            sync_pending: Mutex::new(Vec::new()),
            poll_requested: AtomicBool::new(false),
            acks_only_not_attempted: AtomicBool::new(false),
            outbox_failures: Mutex::new(TickFailures::default()),
            unapplied_acks: Mutex::new(Vec::new()),
            staged_acks: Mutex::new(None),
            dead_flags: Mutex::new(None),
            staged_dead_flags: Mutex::new(None),
            batch_skips: Mutex::new(HashMap::new()),
            unwritten_metrics: Mutex::new(HashMap::new()),
            staged_metrics: Mutex::new(StagedMetrics::default()),
            counts_pause: Mutex::new(CountsPause::default()),
            counts_cursor: Mutex::new(None),
            held_rows: Mutex::new(HeldRows::default()),
            orphan_sweep: Mutex::new(OrphanSweep::new(Instant::now())),
            epoch: AtomicU64::new(0),
            reset_pending: AtomicBool::new(false),
        }
    }

    /// The database backend (tests inspect the fake through this).
    #[cfg(test)]
    pub(crate) fn db(&self) -> &D {
        &self.db
    }

    /// Set the forward channel to the network-thread forwarder.
    pub fn set_forward_channel(&self, tx: crossbeam_channel::Sender<ForwardRequest>) {
        let mut guard = write_lock(&self.forward_tx);
        *guard = Some(tx);
    }

    /// Install the channel on which the network thread returns forward acks.
    ///
    /// Must be called after construction to enable the durable outbox; the DB
    /// thread drains this on its outbox tick to finalize
    /// `kafka.shadow_tracking` rows.
    pub fn set_ack_channel(&self, rx: crossbeam_channel::Receiver<ForwardAck>) {
        let mut guard = write_lock(&self.forward_ack_rx);
        *guard = Some(rx);
    }

    /// Set license key and initialize validator (Commercial License)
    pub fn set_license_key(&self, license_key: &str) {
        let validator = LicenseValidator::new(license_key);
        let mut guard = write_lock(&self.license);
        *guard = Some(validator);
    }

    /// Check license and emit rate-limited warnings if shadow mode is active
    fn check_license(&self) {
        let guard = read_lock(&self.license);
        if let Some(ref validator) = *guard {
            validator.check_and_warn();
        }
    }

    /// The per-topic configuration cache.
    #[cfg(test)]
    pub fn topic_cache(&self) -> &TopicConfigCache {
        &self.topic_cache
    }

    /// The in-memory forwarding counters.
    #[cfg(test)]
    pub fn metrics(&self) -> &ShadowMetrics {
        &self.metrics
    }

    /// Check if we're running on the primary (not a standby)
    fn is_primary(&self) -> bool {
        let mut status = lock(&self.primary_status);
        status.check()
    }

    /// Whether `topic_id` is an *external-primary* topic — `ExternalOnly`
    /// write_mode with forwarding active. Such a topic is written and
    /// forwarded exactly like DualWrite, but its local reads are suppressed so
    /// consumers must read from the external broker. The config loader forces
    /// `forward_percentage = 100` for these topics, so every record produced
    /// while the topic is external-primary is enqueued (a sampled-out record
    /// would be readable nowhere). Records written before (the topic local-only
    /// or sampled) or while `pg_kafka.shadow_mode_enabled` was off have no outbox
    /// row and are suppressed all the same until `kafka.replay_shadow_messages`
    /// queues them (SHADOW_MODE_FLOW_DIAGRAM.md, "Read Path").
    ///
    /// Read suppression depends only on the global shadow GUC + the per-topic
    /// config.
    fn is_external_primary(&self, topic_id: i32) -> bool {
        if !self.is_enabled() {
            return false;
        }
        self.topic_cache
            .get(topic_id)
            .is_some_and(|c| c.should_forward() && c.write_mode == WriteMode::ExternalOnly)
    }

    /// Whether to suppress local reads for a topic.
    ///
    /// A healthy external-primary topic suppresses local reads so consumers cut
    /// over to the external broker. But a forward that exhausts the retry cap is
    /// dead-lettered: present locally, never external. So that it is not
    /// readable nowhere, a topic with any dead-lettered forward is served
    /// locally again. `pg_kafka.shadow_external_primary_strict` keeps full
    /// suppression (the record is accepted as lost).
    fn suppress_external_primary_reads(&self, topic_id: i32) -> bool {
        if !self.is_external_primary(topic_id) {
            return false;
        }
        if self.db.external_primary_strict() {
            return true;
        }
        !self.topic_has_dead_letters(topic_id)
    }

    /// True if the topic has a forward that exhausted the retry cap and will never be
    /// delivered externally (`external_offset` still NULL, `retry_count >= cap`).
    fn topic_has_dead_letters(&self, topic_id: i32) -> bool {
        self.db
            .topic_has_dead_letters(topic_id, self.db.settings().max_retries)
            .unwrap_or(false)
    }

    /// Force a re-check of primary status.
    ///
    /// `is_primary()` caches its result for the life of the process, which is
    /// correct only while the recovery state never changes. After a failover a
    /// promoted standby would otherwise stay cached as a non-primary and never
    /// start forwarding. The worker calls this on its periodic config-reload
    /// cycle so a promotion is picked up within one reload interval.
    pub fn refresh_primary_status(&self) -> bool {
        let mut status = lock(&self.primary_status);
        status.refresh()
    }

    /// Check if shadow mode is enabled globally by reading the GUC directly
    fn is_enabled(&self) -> bool {
        self.db.shadow_mode_enabled()
    }

    // ===== Durable forwarding outbox =====

    /// Try to hand a message to the network thread. Never blocks; gives the
    /// message back if no channel is wired up or it is full.
    fn try_send_forward(
        &self,
        msg: ForwardRequest,
    ) -> std::result::Result<(), Box<ForwardRequest>> {
        let guard = read_lock(&self.forward_tx);
        match guard.as_ref() {
            Some(tx) => tx.try_send(msg).map_err(|e| Box::new(e.into_inner())),
            None => Err(Box::new(msg)),
        }
    }

    /// Note sampled-out records of one partition, for the in-RAM counter and (when
    /// `pg_kafka.shadow_metrics_enabled`) `kafka.shadow_metrics.messages_skipped`.
    ///
    /// Nothing is counted or written here. The request may still roll back, and a
    /// statement of its own would have to wait for the partition's metrics row
    /// whenever another session holds it, on the DB thread, and then fail the request.
    /// The count is noted under the xid of the request's (sub)transaction and counted
    /// once that committed (`take_sync_holds`); the outbox tick writes it.
    fn count_skipped(&self, partition: (i32, i32), n: u64) {
        if n == 0 {
            return;
        }
        let xid = self.db.current_transaction_id();
        let mut skips = lock(&self.batch_skips);
        let count = skips.entry((xid, partition)).or_default();
        *count = count.saturating_add(n);
    }

    /// Enqueue the records of a transaction about to commit into the durable
    /// outbox, in the commit's own transaction.
    ///
    /// The records are found in `kafka.messages` (the producer's pending rows), not
    /// in worker memory: nothing is held per record while the transaction is open,
    /// so its size does not matter, and a worker restart or a retried EndTxn loses
    /// nothing. Each record the topic's configuration at commit time selects gets a
    /// pending `shadow_tracking` row (an existing one is left alone, so nothing is
    /// enqueued twice); the outbox poll then forwards it like a plain produce:
    /// non-blocking, at-least-once, re-partitioned by key, and durably retried
    /// (which matters most for external-primary topics, whose local reads are
    /// suppressed). This must run before the inner commit, which makes the rows
    /// visible and so no longer tells them apart.
    fn enqueue_committed_txn_outbox(&self, producer_id: i64, producer_epoch: i16) -> Result<()> {
        let mut forward_all = Vec::new();
        let mut sampled = Vec::new();
        for (topic_id, percentage) in self.topic_cache.forwarding_topics() {
            if percentage >= 100 {
                forward_all.push(topic_id);
            } else {
                sampled.push((topic_id, percentage));
            }
        }
        if forward_all.is_empty() && sampled.is_empty() {
            return Ok(());
        }
        self.check_license();
        let skipped = self.db.enqueue_pending_txn_records(
            producer_id,
            producer_epoch,
            &forward_all,
            &sampled,
        )?;
        for (partition, n) in skipped {
            self.count_skipped(partition, n);
        }
        Ok(())
    }

    /// Write durable outbox rows for a freshly-produced batch.
    ///
    /// For each record percentage routing selects, insert a *pending*
    /// `kafka.shadow_tracking` row in the CURRENT transaction (this runs inside
    /// the produce request's subtransaction), so the outbox is exactly
    /// consistent with what was persisted locally. No payload is copied: it
    /// already lives in `kafka.messages`. Sync topics also note the rows so the
    /// worker can hold the request's response until they are delivered.
    fn enqueue_outbox(
        &self,
        topic_id: i32,
        partition_id: i32,
        records: &[Record],
        base_offset: i64,
        config: &TopicShadowConfig,
    ) {
        let settings = self.db.settings();
        self.check_license();

        let mut rows: Vec<RowKey> = Vec::with_capacity(records.len());
        let mut skipped = 0u64;
        for (local_offset, record) in (base_offset..).zip(records) {
            match make_forward_decision(
                record.key.as_deref(),
                local_offset,
                config.forward_percentage,
            ) {
                ForwardDecision::Skip => skipped += 1,
                ForwardDecision::Forward => {
                    rows.push(RowKey::new(topic_id, partition_id, local_offset));
                }
            }
        }
        self.count_skipped((topic_id, partition_id), skipped);

        if rows.is_empty() {
            return;
        }
        if let Err(e) = self.db.insert_outbox_rows(&rows) {
            tracing::warn!(
                "Shadow: failed to write {} outbox row(s) for topic_id={topic_id} partition={partition_id}: {e:?}",
                rows.len()
            );
            return;
        }

        // Sync topics: the response waits for these rows (see
        // `take_sync_holds`). Nothing leaves for the external broker while the
        // request can still roll back: the poll claims the rows only after the
        // commit. Without an external broker configured nothing claims them (see
        // `poll_and_forward_outbox`), so a hold would only delay the response by the whole
        // sync timeout: the rows wait in the outbox, unheld, until a broker is configured.
        if config.sync_mode == SyncMode::Sync
            && settings.sync_timeout_ms > 0
            && self.db.forwarding_configured()
        {
            let xid = self.db.current_transaction_id();
            let slot = self.current_slot.load(Ordering::Relaxed);
            let mut queue = lock(&self.sync_pending);
            for key in rows {
                if queue.len() >= SYNC_PENDING_CAP {
                    tracing::warn!(
                        "Shadow: {} sync forwards awaiting commit; not holding the rest",
                        queue.len()
                    );
                    break;
                }
                queue.push(SyncPending { slot, xid, key });
            }
        }
    }

    /// Called by the worker before each request of a batch; returns the
    /// request's slot, which `take_sync_holds` reports its sync rows under.
    pub fn begin_request(&self) -> u64 {
        self.current_slot.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// After the batch committed: the sync-mode rows of every request whose
    /// writes committed, by request slot (a row from a rolled-back request is
    /// dropped: its outbox row is gone too). Asks for an immediate outbox poll
    /// so the rows go out at once. The sampled-out records of the requests that
    /// committed are counted (the in-RAM counter, and, with
    /// `pg_kafka.shadow_metrics_enabled`, kept for the outbox tick to write); those of
    /// the others are dropped (so are those of a batch whose commit failed, at the next
    /// call).
    pub fn take_sync_holds(&self) -> HashMap<u64, Vec<RowKey>> {
        let queued = std::mem::take(&mut *lock(&self.sync_pending));
        let skips = std::mem::take(&mut *lock(&self.batch_skips));
        let mut holds: HashMap<u64, Vec<RowKey>> = HashMap::new();
        let mut committed: HashMap<u32, bool> = HashMap::new();
        for SyncPending { slot, xid, key } in queued {
            let ok = *committed
                .entry(xid)
                .or_insert_with(|| self.db.transaction_committed(xid));
            if ok {
                holds.entry(slot).or_default().push(key);
            }
        }
        if !skips.is_empty() {
            let metrics_enabled = self.db.settings().metrics_enabled;
            let mut unwritten = lock(&self.unwritten_metrics);
            for ((xid, partition), n) in skips {
                let ok = *committed
                    .entry(xid)
                    .or_insert_with(|| self.db.transaction_committed(xid));
                if !ok {
                    continue;
                }
                self.metrics.skipped.fetch_add(n, Ordering::Relaxed);
                if metrics_enabled {
                    let delta = MetricsDelta {
                        skipped: i64::try_from(n).unwrap_or(i64::MAX),
                        ..MetricsDelta::default()
                    };
                    unwritten.entry(partition).or_default().merge(&delta);
                }
            }
        }
        if !holds.is_empty() {
            self.poll_requested.store(true, Ordering::Relaxed);
        }
        holds
    }

    /// Hold a committed sync-mode response until `keys` are delivered or
    /// `pg_kafka.shadow_sync_timeout_ms` passes. The worker is
    /// not blocked: the forwarder releases the response. If the hold cannot be
    /// handed over (no forwarder, full channel) the response is released now.
    pub fn hold_response(&self, keys: Vec<RowKey>, release: HeldRelease) {
        if !self.send_pending_reset() {
            release.release();
            return;
        }
        let timeout = Duration::from_millis(self.db.settings().sync_timeout_ms);
        let hold = ForwardRequest::Hold(SyncHold {
            keys,
            timeout,
            release,
        });
        if let Err(refused) = self.try_send_forward(hold) {
            if let ForwardRequest::Hold(hold) = *refused {
                hold.release.release();
            }
        }
    }

    /// Whether the worker's outbox tick should run now, `since_last` after the
    /// previous one: every `OUTBOX_POLL_INTERVAL`, when requested as soon as
    /// `OUTBOX_MIN_TICK_SPACING` has passed, and never during a failure backoff.
    pub fn outbox_tick_due(&self, since_last: Duration) -> bool {
        if self.outbox_paused() {
            return false;
        }
        (self.poll_requested.load(Ordering::Relaxed) && since_last >= OUTBOX_MIN_TICK_SPACING)
            || since_last >= OUTBOX_POLL_INTERVAL
    }

    /// Whether a tick should run with `pg_kafka.shadow_mode_enabled` off, `since_last`
    /// after the previous one. Nothing is claimed then, but what the worker still
    /// holds must not wait for the switch to come back on (a restart would lose it):
    /// acks of forwards dispatched before the switch (unapplied, their rows would be
    /// sent a second time), counts not yet in `kafka.shadow_metrics`, and the rows of
    /// deleted topics. Such a tick runs every `OUTBOX_POLL_INTERVAL` while any is left,
    /// and not at all otherwise.
    pub fn settling_tick_due(&self, since_last: Duration) -> bool {
        since_last >= OUTBOX_POLL_INTERVAL && !self.outbox_paused() && self.has_unsettled_work()
    }

    /// Acks to apply, counts to write or orphaned metrics rows to remove.
    fn has_unsettled_work(&self) -> bool {
        let now = Instant::now();
        !lock(&self.unapplied_acks).is_empty()
            || read_lock(&self.forward_ack_rx)
                .as_ref()
                .is_some_and(|rx| !rx.is_empty())
            || self.counts_write_due(now)
            || lock(&self.orphan_sweep).due(now)
    }

    /// How long the worker may wait for requests, `since_last` after the
    /// previous tick, before a requested tick is due: `None` when no tick is
    /// requested (or the tick is paused), so the worker's usual wait applies.
    pub fn outbox_requested_wait(&self, since_last: Duration) -> Option<Duration> {
        (self.poll_requested.load(Ordering::Relaxed) && !self.outbox_paused())
            .then(|| OUTBOX_MIN_TICK_SPACING.saturating_sub(since_last))
    }

    fn outbox_paused(&self) -> bool {
        lock(&self.outbox_failures)
            .paused_until
            .is_some_and(|until| Instant::now() < until)
    }

    /// Ask for the next tick at once, unless the forwarder answered the last
    /// drained acks without sending any: the rows it gave back are due again,
    /// and an immediate tick would only claim them again.
    fn request_poll(&self) {
        if !self.acks_only_not_attempted.load(Ordering::Relaxed) {
            self.poll_requested.store(true, Ordering::Relaxed);
        }
    }

    /// Record how an outbox tick ended. A failure pauses the tick exponentially
    /// (up to `OUTBOX_FAILURE_BACKOFF_MAX`); a lock timeout pauses it one
    /// `OUTBOX_POLL_INTERVAL` and leaves the failure count alone
    /// ([`TickOutcome::LockTimedOut`]). Returns whether this outcome should be logged
    /// (the first failure or lock timeout, then at the 2nd, 4th, 8th... in a row).
    pub fn note_outbox_tick(&self, outcome: TickOutcome) -> bool {
        let mut failures = lock(&self.outbox_failures);
        let n = match outcome {
            TickOutcome::Ok => {
                *failures = TickFailures::default();
                return false;
            }
            TickOutcome::LockTimedOut => {
                failures.lock_timeouts = failures.lock_timeouts.saturating_add(1);
                failures.paused_until = Some(Instant::now() + OUTBOX_POLL_INTERVAL);
                failures.lock_timeouts
            }
            TickOutcome::Failed => {
                failures.consecutive = failures.consecutive.saturating_add(1);
                let n = failures.consecutive;
                let pause = OUTBOX_POLL_INTERVAL
                    .saturating_mul(1u32 << (n - 1).min(10))
                    .min(OUTBOX_FAILURE_BACKOFF_MAX);
                failures.paused_until = Some(Instant::now() + pause);
                n
            }
        };
        self.poll_requested.store(false, Ordering::Relaxed);
        n.is_power_of_two()
    }

    /// Claim a batch of due outbox rows and hand them to the network thread
    /// (ordering and retry rules in `ShadowDb::claim_due_outbox_rows`).
    /// Claims at most `pg_kafka.shadow_batch_size` rows and no more than the
    /// in-flight room left. Returns the number of rows dispatched.
    pub fn poll_and_forward_outbox(&self) -> super::error::ShadowResult<usize> {
        self.poll_requested.store(false, Ordering::Relaxed);
        // Nothing to do if no forward channel is wired up yet.
        {
            let guard = read_lock(&self.forward_tx);
            if guard.is_none() {
                return Ok(0);
            }
        }
        // The forwarder must forget the dropped schema's forwards before it
        // gets a record of the new one; the next tick tries again.
        if !self.send_pending_reset() {
            return Ok(0);
        }
        // The forwarder answers every record NotAttempted without an external
        // broker, which leaves it due again: claiming it would only churn the
        // outbox. The rows wait, and go out once the broker is configured.
        if !self.db.forwarding_configured() {
            return Ok(0);
        }

        let settings = self.db.settings();
        let room = MAX_INFLIGHT.saturating_sub(self.inflight.len());
        let limit = usize::try_from(settings.batch_size.max(1))
            .unwrap_or(usize::MAX)
            .min(room);
        if limit == 0 {
            return Ok(0);
        }

        let claim = self
            .db
            .claim_due_outbox_rows(&OutboxClaim {
                batch_limit: i64::try_from(limit).unwrap_or(i64::MAX),
                max_retries: settings.max_retries,
                backoff_base_ms: settings.retry_backoff_ms,
                backoff_max_ms: OUTBOX_MAX_BACKOFF_MS,
                inflight: self.inflight.live_keys(),
                sync_dead_flags: !self.dead_flags_current(settings.max_retries),
            })
            .map_err(|e: KafkaError| {
                // Whatever it wrote is rolled back or unknown: sync again.
                self.forget_dead_flags_sync();
                super::error::ShadowError::DatabaseError(format!("outbox poll failed: {e}"))
            })?;
        if claim.dead_flags_synced {
            *lock(&self.staged_dead_flags) = Some(settings.max_retries);
        }
        let more_due = claim.more_due(limit);
        let records = claim.records;

        let mut dispatched = 0usize;
        let mut not_sent: Vec<RowKey> = Vec::new();
        for record in records {
            let key = record.row;
            // The claim excluded in-flight rows, so this registers a fresh entry.
            self.inflight.try_begin(key);
            if self
                .try_send_forward(ForwardRequest::Record(record))
                .is_ok()
            {
                dispatched += 1;
            } else {
                self.inflight.complete(&key);
                not_sent.push(key);
            }
        }
        if !not_sent.is_empty() {
            // Never reached the forwarder: close the attempt without counting it.
            tracing::debug!(
                "Shadow: forward channel unavailable, {} row(s) left pending",
                not_sent.len()
            );
            // These rows were claimed (and locked) by this transaction: none is held.
            self.db
                .apply_not_attempted(&not_sent)
                .map_err(|e| super::error::ShadowError::DatabaseError(e.to_string()))?;
        }
        // A full claim, or a partition that used its whole share, means more
        // rows are probably due: poll again at once. Not when the channel
        // refused rows: an immediate poll would claim them again and spin
        // (the worker skips its receive wait while a poll is requested).
        if more_due && not_sent.is_empty() {
            self.request_poll();
        }
        Ok(dispatched)
    }

    /// The extension was dropped (and possibly re-created) under the worker. Its
    /// outbox is gone, and a re-created one reuses row keys (`kafka.topics.id`
    /// starts again), so nothing kept for the old rows may touch the new ones:
    /// forget the in-flight forwards (their keys would keep new rows from being
    /// claimed), the acks not applied yet, the staged application and dead-flag
    /// sync, and the sync rows of the batch; move to a new epoch, so the acks
    /// still coming for the old forwards are ignored (a late delivery ack would
    /// mark a new, never-sent row delivered; a failure would charge it an
    /// attempt); and tell the forwarder, before anything else is sent, to drop
    /// the old forwards' fences, records and holds.
    pub fn forget_dropped_schema(&self) {
        let epoch = self.epoch.fetch_add(1, Ordering::Relaxed) + 1;
        self.inflight.clear();
        lock(&self.unapplied_acks).clear();
        lock(&self.staged_acks).take();
        lock(&self.sync_pending).clear();
        // Counts of the old schema's partitions (a re-created one reuses topic ids).
        lock(&self.batch_skips).clear();
        lock(&self.unwritten_metrics).clear();
        *lock(&self.staged_metrics) = StagedMetrics::default();
        *lock(&self.counts_pause) = CountsPause::default();
        lock(&self.held_rows).clear();
        self.forget_dead_flags_sync();
        self.acks_only_not_attempted.store(false, Ordering::Relaxed);
        self.reset_pending.store(true, Ordering::Relaxed);
        tracing::debug!("Shadow: schema dropped, outbox state reset (epoch {epoch})");
        self.send_pending_reset();
    }

    /// Tell the forwarder of the current epoch if it has not been told yet.
    /// Returns whether it has been (false: no channel, or a full one).
    fn send_pending_reset(&self) -> bool {
        if !self.reset_pending.load(Ordering::Relaxed) {
            return true;
        }
        let epoch = self.epoch.load(Ordering::Relaxed);
        if self.try_send_forward(ForwardRequest::Reset(epoch)).is_err() {
            return false;
        }
        self.reset_pending.store(false, Ordering::Relaxed);
        true
    }

    /// Whether `kafka.shadow_tracking.dead` agrees with `cap` on every pending row,
    /// so the claim can skip the full sync: the last committed sync used `cap` and
    /// no failure ack used another cap since. Every other change of `retry_count`
    /// keeps `dead` in its own statement.
    fn dead_flags_current(&self, cap: i64) -> bool {
        *lock(&self.dead_flags) == Some(cap)
    }

    /// Make the next claim run the full dead-flag sync: the flags may disagree with
    /// the cap (the schema was dropped, recreated or upgraded under the worker).
    pub fn forget_dead_flags_sync(&self) {
        *lock(&self.dead_flags) = None;
        lock(&self.staged_dead_flags).take();
    }

    /// The current tick's poll failed or was rolled back: a sync it ran did not
    /// take effect, so it is not made final at the commit.
    pub fn discard_staged_poll(&self) {
        lock(&self.staged_dead_flags).take();
    }

    /// Drain the currently-available forward acks and finalize their outbox
    /// rows, a few statements per tick whatever the number of acks.
    /// Non-blocking. Returns the number of acks applied.
    ///
    /// The application is part of the caller's transaction, so it is only
    /// staged here: the caller calls [`commit_applied_acks`](Self::commit_applied_acks)
    /// once that transaction committed. Until then every ack stays queued and
    /// its row in flight, so the poll does not re-send it. Acks of a tick that
    /// never reached that call (an ERROR rolled the application back, the
    /// COMMIT failed) are applied again by the next call, before new ones; so
    /// are acks whose statement failed.
    pub fn drain_forward_acks(&self) -> usize {
        // A staged application (or sync, or metrics write) whose commit was not
        // reported was rolled back.
        lock(&self.staged_acks).take();
        lock(&self.staged_dead_flags).take();
        *lock(&self.staged_metrics) = StagedMetrics::default();
        let acks: Vec<ForwardAck> = {
            let mut unapplied = lock(&self.unapplied_acks);
            let guard = read_lock(&self.forward_ack_rx);
            let epoch = self.epoch.load(Ordering::Relaxed);
            if let Some(rx) = guard.as_ref() {
                while unapplied.len() < MAX_ACKS_PER_TICK {
                    match rx.try_recv() {
                        Ok(ack) if ack.epoch == epoch => unapplied.push(ack),
                        // A forward of a dropped schema (see `forget_dropped_schema`).
                        Ok(_) => {}
                        Err(_) => break,
                    }
                }
            }
            unapplied.clone()
        };
        self.acks_only_not_attempted.store(
            !acks.is_empty()
                && acks
                    .iter()
                    .all(|ack| matches!(ack.outcome, ForwardOutcome::NotAttempted(_))),
            Ordering::Relaxed,
        );
        if acks.len() >= MAX_ACKS_PER_TICK {
            self.request_poll();
        }
        // Reached only when no statement raised an ERROR.
        let staged = self.apply_acks(&acks);
        let applied = acks.len() - staged.retry.len();
        *lock(&self.staged_acks) = Some(staged);
        applied
    }

    /// The transaction of the last [`drain_forward_acks`](Self::drain_forward_acks)
    /// committed: its applied acks are done (their rows leave the in-flight set
    /// and may be claimed again), the forwarding counters move, and the dead
    /// letters it made are logged.
    pub fn commit_applied_acks(&self) {
        if let Some(cap) = lock(&self.staged_dead_flags).take() {
            *lock(&self.dead_flags) = Some(cap);
        }
        let staged = lock(&self.staged_acks).take();
        let metrics = std::mem::take(&mut *lock(&self.staged_metrics));
        {
            // The acks' counts join those not written yet; the partitions the tick
            // settled (it wrote both) leave.
            let mut unwritten = lock(&self.unwritten_metrics);
            if let Some(staged) = &staged {
                for (partition, delta) in &staged.metrics {
                    unwritten.entry(*partition).or_default().merge(delta);
                }
            }
            for partition in metrics.settled {
                unwritten.remove(&partition);
            }
        }
        if let Some(swept) = metrics.swept {
            lock(&self.orphan_sweep).succeeded(Instant::now(), swept.more_left());
        }
        let Some(staged) = staged else {
            return;
        };
        *lock(&self.unapplied_acks) = staged.retry;
        for row in &staged.resolved {
            self.inflight.complete(row);
        }
        self.metrics
            .forwarded
            .fetch_add(staged.forwarded, Ordering::Relaxed);
        self.metrics
            .failed
            .fetch_add(staged.failed, Ordering::Relaxed);
        for (key, msg) in staged.dead_lettered {
            // At the retry cap the poll stops retrying this row (it is
            // dead-lettered). For an external-primary topic the record then
            // falls back to local reads unless strict: log loudly.
            crate::pg_warning!(
                "shadow forward dead-lettered after {} failed attempts (topic_id={}, partition_id={}, local_offset={}): {} — re-queue it with kafka.replay_shadow_messages(); external-primary reads for this topic fall back to local unless pg_kafka.shadow_external_primary_strict is set",
                staged.max_retries,
                key.topic_id,
                key.partition_id,
                key.local_offset,
                msg
            );
        }
    }

    /// Finalize outbox rows from forward acks, in the current transaction.
    /// Returns what has to wait for its commit, including the acks whose
    /// statement failed, to be applied again.
    ///
    /// Delivered → external offset recorded; the row is done. Failed → the row
    /// stays pending with `retry_count + 1` and the error, and is re-attempted
    /// after its backoff; at `pg_kafka.shadow_max_retries` it is a dead letter.
    /// NotAttempted → the attempt is closed without counting. The forward metric
    /// in `kafka.shadow_metrics` is counted exactly once, on the transition (staged in
    /// [`StagedAcks::metrics`], written by `add_metrics_to_db`).
    fn apply_acks(&self, acks: &[ForwardAck]) -> StagedAcks {
        let settings = self.db.settings();
        let mut staged = StagedAcks {
            max_retries: settings.max_retries,
            ..StagedAcks::default()
        };
        if acks.is_empty() {
            return staged;
        }
        let mut delivered: Vec<(RowKey, i64)> = Vec::new();
        // When each delivery happened: the count may be written much later.
        let mut delivered_at: HashMap<RowKey, i64> = HashMap::new();
        let mut failed: Vec<(RowKey, String)> = Vec::new();
        let mut not_attempted: Vec<RowKey> = Vec::new();
        for ack in acks {
            match &ack.outcome {
                ForwardOutcome::Delivered(x) => {
                    delivered.push((ack.row, *x));
                    if settings.metrics_enabled {
                        let at = delivered_at.entry(ack.row).or_insert(i64::MIN);
                        *at = (*at).max(ack.at_micros());
                    }
                }
                ForwardOutcome::Failed(e) => failed.push((ack.row, e.clone())),
                ForwardOutcome::NotAttempted(_) => not_attempted.push(ack.row),
            }
        }

        // Rows another transaction holds: their acks were skipped, not applied, and
        // stay queued with their rows in flight until a later tick applies them.
        let mut held: HashSet<RowKey> = HashSet::new();
        let mut delivered_ok = true;
        match self.db.apply_delivered(&delivered) {
            Ok(applied) => {
                staged.forwarded = applied.transitioned as u64;
                if settings.metrics_enabled {
                    for row in &applied.rows {
                        staged
                            .metrics
                            .entry(row.partition())
                            .or_default()
                            .merge(&MetricsDelta {
                                forwarded: 1,
                                last_forwarded_offset: row.local_offset,
                                last_forwarded_at: delivered_at.get(row).copied(),
                                ..MetricsDelta::default()
                            });
                    }
                }
                held.extend(applied.held);
            }
            Err(e) => {
                tracing::warn!("Shadow: failed to apply delivery acks (retried): {:?}", e);
                delivered_ok = false;
            }
        }
        let mut failed_ok = true;
        if !failed.is_empty() {
            // The failures set `dead` with this tick's cap: if the last sync used
            // another one, the next claim must sync (even if the cap reverts first).
            let mut synced = lock(&self.dead_flags);
            if synced.is_some_and(|cap| cap != settings.max_retries) {
                *synced = None;
            }
        }
        match self.db.apply_failed(&failed, settings.max_retries) {
            Ok(applied) => {
                staged.failed = applied.transitioned as u64;
                if settings.metrics_enabled {
                    for row in &applied.rows {
                        staged
                            .metrics
                            .entry(row.partition())
                            .or_default()
                            .merge(&MetricsDelta {
                                failed: 1,
                                ..MetricsDelta::default()
                            });
                    }
                }
                staged.dead_lettered = applied.dead_lettered;
                held.extend(applied.held);
            }
            Err(e) => {
                tracing::warn!("Shadow: failed to apply failure acks (retried): {:?}", e);
                failed_ok = false;
            }
        }
        let mut not_attempted_ok = true;
        match self.db.apply_not_attempted(&not_attempted) {
            Ok(applied) => held.extend(applied.held),
            Err(e) => {
                tracing::warn!(
                    "Shadow: failed to apply not-attempted acks (retried): {:?}",
                    e
                );
                not_attempted_ok = false;
            }
        }

        for ack in acks {
            let applied = match ack.outcome {
                ForwardOutcome::Delivered(_) => delivered_ok,
                ForwardOutcome::Failed(_) => failed_ok,
                ForwardOutcome::NotAttempted(_) => not_attempted_ok,
            };
            if applied && !held.contains(&ack.row) {
                staged.resolved.push(ack.row);
            } else {
                staged.retry.push(ack.clone());
            }
        }
        staged
    }

    /// Write `kafka.shadow_metrics`: add the counts not written yet (requests'
    /// sampled-out records, and the acks the current tick applied), and remove the rows
    /// of deleted topics when a sweep is due. Called by the outbox tick after everything
    /// else it does, in its transaction.
    ///
    /// `run` runs one step (a closure returning whether it succeeded) in a
    /// subtransaction of its own under the metrics `lock_timeout`, and reports a failed
    /// or rolled-back step as `Err` with the reason. The steps: update the partitions'
    /// existing rows; if some have none, insert those (only this one can meet a row
    /// another open transaction inserted, and it must not undo the updates); the orphan
    /// sweep. Nothing here waits for a row (`SKIP LOCKED`); a lock on the table, or
    /// that insert, ends its step within the timeout, and the counts wait in memory for
    /// `COUNTS_RETRY_PAUSE` (`metrics_pacing`). Staged like the acks:
    /// [`commit_applied_acks`](Self::commit_applied_acks) drops the written counts once
    /// the transaction committed. Returns a WARNING to log, sparsely, for a step that
    /// failed.
    ///
    /// No result of this changes when the next tick runs or what it claims: the tick's
    /// own outcome is decided before it.
    pub fn write_metrics<R>(&self, run: R) -> Option<String>
    where
        R: FnMut(&mut dyn FnMut() -> bool) -> std::result::Result<(), String>,
    {
        self.write_metrics_at(Instant::now(), run)
    }

    /// [`write_metrics`](Self::write_metrics) at `now`.
    fn write_metrics_at<R>(&self, now: Instant, mut run: R) -> Option<String>
    where
        R: FnMut(&mut dyn FnMut() -> bool) -> std::result::Result<(), String>,
    {
        *lock(&self.staged_metrics) = StagedMetrics::default();
        let mut warnings: Vec<String> = Vec::new();
        if self.counts_write_due(now) {
            let added = run(&mut || self.add_metrics_to_db(now));
            let mut result = added.clone();
            if result.is_ok() && !lock(&self.staged_metrics).missing.is_empty() {
                result = run(&mut || self.insert_missing_metrics());
            }
            match result {
                Ok(()) => {
                    let staged = lock(&self.staged_metrics);
                    if staged.held > 0 && staged.settled.is_empty() && staged.missing.is_empty() {
                        lock(&self.counts_pause).all_held(now);
                    } else {
                        lock(&self.counts_pause).succeeded();
                    }
                }
                Err(e) => {
                    let (log, skip) = {
                        let mut pause = lock(&self.counts_pause);
                        (pause.failed(now), pause.skip_failed_chunk())
                    };
                    if log {
                        warnings.push(format!(
                            "counts not written to kafka.shadow_metrics (kept in memory, \
                             retried every {} s): {e}",
                            COUNTS_RETRY_PAUSE.as_secs()
                        ));
                    }
                    // The update step failed: after a few failures in a row the next
                    // write starts after its chunk, which keeps its counts.
                    if added.is_err() && skip {
                        let staged = lock(&self.staged_metrics);
                        if staged.chunk_taken {
                            *lock(&self.counts_cursor) = staged.chunk_last;
                        }
                    }
                }
            }
        }
        if lock(&self.orphan_sweep).due(now) {
            if let Err(e) = run(&mut || self.sweep_orphan_metrics()) {
                if lock(&self.orphan_sweep).failed(now) {
                    warnings.push(format!(
                        "rows of deleted topics not removed from kafka.shadow_metrics \
                         (retried): {e}"
                    ));
                }
            }
        }
        (!warnings.is_empty()).then(|| warnings.join("; "))
    }

    /// Whether there are counts to write at `now` and the write is not paused.
    fn counts_write_due(&self, now: Instant) -> bool {
        lock(&self.counts_pause).due(now)
            && (!lock(&self.unwritten_metrics).is_empty()
                || lock(&self.staged_acks)
                    .as_ref()
                    .is_some_and(|staged| !staged.metrics.is_empty()))
    }

    /// Topics were deleted (a DeleteTopics committed): their `kafka.shadow_metrics`
    /// rows are removed by an orphan sweep at the next tick the spacing allows.
    pub fn request_orphan_metrics_sweep(&self) {
        lock(&self.orphan_sweep).request(Instant::now());
    }

    /// The first step of [`write_metrics`](Self::write_metrics): add the counts to the
    /// partitions' existing rows and note which partitions have none. With
    /// `pg_kafka.shadow_metrics_enabled` off nothing is written and the unwritten
    /// counts are dropped. Returns whether the statement ran.
    ///
    /// It covers at most [`COUNTS_WRITE_CHUNK`] of the partitions with counts (those
    /// not written yet and the tick's acks'), the next in key order after where the
    /// last write ended (`next_counts_chunk`). Each partition's counts are taken whole;
    /// the others' stay in `unwritten_metrics` (the tick's acks' join them once the
    /// tick commits) for the next ticks. Partitions whose row a write found held within
    /// the last `COUNTS_RETRY_PAUSE` are left out (`held_rows`), so a held row is probed
    /// about once a pause however often the others are written; the rows this write
    /// finds held join them.
    fn add_metrics_to_db(&self, now: Instant) -> bool {
        if !self.db.settings().metrics_enabled {
            lock(&self.unwritten_metrics).clear();
            return true;
        }
        let (deltas, last): (MetricsDeltas, _) = {
            let mut held_rows = lock(&self.held_rows);
            held_rows.expire(now);
            let unwritten = lock(&self.unwritten_metrics);
            let staged_acks = lock(&self.staged_acks);
            let acks = staged_acks.as_ref().map(|staged| &staged.metrics);
            let keys = unwritten
                .keys()
                .copied()
                .chain(
                    acks.into_iter()
                        .flat_map(|acks| acks.keys().copied())
                        .filter(|key| !unwritten.contains_key(key)),
                )
                .filter(|key| held_rows.is_empty() || !held_rows.paused(*key));
            let chunk = next_counts_chunk(keys, *lock(&self.counts_cursor), COUNTS_WRITE_CHUNK);
            let deltas = chunk
                .keys
                .iter()
                .map(|key| {
                    let mut delta = unwritten.get(key).copied().unwrap_or_default();
                    if let Some(ack) = acks.and_then(|acks| acks.get(key)) {
                        delta.merge(ack);
                    }
                    (*key, delta)
                })
                .collect();
            (deltas, chunk.last)
        };
        if deltas.is_empty() {
            return true;
        }
        {
            let mut staged = lock(&self.staged_metrics);
            staged.chunk_taken = true;
            staged.chunk_last = last;
        }
        match self.db.add_metrics(&sorted_deltas(&deltas, None)) {
            Ok(added) => {
                *lock(&self.counts_cursor) = last;
                if added.written.len() + added.missing.len() < deltas.len() {
                    // The rows the update skipped are held: leave them out for a pause.
                    let seen: HashSet<(i32, i32)> = added
                        .written
                        .iter()
                        .chain(&added.missing)
                        .copied()
                        .collect();
                    lock(&self.held_rows).held(
                        deltas.keys().copied().filter(|key| !seen.contains(key)),
                        now,
                    );
                }
                let mut staged = lock(&self.staged_metrics);
                staged.held = deltas
                    .len()
                    .saturating_sub(added.written.len() + added.missing.len());
                staged.deltas = deltas;
                staged.settled = added.written;
                staged.missing = added.missing;
                true
            }
            Err(e) => {
                tracing::warn!("Shadow: failed to write kafka.shadow_metrics (retried): {e}");
                false
            }
        }
    }

    /// The second step: create the rows of the partitions the first found missing. A
    /// partition whose topic no longer exists gets none, and its counts are dropped.
    fn insert_missing_metrics(&self) -> bool {
        let deltas = {
            let staged = lock(&self.staged_metrics);
            sorted_deltas(&staged.deltas, Some(&staged.missing))
        };
        match self.db.insert_metrics(&deltas) {
            Ok(settled) => {
                lock(&self.staged_metrics).settled.extend(settled);
                true
            }
            Err(e) => {
                tracing::warn!("Shadow: failed to insert kafka.shadow_metrics rows (retried): {e}");
                false
            }
        }
    }

    /// The last step: remove rows whose topic no longer exists.
    fn sweep_orphan_metrics(&self) -> bool {
        match self.db.delete_orphan_metrics() {
            Ok(swept) => {
                if swept.deleted > 0 {
                    tracing::debug!(
                        "Shadow: removed {} kafka.shadow_metrics row(s) of deleted topics",
                        swept.deleted
                    );
                }
                lock(&self.staged_metrics).swept = Some(swept);
                true
            }
            Err(e) => {
                tracing::warn!("Shadow: kafka.shadow_metrics orphan sweep failed (retried): {e}");
                false
            }
        }
    }

    /// Reload the per-topic configuration from `kafka.shadow_config` (at
    /// startup and on every config reload). Returns the number of topics.
    ///
    /// The cache is *replaced*, so a topic whose row was deleted stops
    /// forwarding; a failed query keeps the previous cache instead of serving
    /// an empty one.
    pub fn load_topic_config_from_db(&self) -> super::error::ShadowResult<usize> {
        let Some(mut new_configs) = self.db.load_topic_configs() else {
            return Err(super::error::ShadowError::DatabaseError(
                "failed to query kafka.shadow_config".to_string(),
            ));
        };

        for config in &mut new_configs {
            // An external-primary topic suppresses local
            // reads, so a record sampled out by forward_percentage would
            // be readable nowhere — neither locally (suppressed) nor
            // externally (not forwarded). Force 100% so every record is
            // forwarded; the percentage dial is meaningless here.
            if config.write_mode == WriteMode::ExternalOnly && config.forward_percentage != 100 {
                tracing::warn!(
                    "Shadow: topic '{}' is external-primary (ExternalOnly) but \
                     forward_percentage={}; forcing 100% to avoid unreadable records",
                    config.topic_name,
                    config.forward_percentage
                );
                config.forward_percentage = 100;
            }
        }

        let count = new_configs.len();
        self.topic_cache.replace(new_configs);

        Ok(count)
    }

    /// Log the in-memory counters (if any moved) and reset them. Called
    /// periodically by the worker.
    #[expect(
        clippy::unnecessary_wraps,
        reason = "the worker handles this like its other fallible maintenance steps"
    )]
    pub fn flush_metrics_to_db(&self) -> super::error::ShadowResult<()> {
        let forwarded = self.metrics.forwarded.swap(0, Ordering::Relaxed);
        let skipped = self.metrics.skipped.swap(0, Ordering::Relaxed);
        let failed = self.metrics.failed.swap(0, Ordering::Relaxed);
        if forwarded > 0 || skipped > 0 || failed > 0 {
            tracing::info!(
                "Shadow metrics: forwarded={forwarded}, skipped={skipped}, failed={failed}"
            );
        }
        Ok(())
    }
}

// Roles shadow mode does not change are forwarded to the wrapped store wholesale.
impl<S: KafkaStore, D: ShadowDb> TopicStore for ShadowStore<S, D> {
    delegate_topic_store!(TopicStore, inner);
}

impl<S: KafkaStore, D: ShadowDb> OffsetStore for ShadowStore<S, D> {
    delegate_offset_store!(OffsetStore, inner);
}

impl<S: KafkaStore, D: ShadowDb> ProducerStore for ShadowStore<S, D> {
    delegate_producer_store!(ProducerStore, inner);
}

// The log: writes feed the outbox (forwarding); reads are suppressed for
// external-primary topics.
impl<S: KafkaStore, D: ShadowDb> LogStore for ShadowStore<S, D> {
    fn insert_records(&self, topic_id: i32, partition_id: i32, records: &[Record]) -> Result<i64> {
        // Only the primary forwards, and only while shadow mode is on.
        if !self.is_enabled() || !self.is_primary() {
            return self.inner.insert_records(topic_id, partition_id, records);
        }

        // ExternalOnly and DualWrite write identically: the record is always
        // persisted locally (a real offset) and, when configured, forwarded
        // through the outbox. write_mode governs only reads (an external-primary
        // topic suppresses local fetches), so delivery comes from exactly one
        // source and forward_percentage is a real cutover dial.
        let topic_config = self.topic_cache.get(topic_id);
        let base_offset = self.inner.insert_records(topic_id, partition_id, records)?;

        if let Some(config) = &topic_config {
            if config.should_forward() {
                self.enqueue_outbox(topic_id, partition_id, records, base_offset, config);
            }
        }

        Ok(base_offset)
    }

    fn fetch_records(
        &self,
        topic_id: i32,
        partition_id: i32,
        fetch_offset: i64,
        max_bytes: i32,
    ) -> Result<Vec<FetchedMessage>> {
        // External-primary topics suppress local reads so consumers cut
        // over to the external broker. The data is still stored locally (for
        // durability / replay) — it is just not served from here.
        if self.suppress_external_primary_reads(topic_id) {
            return Ok(Vec::new());
        }
        self.inner
            .fetch_records(topic_id, partition_id, fetch_offset, max_bytes)
    }

    fn fetch_records_with_isolation(
        &self,
        topic_id: i32,
        partition_id: i32,
        fetch_offset: i64,
        max_bytes: i32,
        whole_first_record: bool,
        isolation_level: IsolationLevel,
    ) -> Result<FetchedRecords> {
        // External-primary read suppression (see fetch_records).
        if self.suppress_external_primary_reads(topic_id) {
            return Ok(FetchedRecords::default());
        }
        self.inner.fetch_records_with_isolation(
            topic_id,
            partition_id,
            fetch_offset,
            max_bytes,
            whole_first_record,
            isolation_level,
        )
    }

    fn get_high_watermark(&self, topic_id: i32, partition_id: i32) -> Result<i64> {
        // Report an empty partition for external-primary topics so a
        // consumer pointed at pg_kafka sees nothing to read and uses the
        // external broker instead.
        if self.suppress_external_primary_reads(topic_id) {
            return Ok(0);
        }
        self.inner.get_high_watermark(topic_id, partition_id)
    }

    fn get_earliest_offset(&self, topic_id: i32, partition_id: i32) -> Result<i64> {
        if self.suppress_external_primary_reads(topic_id) {
            return Ok(0);
        }
        self.inner.get_earliest_offset(topic_id, partition_id)
    }

    fn get_log_start_offset(&self, topic_id: i32, partition_id: i32) -> Result<i64> {
        if self.suppress_external_primary_reads(topic_id) {
            return Ok(0);
        }
        self.inner.get_log_start_offset(topic_id, partition_id)
    }

    fn get_last_stable_offset(&self, topic_id: i32, partition_id: i32) -> Result<i64> {
        if self.suppress_external_primary_reads(topic_id) {
            return Ok(0);
        }
        self.inner.get_last_stable_offset(topic_id, partition_id)
    }

    fn get_partition_bounds(
        &self,
        topic_id: i32,
        partition_id: i32,
        isolation_level: IsolationLevel,
    ) -> Result<crate::kafka::storage::PartitionBounds> {
        // The same suppression as the single-value bound methods above.
        if self.suppress_external_primary_reads(topic_id) {
            return Ok(crate::kafka::storage::PartitionBounds::default());
        }
        self.inner
            .get_partition_bounds(topic_id, partition_id, isolation_level)
    }

    fn get_offset_for_timestamp(
        &self,
        topic_id: i32,
        partition_id: i32,
        timestamp_ms: i64,
    ) -> Result<Option<(i64, i64)>> {
        if self.suppress_external_primary_reads(topic_id) {
            return Ok(None);
        }
        self.inner
            .get_offset_for_timestamp(topic_id, partition_id, timestamp_ms)
    }

    fn delete_records_before(
        &self,
        topic_id: i32,
        partition_id: i32,
        before_offset: i64,
    ) -> Result<DeletedRecords> {
        self.inner
            .delete_records_before(topic_id, partition_id, before_offset)
    }
}

// Transactions: a transaction's records are enqueued for forwarding when it commits.
impl<S: KafkaStore, D: ShadowDb> TransactionStore for ShadowStore<S, D> {
    fn get_or_create_transactional_producer(
        &self,
        transactional_id: &str,
        transaction_timeout_ms: i32,
        client_id: Option<&str>,
    ) -> Result<(i64, i16)> {
        self.inner.get_or_create_transactional_producer(
            transactional_id,
            transaction_timeout_ms,
            client_id,
        )
    }

    fn begin_transaction(
        &self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
    ) -> Result<()> {
        self.inner
            .begin_transaction(transactional_id, producer_id, producer_epoch)
    }

    fn begin_or_continue_transaction(
        &self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
    ) -> Result<()> {
        self.inner
            .begin_or_continue_transaction(transactional_id, producer_id, producer_epoch)
    }

    fn validate_transaction(
        &self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
    ) -> Result<()> {
        self.inner
            .validate_transaction(transactional_id, producer_id, producer_epoch)
    }

    fn insert_transactional_records(
        &self,
        topic_id: i32,
        partition_id: i32,
        records: &[Record],
        producer_id: i64,
        producer_epoch: i16,
    ) -> Result<i64> {
        // Written locally only; commit_transaction enqueues the records for
        // forwarding (an aborted transaction's never are), finding them in
        // kafka.messages, so nothing is kept here per record.
        self.inner.insert_transactional_records(
            topic_id,
            partition_id,
            records,
            producer_id,
            producer_epoch,
        )
    }

    fn store_txn_pending_offset(
        &self,
        transactional_id: &str,
        group_id: &str,
        topic_id: i32,
        partition_id: i32,
        offset: i64,
        metadata: Option<&str>,
    ) -> Result<()> {
        self.inner.store_txn_pending_offset(
            transactional_id,
            group_id,
            topic_id,
            partition_id,
            offset,
            metadata,
        )
    }

    fn commit_transaction(
        &self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
    ) -> Result<()> {
        // 1. Enqueue the records about to be committed, routed by the topics'
        // configuration now. Only while shadow mode is on and this node is primary,
        // the gate a plain produce applies: records committed while forwarding is
        // off are not queued (kafka.replay_shadow_messages forwards them later).
        // A failure fails the EndTxn, whose request then rolls back whole, so the
        // client's retry commits and enqueues again rather than committing records
        // that are never forwarded.
        if self.is_enabled() && self.is_primary() {
            self.enqueue_committed_txn_outbox(producer_id, producer_epoch)?;
        }

        // 2. Commit the inner transaction, whatever was enqueued: the
        // kafka.transactions state row must transition to committed and any
        // pending consumer offsets (TxnOffsetCommit) must be applied, or the
        // transaction lingers as Ongoing until the timeout sweeper force-aborts it.
        // The outbox rows written above are claimed only once this commits.
        self.inner
            .commit_transaction(transactional_id, producer_id, producer_epoch)
    }

    fn abort_transaction(
        &self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
    ) -> Result<()> {
        // Nothing was enqueued for an open transaction, so nothing is undone here.
        self.inner
            .abort_transaction(transactional_id, producer_id, producer_epoch)
    }

    fn get_transaction_state(&self, transactional_id: &str) -> Result<Option<TransactionState>> {
        self.inner.get_transaction_state(transactional_id)
    }

    fn transaction_partitions(&self, transactional_id: &str) -> Result<TxnPartitions> {
        self.inner.transaction_partitions(transactional_id)
    }
}

impl<S: KafkaStore, D: ShadowDb> MaintenanceStore for ShadowStore<S, D> {
    delegate_maintenance_store!(MaintenanceStore, inner);
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod outbox_tests;
