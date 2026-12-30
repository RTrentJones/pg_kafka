// Copyright (c) 2026 Robert Trent Jones.
// This file is part of the "Shadow Mode" feature of pg_kafka.
//
// Use of this source code for production purposes is governed by the
// Commercial License found in the LICENSE file in this directory.
// Development and evaluation use is permitted.
//
// GitHub Sponsors: https://github.com/sponsors/RTrentJones

//! When the worker writes `kafka.shadow_metrics`, and when it tries again.
//!
//! The table is the one thing the outbox tick touches that an operator may lock for as
//! long as they like without stopping anything that matters: its rows are counters.
//! So its statements run last in the tick, each in a subtransaction of its own under a
//! 1 ms `lock_timeout`, and how they end never changes when the next tick runs. A write
//! that did not get its locks, or found every row it was to update held, is tried again
//! after [`COUNTS_RETRY_PAUSE`]; the counts wait in memory. A row a write found held is
//! left out of the writes for that pause ([`HeldRows`]), however often the other
//! partitions' counts are written meanwhile. Whatever is held, the DB thread spends on
//! it at most a lock wait of about a millisecond a second, or a probe of each held row
//! a second (about 7 µs a row).
//!
//! One write covers at most [`COUNTS_WRITE_CHUNK`] partitions ([`next_counts_chunk`]),
//! so its cost stays bounded however many partitions have counts: after a long hold
//! over many partitions, the counts kept meanwhile reach the table a chunk a tick, each
//! partition's whole, never part of them.
//!
//! The rows of deleted topics are removed by a sweep ([`OrphanSweep`]): the table has no
//! foreign key to `kafka.topics`, and DeleteTopics does not delete them itself (it would
//! wait for a held row on the DB thread, inside a client request).

use std::collections::HashMap;
use std::time::{Duration, Instant};

/// How long the counts stay in memory after a write that failed (its lock wait ran out,
/// or any other error), or that found every row it was to update held, before the next
/// attempt.
pub const COUNTS_RETRY_PAUSE: Duration = Duration::from_secs(1);

/// Failed writes of the same chunk in a row after which the next write starts after it
/// (its counts stay in memory, and it comes round again in its turn): a partition whose
/// counts make the statement fail does not stop the others' being written.
pub const COUNTS_FAILURES_BEFORE_SKIP: u32 = 3;

/// Most partitions one write of the counts covers (one statement each for the update
/// and the insert of missing rows), and so one outbox tick. A write costs about 10 to
/// 15 µs a partition (a primary-key probe, a lock and an update): a catch-up after a
/// hold over 100 000 partitions was one statement of over a second on the DB thread; in
/// chunks it is about 13 ms a tick (on the test host). It equals the default outbox batch (`pg_kafka.shadow_batch_size`), so
/// a tick's acks usually fit in one write.
pub const COUNTS_WRITE_CHUNK: usize = 1_000;

/// The partitions the next write of the counts covers.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct CountsChunk {
    /// At most [`COUNTS_WRITE_CHUNK`] partitions, in key order (two writes never lock
    /// the same rows in another order).
    pub keys: Vec<(i32, i32)>,
    /// Where the chunk ended in the rotation: the next one starts after it.
    pub last: Option<(i32, i32)>,
}

/// Choose at most `max` of the partitions with counts (`keys`, distinct) for the next
/// write: the first in key order after `after` (where the last write ended), wrapping
/// round to the lowest keys. Every partition is reached within `keys / max` writes,
/// however often the others get new counts. Cost: one pass over `keys` and a
/// selection, no sort of them all.
pub fn next_counts_chunk(
    keys: impl IntoIterator<Item = (i32, i32)>,
    after: Option<(i32, i32)>,
    max: usize,
) -> CountsChunk {
    let mut ahead: Vec<(i32, i32)> = Vec::new();
    let mut behind: Vec<(i32, i32)> = Vec::new();
    for key in keys {
        if after.is_none_or(|after| key > after) {
            ahead.push(key);
        } else {
            behind.push(key);
        }
    }
    keep_lowest(&mut ahead, max);
    keep_lowest(&mut behind, max - ahead.len());
    let last = behind.iter().max().or_else(|| ahead.iter().max()).copied();
    ahead.append(&mut behind);
    ahead.sort_unstable();
    CountsChunk { keys: ahead, last }
}

/// Keep the `n` lowest of `keys`, in no particular order.
fn keep_lowest(keys: &mut Vec<(i32, i32)>, n: usize) {
    if keys.len() > n {
        if n > 0 {
            keys.select_nth_unstable(n - 1);
        }
        keys.truncate(n);
    }
}

/// The partitions whose `kafka.shadow_metrics` row a write found held by another
/// transaction (`FOR UPDATE SKIP LOCKED` skipped it), and until when the writes leave
/// them out: each held row is probed about once a [`COUNTS_RETRY_PAUSE`], however
/// many ticks write the other partitions' counts meanwhile. Their counts wait in memory.
#[derive(Debug, Default)]
pub struct HeldRows {
    until: HashMap<(i32, i32), Instant>,
}

impl HeldRows {
    /// Forget the pauses that are over at `now`. Cost: one pass over the paused
    /// partitions (at most those a second's writes found held).
    pub fn expire(&mut self, now: Instant) {
        self.until.retain(|_, until| *until > now);
    }

    /// Whether the writes leave `key` out (as of the last [`expire`](Self::expire)).
    pub fn paused(&self, key: (i32, i32)) -> bool {
        self.until.contains_key(&key)
    }

    /// A write at `now` found the rows of `keys` held.
    pub fn held(&mut self, keys: impl IntoIterator<Item = (i32, i32)>, now: Instant) {
        let until = now + COUNTS_RETRY_PAUSE;
        self.until.extend(keys.into_iter().map(|key| (key, until)));
    }

    /// Whether no partition is paused.
    pub fn is_empty(&self) -> bool {
        self.until.is_empty()
    }

    /// Forget every pause (the schema was dropped: a re-created topic reuses its id).
    pub fn clear(&mut self) {
        self.until.clear();
    }
}

/// Least time between two orphan sweeps, and the wait before a sweep that left rows
/// (held by another transaction, or beyond its batch) runs again. A sweep reads the
/// whole table, so DeleteTopics requests in a row cost one read per interval.
pub const ORPHAN_SWEEP_SPACING: Duration = Duration::from_secs(5);

/// How often the table is swept without a DeleteTopics: topics deleted by SQL
/// (`DELETE FROM kafka.topics`) are found by this sweep only.
pub const ORPHAN_SWEEP_INTERVAL: Duration = Duration::from_secs(600);

/// Longest wait between sweeps that keep failing.
const ORPHAN_SWEEP_BACKOFF_MAX: Duration = Duration::from_secs(300);

/// The pause of the counts write after a failure.
#[derive(Debug, Default)]
pub struct CountsPause {
    /// No write before this instant.
    until: Option<Instant>,
    /// Failed writes in a row.
    failures: u32,
}

impl CountsPause {
    /// Whether a write may run at `now`.
    pub fn due(&self, now: Instant) -> bool {
        self.until.is_none_or(|until| now >= until)
    }

    /// A write succeeded.
    pub fn succeeded(&mut self) {
        *self = Self::default();
    }

    /// A write ran at `now` but every row it was to update is held by another
    /// transaction: nothing to log, but the next write waits as after a failure (it
    /// would probe the same held rows every tick).
    pub fn all_held(&mut self, now: Instant) {
        *self = Self {
            until: Some(now + COUNTS_RETRY_PAUSE),
            failures: 0,
        };
    }

    /// A write failed at `now`. Returns whether to log it: the first failure, then the
    /// 2nd, 4th, 8th... in a row.
    pub fn failed(&mut self, now: Instant) -> bool {
        self.failures = self.failures.saturating_add(1);
        self.until = Some(now + COUNTS_RETRY_PAUSE);
        self.failures.is_power_of_two()
    }

    /// After a failed write: whether the next one starts after the chunk that failed
    /// (every [`COUNTS_FAILURES_BEFORE_SKIP`]th failure in a row). A failure that the
    /// chunk did not cause (a lock on the table) only moves the rotation along.
    pub fn skip_failed_chunk(&self) -> bool {
        self.failures > 0 && self.failures.is_multiple_of(COUNTS_FAILURES_BEFORE_SKIP)
    }
}

/// When the next sweep of orphaned `kafka.shadow_metrics` rows runs.
#[derive(Debug)]
pub struct OrphanSweep {
    /// The next sweep runs at or after this instant.
    due_at: Instant,
    /// When the last sweep ran (whatever its result).
    last: Option<Instant>,
    /// Failed sweeps in a row.
    failures: u32,
}

impl OrphanSweep {
    /// A schedule whose first sweep is due at `now`: rows orphaned before the worker
    /// started are found without waiting for an interval.
    pub fn new(now: Instant) -> Self {
        Self {
            due_at: now,
            last: None,
            failures: 0,
        }
    }

    /// Whether a sweep is due at `now`.
    pub fn due(&self, now: Instant) -> bool {
        now >= self.due_at
    }

    /// Topics were deleted at `now`: sweep as soon as the spacing allows. A sweep that
    /// is failing keeps its backoff.
    pub fn request(&mut self, now: Instant) {
        if self.failures > 0 {
            return;
        }
        let earliest = self.last.map_or(now, |last| last + ORPHAN_SWEEP_SPACING);
        self.due_at = self.due_at.min(earliest.max(now));
    }

    /// A sweep ran at `now` and committed; `more_left`: it left orphans behind.
    pub fn succeeded(&mut self, now: Instant, more_left: bool) {
        self.failures = 0;
        self.last = Some(now);
        self.due_at = now
            + if more_left {
                ORPHAN_SWEEP_SPACING
            } else {
                ORPHAN_SWEEP_INTERVAL
            };
    }

    /// A sweep failed at `now`: the next one comes after the spacing, doubled for each
    /// failure in a row up to [`ORPHAN_SWEEP_BACKOFF_MAX`]. Returns whether to log it
    /// (the first failure, then the 2nd, 4th, 8th... in a row).
    pub fn failed(&mut self, now: Instant) -> bool {
        self.failures = self.failures.saturating_add(1);
        self.last = Some(now);
        let wait = ORPHAN_SWEEP_SPACING
            .saturating_mul(1u32 << (self.failures - 1).min(10))
            .min(ORPHAN_SWEEP_BACKOFF_MAX);
        self.due_at = now + wait;
        self.failures.is_power_of_two()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A millisecond short of `d`.
    fn just_before(d: Duration) -> Duration {
        d.saturating_sub(Duration::from_millis(1))
    }

    #[test]
    fn a_failed_counts_write_pauses_one_interval_and_logs_sparsely() {
        let t0 = Instant::now();
        let mut pause = CountsPause::default();
        assert!(pause.due(t0));
        let logged: Vec<bool> = (0..8).map(|_| pause.failed(t0)).collect();
        assert_eq!(
            logged,
            [true, true, false, true, false, false, false, true],
            "logged at the 1st, 2nd, 4th and 8th failure"
        );
        // The pause does not grow: the holder's release is noticed within a second.
        assert!(!pause.due(t0 + just_before(COUNTS_RETRY_PAUSE)));
        assert!(pause.due(t0 + COUNTS_RETRY_PAUSE));
        pause.succeeded();
        assert!(pause.due(t0));
        assert!(
            pause.failed(t0),
            "a failure after a success is logged again"
        );
    }

    #[test]
    fn a_write_that_found_every_row_held_pauses_without_counting_a_failure() {
        let t0 = Instant::now();
        let mut pause = CountsPause::default();
        assert!(pause.failed(t0));
        pause.all_held(t0);
        assert!(!pause.due(t0 + just_before(COUNTS_RETRY_PAUSE)));
        assert!(pause.due(t0 + COUNTS_RETRY_PAUSE));
        assert!(
            pause.failed(t0),
            "a failure after a held write is the first of a run, and logged"
        );
    }

    #[test]
    fn every_third_failure_in_a_row_passes_the_chunk() {
        let t0 = Instant::now();
        let mut pause = CountsPause::default();
        assert!(!pause.skip_failed_chunk());
        let skips: Vec<bool> = (0..7)
            .map(|_| {
                pause.failed(t0);
                pause.skip_failed_chunk()
            })
            .collect();
        assert_eq!(skips, [false, false, true, false, false, true, false]);
        pause.succeeded();
        pause.failed(t0);
        assert!(
            !pause.skip_failed_chunk(),
            "a success starts the count again"
        );
        pause.all_held(t0);
        assert!(!pause.skip_failed_chunk());
    }

    #[test]
    fn a_held_row_is_left_out_for_one_pause() {
        let t0 = Instant::now();
        let mut held = HeldRows::default();
        assert!(held.is_empty());
        held.held([(1, 0), (1, 1)], t0);
        held.expire(t0 + just_before(COUNTS_RETRY_PAUSE));
        assert!(held.paused((1, 0)) && held.paused((1, 1)));
        assert!(!held.paused((1, 2)));
        // Found held again later: its own pause starts then.
        held.held([(1, 1)], t0 + Duration::from_millis(500));
        held.expire(t0 + COUNTS_RETRY_PAUSE);
        assert!(!held.paused((1, 0)), "over");
        assert!(held.paused((1, 1)));
        held.expire(t0 + Duration::from_millis(500) + COUNTS_RETRY_PAUSE);
        assert!(held.is_empty(), "nothing kept once every pause is over");
        held.held([(2, 0)], t0);
        held.clear();
        assert!(held.is_empty());
    }

    fn keys(n: i32) -> Vec<(i32, i32)> {
        (0..n).map(|i| (i / 10, i % 10)).collect()
    }

    #[test]
    fn a_chunk_is_the_next_keys_in_order_and_wraps_round() {
        // All of them when they fit, in key order.
        let mut shuffled = keys(25);
        shuffled.reverse();
        let chunk = next_counts_chunk(shuffled.clone(), None, 100);
        assert_eq!(chunk.keys, keys(25));
        // The first `max` from the start.
        let chunk = next_counts_chunk(shuffled.clone(), None, 10);
        assert_eq!(chunk.keys, keys(10));
        assert_eq!(chunk.last, Some((0, 9)));
        // The next ones after the last write's end.
        let chunk = next_counts_chunk(shuffled.clone(), chunk.last, 10);
        assert_eq!(chunk.keys, keys(20)[10..].to_vec());
        assert_eq!(chunk.last, Some((1, 9)));
        // Wrapping round: the five left, then the lowest five, in key order.
        let chunk = next_counts_chunk(shuffled.clone(), chunk.last, 10);
        let mut expected = keys(25)[20..].to_vec();
        expected.extend(keys(5));
        expected.sort_unstable();
        assert_eq!(chunk.keys, expected);
        assert_eq!(
            chunk.last,
            Some((0, 4)),
            "the rotation ended in the wrapped part"
        );
        // A cursor past every key starts from the lowest.
        let chunk = next_counts_chunk(shuffled, Some((99, 0)), 3);
        assert_eq!(chunk.keys, keys(3));
        assert_eq!(chunk.last, Some((0, 2)));
        assert_eq!(
            next_counts_chunk(Vec::new(), Some((1, 1)), 3),
            CountsChunk::default()
        );
    }

    #[test]
    fn every_partition_is_written_within_its_share_of_writes_however_busy_the_others() {
        // 10 000 partitions with counts; the lowest 1 000 get new counts before every
        // write (they never leave the set). Each partition is still written within
        // 10 000 / 1 000 + 1 writes, and none twice before all were reached once.
        let all = keys(10_000);
        let mut pending: std::collections::BTreeSet<(i32, i32)> = all.iter().copied().collect();
        let mut written: HashMap<(i32, i32), usize> = HashMap::new();
        let mut after = None;
        for write in 0..11 {
            pending.extend(all[..1_000].iter().copied());
            let chunk = next_counts_chunk(pending.iter().copied(), after, 1_000);
            assert!(chunk.keys.len() <= 1_000);
            assert!(chunk.keys.windows(2).all(|w| w[0] < w[1]), "in key order");
            for key in &chunk.keys {
                pending.remove(key);
                written.entry(*key).or_insert(write);
            }
            after = chunk.last;
        }
        assert_eq!(written.len(), all.len(), "every partition reached");
        assert!(written.values().all(|w| *w < 11));
    }

    #[test]
    fn the_first_orphan_sweep_is_due_at_once_and_then_every_interval() {
        let t0 = Instant::now();
        let mut sweep = OrphanSweep::new(t0);
        assert!(sweep.due(t0));
        sweep.succeeded(t0, false);
        assert!(!sweep.due(t0 + just_before(ORPHAN_SWEEP_INTERVAL)));
        assert!(sweep.due(t0 + ORPHAN_SWEEP_INTERVAL));
    }

    #[test]
    fn deleted_topics_bring_the_sweep_forward_but_not_closer_than_the_spacing() {
        let t0 = Instant::now();
        let mut sweep = OrphanSweep::new(t0);
        sweep.succeeded(t0, false);
        // A DeleteTopics right after a sweep: the next one waits for the spacing.
        let t1 = t0 + Duration::from_secs(1);
        sweep.request(t1);
        assert!(!sweep.due(t1));
        assert!(!sweep.due(t0 + just_before(ORPHAN_SWEEP_SPACING)));
        assert!(sweep.due(t0 + ORPHAN_SWEEP_SPACING));
        // More requests meanwhile change nothing.
        sweep.request(t0 + Duration::from_secs(2));
        assert!(!sweep.due(t0 + Duration::from_secs(3)));
        // Long after the last sweep, a request is due at once.
        let t2 = t0 + Duration::from_secs(60);
        sweep.succeeded(t0 + ORPHAN_SWEEP_SPACING, false);
        sweep.request(t2);
        assert!(sweep.due(t2));
        // A request never pushes a sweep that is already due further out.
        let mut fresh = OrphanSweep::new(t0);
        fresh.request(t2);
        assert!(fresh.due(t0));
    }

    #[test]
    fn a_sweep_that_left_rows_runs_again_after_the_spacing() {
        let t0 = Instant::now();
        let mut sweep = OrphanSweep::new(t0);
        sweep.succeeded(t0, true);
        assert!(!sweep.due(t0 + just_before(ORPHAN_SWEEP_SPACING)));
        assert!(sweep.due(t0 + ORPHAN_SWEEP_SPACING));
    }

    #[test]
    fn a_failing_sweep_backs_off_to_its_cap_and_ignores_requests() {
        let t0 = Instant::now();
        let mut sweep = OrphanSweep::new(t0);
        assert!(sweep.failed(t0));
        assert!(sweep.due(t0 + ORPHAN_SWEEP_SPACING));
        assert!(sweep.failed(t0));
        assert!(!sweep.due(t0 + ORPHAN_SWEEP_SPACING));
        assert!(sweep.due(t0 + ORPHAN_SWEEP_SPACING * 2));
        // A DeleteTopics does not cut the backoff short.
        sweep.request(t0 + Duration::from_secs(1));
        assert!(!sweep.due(t0 + ORPHAN_SWEEP_SPACING));
        for _ in 0..20 {
            sweep.failed(t0);
        }
        assert!(!sweep.due(t0 + just_before(ORPHAN_SWEEP_BACKOFF_MAX)));
        assert!(sweep.due(t0 + ORPHAN_SWEEP_BACKOFF_MAX));
        sweep.succeeded(t0, false);
        assert!(
            sweep.failed(t0),
            "a failure after a success is logged again"
        );
    }
}
