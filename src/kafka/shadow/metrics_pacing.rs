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
//! that did not get its locks is tried again after [`COUNTS_RETRY_PAUSE`]; the counts
//! wait in memory. Whatever is held, the DB thread spends at most about a millisecond a
//! second on it.
//!
//! The rows of deleted topics are removed by a sweep ([`OrphanSweep`]): the table has no
//! foreign key to `kafka.topics`, and DeleteTopics does not delete them itself (it would
//! wait for a held row on the DB thread, inside a client request).

use std::time::{Duration, Instant};

/// How long the counts stay in memory after a write that failed (its lock wait ran out,
/// or any other error) before the next attempt.
pub const COUNTS_RETRY_PAUSE: Duration = Duration::from_secs(1);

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

    /// A write failed at `now`. Returns whether to log it: the first failure, then the
    /// 2nd, 4th, 8th... in a row.
    pub fn failed(&mut self, now: Instant) -> bool {
        self.failures = self.failures.saturating_add(1);
        self.until = Some(now + COUNTS_RETRY_PAUSE);
        self.failures.is_power_of_two()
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
