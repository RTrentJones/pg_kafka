//! Past leaves of kafka.messages a test makes for itself, and keeping the worker's
//! retention sweep off them while it does.
//!
//! The worker sweeps every 60 s. A pass that lands while a test sets up its leaves can
//! drop an empty past leaf before the test fills it (or a filled one the test meant its
//! own sweep to drop), probe the leaves first, or hold kafka.messages ACCESS EXCLUSIVE
//! for a drop that waits 2 s on a leaf the test holds, during which the test's own DDL
//! gives up its lock wait. A test that makes past leaves therefore takes a
//! [`MaintenanceHold`] first: the worker's pass only tries the maintenance advisory lock
//! and skips while a session holds it, and an on-demand sweep,
//! `kafka.drop_message_partition` or partition maintenance in the holding session
//! re-enters it. Release it before the test runs one of those in another session: an
//! on-demand sweep (`pg_kafka_run_retention_sweep`) queues for the lock until it is
//! released, while `kafka.drop_message_partition` and `kafka.ensure_message_partitions`
//! (`pg_kafka_run_partition_maintenance`) only poll for it, for the session's
//! `lock_timeout` (2 s when that is 0), and then give up: the drop returns
//! `dropped = false`, the maintenance pass skips with a WARNING.

use super::MAINTENANCE_LOCK_KEY;
use crate::worker::{boxed, SendResult};
use std::time::{Duration, Instant};
use tokio_postgres::Client;

/// The maintenance advisory lock, held at session level by the session it was taken in
/// until [`release`](MaintenanceHold::release)d or that session ends (so an early return
/// through `?` cannot leave it held once the test's session is dropped).
pub(crate) struct MaintenanceHold {
    held: bool,
}

impl MaintenanceHold {
    /// Take the lock in `db`'s session. Waits for a pass in progress (the worker's or
    /// an on-demand one) to commit, so none overlaps what follows.
    pub(crate) async fn take(db: &Client) -> SendResult<Self> {
        db.execute("SELECT pg_advisory_lock($1)", &[&MAINTENANCE_LOCK_KEY])
            .await
            .map_err(boxed)?;
        Ok(Self { held: true })
    }

    /// Release the lock in `db`, the session that took it; a no-op once released.
    pub(crate) async fn release(&mut self, db: &Client) -> SendResult<()> {
        if self.held {
            db.execute("SELECT pg_advisory_unlock($1)", &[&MAINTENANCE_LOCK_KEY])
                .await
                .map_err(boxed)?;
            self.held = false;
        }
        Ok(())
    }
}

/// Create the leaf of `[base + start_hours, base + start_hours + width_hours)` (`base` a
/// timestamptz literal) and return its name. Taking `_hold` makes the caller hold the
/// worker's sweep off the leaf until the test has filled or used it.
///
/// `kafka.create_message_partition` returns 0, creating nothing, when it cannot take its
/// table locks within 2 s (it warns and leaves the leaf to the next maintenance pass):
/// a worker transaction or an on-demand sweep of another session that holds
/// kafka.messages that long. The leaf is then asked for again, for up to a minute.
pub(crate) async fn past_leaf(
    db: &Client,
    _hold: &MaintenanceHold,
    base: &str,
    start_hours: i32,
    width_hours: i32,
) -> SendResult<String> {
    let started = Instant::now();
    loop {
        db.query_one(
            "SELECT kafka.create_message_partition(lo, lo + $3::int * INTERVAL '1 hour')
             FROM (SELECT $1::text::timestamptz + $2::int * INTERVAL '1 hour') AS b(lo)",
            &[&base, &start_hours, &width_hours],
        )
        .await
        .map_err(boxed)?;
        let leaf = db
            .query_opt(
                "SELECT partition_oid::regclass::text FROM kafka.message_partitions()
                 WHERE lower_bound = $1::text::timestamptz + $2::int * INTERVAL '1 hour'
                   AND upper_bound = $1::text::timestamptz + ($2::int + $3::int) * INTERVAL '1 hour'",
                &[&base, &start_hours, &width_hours],
            )
            .await
            .map_err(boxed)?;
        if let Some(row) = leaf {
            return Ok(row.get(0));
        }
        if started.elapsed() > Duration::from_secs(60) {
            return Err(format!(
                "the leaf of {width_hours} hour(s) at {start_hours} hours after {base} was \
                 not created within 60 s (kafka.create_message_partition kept giving up its \
                 lock wait)"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The one-hour leaf starting `hour` hours after 2000-01-01 (a year no other test's
/// leaves use, so these are the oldest leaves but for the ones of 1987 to 1999 some
/// tests make): [`past_leaf`].
pub(super) async fn hour_leaf(
    db: &Client,
    hold: &MaintenanceHold,
    hour: i32,
) -> SendResult<String> {
    past_leaf(db, hold, "2000-01-01 00:00+00", hour, 1).await
}
