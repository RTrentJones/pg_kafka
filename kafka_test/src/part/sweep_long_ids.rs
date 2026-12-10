//! The sweep's prunes against client-chosen keys of the maximum length: a transactional
//! id may be up to 32,767 bytes, and the terminal-transaction prune handles a batch of
//! up to 10,000 of them in one statement on the DB thread.

use super::sweep_races::{backend_pid, release, sweeper_session};
use crate::common::TestResult;
use crate::worker::{boxed, into_test_result, session, unique, SendResult};
use std::time::{Duration, Instant};
use tokio_postgres::Client;

/// Terminal transactions seeded: one full prune batch (`RETENTION_DELETE_BATCH`).
const LONG_ID_TXNS: i64 = 10_000;
/// Bytes of each id before its suffix: near the protocol's 32,767-byte string cap, and
/// compressible, so each row stores small but every copy of the id is 32 KB.
const LONG_ID_BYTES: i32 = 32_700;
/// What the sweep that prunes them may take. Reading the 10,000 rows, probing three
/// child primary keys for each and deleting them (with the cascade's own three probes
/// per row, most of the cost) takes about 2 s; on dcf034f the statement took 5 to 14 s.
/// The memory bound below is the sharper check; this one leaves room for a loaded host.
const LONG_ID_SWEEP_LIMIT: Duration = Duration::from_secs(6);
/// Growth of the sweeping backend's peak resident memory the sweep may cause. The
/// prune's own state is a few MB (the candidates' stored ids and row addresses); on
/// dcf034f it copied every id into seven arrays and hashed set operations: 1.6 to 2 GB.
const LONG_ID_SWEEP_MAX_GROWTH_KB: i64 = 256 * 1024;

/// The peak resident set (VmHWM, kB) of backend `pid`, read by the server from /proc
/// (Linux only; None elsewhere).
async fn peak_rss_kb(db: &Client, pid: i32) -> SendResult<Option<i64>> {
    let status: Option<String> = db
        .query_one(
            "SELECT CASE WHEN pg_stat_file($1, true) IS NULL THEN NULL
                         ELSE pg_read_file($1) END",
            &[&format!("/proc/{pid}/status")],
        )
        .await
        .map_err(boxed)?
        .get(0);
    Ok(status.and_then(|s| {
        s.lines()
            .find_map(|l| l.strip_prefix("VmHWM:"))
            .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
    }))
}

/// The terminal-transaction prune put every candidate's transactional id into an array
/// once for each child table's lock and once for its plain read, and compared the ids
/// (and child keys carrying them) with hashed set operations: memory and time scaled
/// with the ids' length, not just their number. With 10,000 terminal transactions whose
/// ids are 32 KB (compressible, so they store small), one statement took 1.6-2 GB and 5
/// to 14 s on the DB thread.
///
/// Asserts: 10,000 Empty transactions idle for 30 years with 32,7xx-byte ids; one
/// on-demand sweep (the worker's held off by the maintenance lock) prunes all of them
/// within 6 s, and the sweeping backend's peak resident memory grows by less than
/// 256 MB (where the server's /proc is readable).
pub async fn test_sweep_terminal_prune_does_not_scale_with_id_length() -> TestResult {
    into_test_result(long_id_prune().await)
}

async fn long_id_prune() -> SendResult<()> {
    println!("=== Test: the terminal-transaction prune does not scale with id length ===\n");
    let db = session().await?;
    let sweeper = sweeper_session().await?;
    let result = long_id_prune_with(&db, &sweeper).await;
    release(&sweeper).await?;
    result
}

async fn long_id_prune_with(db: &Client, sweeper: &Client) -> SendResult<()> {
    let prefix = unique("longid");
    db.execute(
        "WITH p AS (
             INSERT INTO kafka.producer_ids (producer_id, client_id, created_at, last_active_at)
             SELECT base.id - g, $1, now(), now()
             FROM generate_series(1, $2::bigint) AS g,
                  -- Negative ids, never issued by the sequence (see the producer prune
                  -- test); active, so the producer prune leaves them alone.
                  (SELECT -(floor(random() * 1000000)::bigint + 1) * 1000000 AS id) AS base
             RETURNING producer_id)
         INSERT INTO kafka.transactions (transactional_id, producer_id, producer_epoch, state,
                                         last_updated_at)
         SELECT $1 || repeat('a', $3) || p.producer_id, p.producer_id, 0, 'Empty',
                now() - INTERVAL '30 years'
         FROM p",
        &[&prefix, &LONG_ID_TXNS, &LONG_ID_BYTES],
    )
    .await
    .map_err(boxed)?;
    println!("Step 1: {LONG_ID_TXNS} Empty transactions idle 30 years, ids of ~32 KB");

    let pid = backend_pid(sweeper).await?;
    let before = peak_rss_kb(db, pid).await?;
    let t = Instant::now();
    let pruned: i64 = sweeper
        .query_one(
            "SELECT deleted FROM pg_kafka_run_retention_sweep(0, 3600)
             WHERE category = 'terminal_transactions'",
            &[],
        )
        .await
        .map_err(boxed)?
        .get(0);
    let took = t.elapsed();
    let after = peak_rss_kb(db, pid).await?;
    let left: i64 = db
        .query_one(
            "SELECT count(*) FROM kafka.transactions WHERE starts_with(transactional_id, $1)",
            &[&prefix],
        )
        .await
        .map_err(boxed)?
        .get(0);
    println!(
        "Step 2: the sweep took {took:?}, pruned {pruned} terminal transactions, {left} of \
         ours left; peak RSS {before:?} -> {after:?} kB"
    );
    // Our rows go whatever happens next.
    db.execute(
        "DELETE FROM kafka.transactions WHERE starts_with(transactional_id, $1)",
        &[&prefix],
    )
    .await
    .map_err(boxed)?;
    db.execute(
        "DELETE FROM kafka.producer_ids WHERE client_id = $1",
        &[&prefix],
    )
    .await
    .map_err(boxed)?;

    if left != 0 {
        return Err(format!("{left} of the long-id transactions were not pruned").into());
    }
    if took >= LONG_ID_SWEEP_LIMIT {
        return Err(format!(
            "the sweep pruning {LONG_ID_TXNS} long-id transactions took {took:?} \
             (limit {LONG_ID_SWEEP_LIMIT:?})"
        )
        .into());
    }
    match (before, after) {
        (Some(b), Some(a)) if a - b >= LONG_ID_SWEEP_MAX_GROWTH_KB => {
            return Err(format!(
                "the sweep grew its backend's peak RSS by {} kB (limit {LONG_ID_SWEEP_MAX_GROWTH_KB} kB)",
                a - b
            )
            .into());
        }
        (Some(_), Some(_)) => {}
        _ => println!("   (the server's /proc is not readable: memory not checked)"),
    }
    println!("✅ the prune stayed bounded with 32 KB ids");
    Ok(())
}
