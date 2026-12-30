//! The sweep's prunes against keys of the maximum length. A transactional id from a client
//! of this build is at most 1,024 bytes (`storage::stored_ids`), but rows an earlier build
//! stored hold ids of up to 32,767 bytes, and the terminal-transaction prune handles a
//! batch of up to 10,000 transactions in one statement on the DB thread.

use super::sweep_budget::pass_budget;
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
/// Ids of this length one statement of the prune takes: its batch stops once the ids
/// before a candidate total 1 MiB (`TERMINAL_TXN_ID_BYTES_PER_BATCH`), so 33 of them.
const LONG_IDS_PER_BATCH: i64 = 33;
/// What one sweep may take: the 1.5 s pass budget, one more statement per step (a batch
/// of 33 of these ids) and room for a loaded host. On dcf034f one sweep took 5 to 14 s,
/// in one statement.
const LONG_ID_SWEEP_LIMIT: Duration = Duration::from_secs(4);
/// What pruning all of them may take, over as many sweeps as that needs, as a multiple of
/// what the first statements took (the control, measured in the same run at pass budget
/// 0) times the statements needed: a progress bound, linear in the ids' bytes (about 330
/// MB of them as compared). On PG18 the drain took 44 to 52 s in 28 to 33 sweeps on one
/// host and 20 to 27 s in 14 to 18 on a faster one: an absolute limit held on one and
/// not the other. The per-sweep limit above is what keeps the DB thread free.
const LONG_ID_PRUNE_FACTOR: u32 = 3;
/// Added to that bound: the sweeps' own overhead and scheduling noise.
const LONG_ID_PRUNE_SLACK: Duration = Duration::from_secs(15);
/// Open transactions with a kafka.txn_partitions row each, ids of the same length as the
/// terminal ones': a child table of a page, which the planner may scan instead of
/// probing its index, every row compared in full (ids of one length differ only at
/// their end).
const OPEN_LONG_ID_TXNS: i64 = 15;
/// Growth of the sweeping backend's peak resident memory the sweeps may cause. The
/// prune's own state is a batch's ids, at most 1 MiB, in a few copies (about +35 MB here);
/// on dcf034f it copied 10,000 of these ids into seven arrays and hashed set operations:
/// 1.6 to 2 GB.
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
/// Asserts: 10,000 Empty transactions idle for 30 years with 32,7xx-byte ids, beside 15
/// open ones with ids of the same length and a kafka.txn_partitions row each; on-demand
/// sweeps (the worker's held off by the maintenance lock) prune every terminal one, each
/// sweep within 4 s and all within three times (plus 15 s) what the faster of the first two
/// statements took, times the batches needed (the control, same run), and the sweeping
/// backend's peak resident memory grows by less than 256 MB (where the server's /proc is
/// readable). Each of the two control statements (a sweep at pass budget 0, one statement
/// of the prune) prunes at least one and at most 33 of them, the batch the 1 MiB id byte
/// cap allows, and takes less than 4 s too: without the cap the first took all 10,000,
/// which only the memory check caught (the time limit applied to the later sweeps).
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
    let topic: i32 = db
        .query_one(
            "INSERT INTO kafka.topics (name, partitions) VALUES ($1, 1) RETURNING id",
            &[&prefix],
        )
        .await
        .map_err(boxed)?
        .get(0);
    let result = long_id_prune_of(db, sweeper, &prefix, topic).await;
    // Our rows go whatever happened (the transactions' cascade takes their partitions).
    db.execute(
        "DELETE FROM kafka.transactions WHERE starts_with(transactional_id, $1)",
        &[&prefix],
    )
    .await
    .map_err(boxed)?;
    db.execute(
        "DELETE FROM kafka.producer_ids WHERE starts_with(client_id, $1)",
        &[&prefix],
    )
    .await
    .map_err(boxed)?;
    db.execute("DELETE FROM kafka.topics WHERE id = $1", &[&topic])
        .await
        .map_err(boxed)?;
    // Remove the dead index entries of the 32 KB ids now: too few rows for autovacuum,
    // they stay in kafka.transactions_pkey and kafka.txn_partitions_pkey, and every
    // later descent through them (each RI cascade of a pruned transaction) compares
    // against those keys, decompressing them: the next test's prune ran 2.25 s a pass
    // instead of 1.57 s, and later runs on the same cluster were slowed too.
    db.batch_execute(
        "VACUUM (INDEX_CLEANUP ON) kafka.transactions, kafka.txn_partitions, \
         kafka.producer_ids",
    )
    .await
    .map_err(boxed)?;
    result
}

/// One sweep on `sweeper` (global retention off, aborted grace 1 h); returns the terminal
/// transactions it reports it deleted.
async fn terminal_pruned(sweeper: &Client) -> SendResult<i64> {
    sweeper
        .query(
            "SELECT category, deleted FROM pg_kafka_run_retention_sweep(0, 3600)",
            &[],
        )
        .await
        .map_err(boxed)?
        .iter()
        .find(|r| r.get::<_, &str>(0) == "terminal_transactions")
        .map(|r| r.get::<_, i64>(1))
        .ok_or_else(|| "the sweep reported no terminal_transactions row".into())
}

async fn long_id_prune_of(
    db: &Client,
    sweeper: &Client,
    prefix: &str,
    topic: i32,
) -> SendResult<()> {
    // Terminal transactions past the prune window that other tests or runs left would
    // share the control statements' batches (and their count): prune them first.
    let mut drained = false;
    for _ in 0..50 {
        if terminal_pruned(sweeper).await? == 0 {
            drained = true;
            break;
        }
    }
    if !drained {
        return Err("terminal transactions still pruned after 50 sweeps".into());
    }
    db.execute(
        "WITH p AS (
             INSERT INTO kafka.producer_ids (producer_id, client_id, created_at, last_active_at)
             SELECT base.id - g, $1 || CASE WHEN g <= $4 THEN '-open' ELSE '' END, now(),
                    now()
             FROM generate_series(1, $2::bigint + $4) AS g,
                  -- Negative ids, never issued by the sequence (see the producer prune
                  -- test), all of one length; active, so the producer prune leaves them
                  -- alone.
                  (SELECT -(floor(random() * 1000000)::bigint + 1) * 1000000 AS id) AS base
             RETURNING producer_id, client_id <> $1 AS open),
         t AS (
             INSERT INTO kafka.transactions (transactional_id, producer_id, producer_epoch,
                                             state, timeout_ms, started_at, last_updated_at)
             SELECT $1 || repeat('a', $3) || p.producer_id, p.producer_id, 0,
                    CASE WHEN p.open THEN 'Ongoing' ELSE 'Empty' END, 3600000,
                    CASE WHEN p.open THEN now() END,
                    CASE WHEN p.open THEN now() ELSE now() - INTERVAL '30 years' END
             FROM p
             RETURNING transactional_id, state)
         INSERT INTO kafka.txn_partitions (transactional_id, topic_id, partition_id)
         SELECT t.transactional_id, $5, 0 FROM t WHERE t.state = 'Ongoing'",
        &[
            &prefix,
            &LONG_ID_TXNS,
            &LONG_ID_BYTES,
            &OPEN_LONG_ID_TXNS,
            &topic,
        ],
    )
    .await
    .map_err(boxed)?;
    println!(
        "Step 1: {LONG_ID_TXNS} Empty transactions idle 30 years and {OPEN_LONG_ID_TXNS} \
         open ones with a partition each, ids of ~32 KB and one length"
    );

    let pid = backend_pid(sweeper).await?;
    let before = peak_rss_kb(db, pid).await?;
    let left_sql = "SELECT count(*) FROM kafka.transactions
         WHERE starts_with(transactional_id, $1) AND state <> 'Ongoing'";
    let count_left = || async move {
        db.query_one(left_sql, &[&prefix])
            .await
            .map(|r| r.get::<_, i64>(0))
            .map_err(boxed)
    };
    // Control: one statement (a batch of 33 ids) per sweep at pass budget 0, the faster
    // of two (the first reads the rows cold). Each is also checked: what it pruned (no
    // more than one batch of these ids, as the sweep itself reports it: what this
    // statement deleted, whatever else ran between the counts) and what it took (the
    // per-sweep limit).
    let one_turn = pass_budget(db, "0").await?;
    let mut control = Duration::MAX;
    let mut slowest = Duration::ZERO;
    let mut most_in_one = 0;
    let mut fewest_of_ours = i64::MAX;
    let mut left = count_left().await?;
    let controls = async {
        for _ in 0..2 {
            let t = Instant::now();
            let pruned = terminal_pruned(sweeper).await?;
            let took = t.elapsed();
            control = control.min(took);
            slowest = slowest.max(took);
            most_in_one = most_in_one.max(pruned);
            let now = count_left().await?;
            fewest_of_ours = fewest_of_ours.min(left - now);
            left = now;
        }
        SendResult::Ok(())
    }
    .await;
    one_turn.restore().await?;
    controls?;
    println!(
        "   the two control statements pruned at most {most_in_one} each (one batch: \
         {LONG_IDS_PER_BATCH}), at least {fewest_of_ours} of ours; the slower took \
         {slowest:?}"
    );
    // The byte cap, by what one statement did rather than what it cost: without it the
    // first statement takes all 10,000 (1.3 GB and seconds, which the memory and time
    // checks below see only where /proc is readable and the host is slow enough).
    if most_in_one > LONG_IDS_PER_BATCH || fewest_of_ours == 0 {
        return Err(format!(
            "one statement of the prune at pass budget 0 pruned {most_in_one} transactions \
             (at least {fewest_of_ours} with ~32 KB ids): its batch is {LONG_IDS_PER_BATCH} \
             of them under the 1 MiB id byte cap, and at least one"
        )
        .into());
    }
    let batches = u32::try_from(left / LONG_IDS_PER_BATCH + 1).map_err(boxed)?;
    let prune_limit = control * batches * LONG_ID_PRUNE_FACTOR + LONG_ID_PRUNE_SLACK;
    println!(
        "   one statement took {control:?} (the faster of two); {left} left, {batches} \
         batches: limit {prune_limit:?}"
    );

    let started = Instant::now();
    let mut sweeps = 0;
    while left > 0 && started.elapsed() < prune_limit {
        let t = Instant::now();
        sweeper
            .query("SELECT * FROM pg_kafka_run_retention_sweep(0, 3600)", &[])
            .await
            .map_err(boxed)?;
        slowest = slowest.max(t.elapsed());
        sweeps += 1;
        left = count_left().await?;
    }
    let took = started.elapsed();
    let after = peak_rss_kb(db, pid).await?;
    println!(
        "Step 2: {sweeps} sweep(s) took {took:?} (slowest {slowest:?}), {left} of ours left; \
         peak RSS {before:?} -> {after:?} kB"
    );
    if left != 0 {
        return Err(format!(
            "{left} long-id transactions left after {sweeps} sweeps and {took:?} (limit \
             {prune_limit:?}: {LONG_ID_PRUNE_FACTOR} times {batches} batches at the control's \
             {control:?}, plus {LONG_ID_PRUNE_SLACK:?})"
        )
        .into());
    }
    if slowest >= LONG_ID_SWEEP_LIMIT {
        return Err(format!(
            "a sweep pruning the long-id transactions took {slowest:?} \
             (limit {LONG_ID_SWEEP_LIMIT:?})"
        )
        .into());
    }
    match (before, after) {
        (Some(b), Some(a)) if a - b >= LONG_ID_SWEEP_MAX_GROWTH_KB => {
            return Err(format!(
                "the sweeps grew their backend's peak RSS by {} kB \
                 (limit {LONG_ID_SWEEP_MAX_GROWTH_KB} kB)",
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
