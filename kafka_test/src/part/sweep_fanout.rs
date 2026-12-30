//! The sweep's prunes against what hangs below the rows they delete, and against stale
//! planner statistics. A producer keeps a sequence row for every partition it wrote and
//! up to five cached batches under each; a terminal transaction keeps the partitions and
//! groups of its last transaction until its next one begins. Both are client-driven, so
//! a prune statement must be bounded in the child rows it reads, locks and deletes, not
//! only in its parents, and its plan must not depend on what the statistics say.

use super::sweep_budget::pass_budget;
use super::sweep_races::{release, sweeper_session};
use crate::common::TestResult;
use crate::wire::{read_frame, request_frame};
use crate::worker::{boxed, into_test_result, session, unique, SendResult};
use kafka_protocol::messages::metadata_request::MetadataRequest;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio_postgres::Client;

/// Rows of one table a prune statement may delete (`RETENTION_DELETE_BATCH`, which is
/// also `PRUNE_CHILD_ROWS_PER_BATCH`).
const STATEMENT_ROW_CAP: i64 = 10_000;
/// The sweep's default pass budget (`RETENTION_PASS_BUDGET`).
const PASS_BUDGET: Duration = Duration::from_millis(1500);
/// Idle producers seeded.
const FANOUT_PRODUCERS: i64 = 3_000;
/// Partitions each wrote in the control (a sequence row and a cached batch each): 30,000
/// rows a table, three statements' worth.
const SMALL_FANOUT: i32 = 10;
/// Partitions each wrote in the measured run: 450,000 rows a table.
const LARGE_FANOUT: i32 = 150;
/// How long the test waits for the worker's own sweep to reach the rows: two of its passes
/// (one every 60 s) and slack. One is not enough: the worker's prune resumes after the last
/// producer it examined, so when earlier tests left its cursor behind younger rows than the
/// test's (idle for 11 days, say, against 30 years), the first pass only walks to the end
/// and the second starts from the oldest (in a run of the whole category the first pass
/// pruned nothing of the test's rows, and the test failed after 100 s).
const WORKER_SWEEP_WAIT: Duration = Duration::from_secs(150);
/// Sweeps the drain may take: 450,000 rows a table at 10,000 a statement is 90
/// statements of two tables, several of which fit a pass.
const MAX_DRAIN_SWEEPS: usize = 120;

/// `(producers, sequence rows, cached batches)` left of the producers seeded under
/// `prefix`.
async fn producer_rows(db: &Client, prefix: &str) -> SendResult<(i64, i64, i64)> {
    let row = db
        .query_one(
            "WITH p AS (SELECT producer_id FROM kafka.producer_ids WHERE client_id = $1)
             SELECT (SELECT count(*) FROM p),
                    (SELECT count(*) FROM kafka.producer_sequences s
                     WHERE s.producer_id IN (SELECT producer_id FROM p)),
                    (SELECT count(*) FROM kafka.producer_batches b
                     WHERE b.producer_id IN (SELECT producer_id FROM p))",
            &[&prefix],
        )
        .await
        .map_err(boxed)?;
    Ok((row.get(0), row.get(1), row.get(2)))
}

/// `producers` producers idle for 30 years (client id `prefix`), each with a sequence
/// row and one cached batch on each of the `partitions` partitions of a new topic named
/// `prefix`, as a short-lived idempotent producer spreading keyed sends leaves them.
/// Returns the topic id. The tables are analyzed, so every run plans with fresh
/// statistics.
///
/// Seeded in a session of its own, with the sequence rows analyzed before the batches
/// arrive: the batches' foreign-key check is planned once per session, and planned
/// against an empty kafka.producer_sequences it read the whole table for every batch.
async fn seed_idle_producers(prefix: &str, producers: i64, partitions: i32) -> SendResult<i32> {
    let db = &session().await?;
    let topic: i32 = db
        .query_one(
            "INSERT INTO kafka.topics (name, partitions) VALUES ($1, $2) RETURNING id",
            &[&prefix, &partitions],
        )
        .await
        .map_err(boxed)?
        .get(0);
    db.execute(
        "INSERT INTO kafka.producer_ids (producer_id, client_id, created_at, last_active_at)
         SELECT base.id - g, $1, now() - INTERVAL '30 years', now() - INTERVAL '30 years'
         FROM generate_series(1, $2::bigint) AS g,
              -- Negative ids, never issued by the sequence.
              (SELECT -(floor(random() * 1000000)::bigint + 1) * 1000000 AS id) AS base",
        &[&prefix, &producers],
    )
    .await
    .map_err(boxed)?;
    db.execute(
        "INSERT INTO kafka.producer_sequences (producer_id, topic_id, partition_id,
                                               last_sequence, updated_at)
         SELECT p.producer_id, $2, part, 9, now() - INTERVAL '30 years'
         FROM kafka.producer_ids p, generate_series(0, $3::int - 1) AS part
         WHERE p.client_id = $1",
        &[&prefix, &topic, &partitions],
    )
    .await
    .map_err(boxed)?;
    db.batch_execute("ANALYZE kafka.producer_sequences")
        .await
        .map_err(boxed)?;
    db.execute(
        "INSERT INTO kafka.producer_batches (producer_id, topic_id, partition_id,
                                             first_sequence, last_sequence, base_offset)
         SELECT s.producer_id, s.topic_id, s.partition_id, 0, 9, 0
         FROM kafka.producer_sequences s WHERE s.topic_id = $1",
        &[&topic],
    )
    .await
    .map_err(boxed)?;
    db.batch_execute(
        "ANALYZE kafka.producer_ids, kafka.producer_sequences, kafka.producer_batches",
    )
    .await
    .map_err(boxed)?;
    Ok(topic)
}

/// Remove what is left of the rows seeded under `prefix`, without the foreign keys'
/// row-by-row cascades (a session of its own with the triggers off; every table is
/// deleted from explicitly), and vacuum the tables.
async fn remove_seeded(prefix: &str) -> SendResult<()> {
    let db = session().await?;
    db.batch_execute("SET session_replication_role = replica; SET statement_timeout = '120s'")
        .await
        .map_err(boxed)?;
    for sql in [
        "DELETE FROM kafka.producer_batches b USING kafka.producer_ids p
         WHERE p.client_id = $1 AND b.producer_id = p.producer_id",
        "DELETE FROM kafka.producer_sequences s USING kafka.producer_ids p
         WHERE p.client_id = $1 AND s.producer_id = p.producer_id",
        "DELETE FROM kafka.txn_partitions r WHERE starts_with(r.transactional_id, $1)",
        "DELETE FROM kafka.txn_groups r WHERE starts_with(r.transactional_id, $1)",
        "DELETE FROM kafka.txn_pending_offsets r WHERE starts_with(r.transactional_id, $1)",
        "DELETE FROM kafka.transactions t WHERE starts_with(t.transactional_id, $1)",
        "DELETE FROM kafka.producer_ids p WHERE p.client_id = $1",
        "DELETE FROM kafka.partition_offsets o USING kafka.topics t
         WHERE t.name = $1 AND o.topic_id = t.id",
        "DELETE FROM kafka.topics t WHERE t.name = $1",
    ] {
        db.execute(sql, &[&prefix]).await.map_err(boxed)?;
    }
    db.batch_execute(
        "VACUUM (ANALYZE) kafka.producer_ids, kafka.producer_sequences, \
         kafka.producer_batches, kafka.transactions, kafka.txn_partitions, kafka.txn_groups, \
         kafka.txn_pending_offsets",
    )
    .await
    .map_err(boxed)?;
    Ok(())
}

/// One on-demand sweep in `sweeper`: how long it took.
async fn timed_sweep(sweeper: &Client) -> SendResult<Duration> {
    let t = Instant::now();
    sweeper
        .query("SELECT * FROM pg_kafka_run_retention_sweep(0, 3600)", &[])
        .await
        .map_err(boxed)?;
    Ok(t.elapsed())
}

/// A task that sends a Metadata v1 request for no topic every 10 ms (each one runs on
/// the worker's DB thread) until `stop` is set, and returns the slowest answer and how
/// many it got. An error ends it, and the test with it.
fn spawn_db_thread_probe(
    stop: Arc<AtomicBool>,
) -> tokio::task::JoinHandle<Result<(Duration, u32), String>> {
    tokio::spawn(async move {
        let mut stream = TcpStream::connect(crate::common::get_bootstrap_servers())
            .await
            .map_err(|e| format!("probe connect: {e}"))?;
        stream.set_nodelay(true).map_err(|e| e.to_string())?;
        let mut request = MetadataRequest::default();
        request.topics = Some(Vec::new());
        let mut slowest = Duration::ZERO;
        let mut answers = 0_u32;
        while !stop.load(Ordering::SeqCst) {
            let frame = request_frame(1, i32::try_from(answers).unwrap_or(0), &request);
            let sent = Instant::now();
            stream
                .write_all(&frame)
                .await
                .map_err(|e| format!("probe write: {e}"))?;
            let answer = read_frame(&mut stream).await.map_err(|e| e.to_string());
            if answer?.is_none() {
                return Err("the broker closed the probe's connection".to_string());
            }
            slowest = slowest.max(sent.elapsed());
            answers += 1;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok((slowest, answers))
    })
}

/// Finding 1 of the round-16 review. The stale-producer prune was bounded in producers
/// (10,000 a statement) but not in what hangs below them: it locked every sequence row
/// and cached batch of its batch, read them twice, and deleted every sequence row, each
/// firing the foreign key's cascade to its batches. With 10,000 idle producers that had
/// written 100 partitions each, one statement of the worker's sweep held every client
/// for 28 s.
///
/// Asserts, with 3,000 producers idle for 30 years:
/// * one statement (a sweep at pass budget 0) with 150 partitions under each producer
///   deletes at most 10,000 rows of each child table, and takes no more than twice (plus
///   250 ms) what it takes with 10 partitions under each (the control, same run);
/// * while the worker's own sweep prunes them, a Metadata request on another connection
///   is answered within the pass budget plus five control statements plus 1 s;
/// * on-demand sweeps then remove every producer, each within that same bound.
pub async fn test_sweep_producer_prune_is_bounded_in_child_rows() -> TestResult {
    into_test_result(producer_fanout().await)
}

async fn producer_fanout() -> SendResult<()> {
    println!("=== Test: the producer prune is bounded in child rows ===\n");
    let db = session().await?;
    let sweeper = sweeper_session().await?;
    let small = unique("fan-small");
    let large = unique("fan-large");
    let result = producer_fanout_with(&db, &sweeper, &small, &large).await;
    // The maintenance lock is session-level: releasing one never taken only warns.
    release(&sweeper).await.ok();
    remove_seeded(&small).await?;
    remove_seeded(&large).await?;
    result
}

async fn producer_fanout_with(
    db: &Client,
    sweeper: &Client,
    small: &str,
    large: &str,
) -> SendResult<()> {
    sweeper
        .batch_execute("SET statement_timeout = '120s'")
        .await
        .map_err(boxed)?;

    // Control: one statement over a small fan-out (the slower of two).
    seed_idle_producers(small, FANOUT_PRODUCERS, SMALL_FANOUT).await?;
    let one_turn = pass_budget(db, "0").await?;
    let control = timed_sweep(sweeper).await?.max(timed_sweep(sweeper).await?);
    println!(
        "Step 1: one statement with {SMALL_FANOUT} partitions under each of \
         {FANOUT_PRODUCERS} producers: {control:?} (left {:?})",
        producer_rows(db, small).await?
    );
    remove_seeded(small).await?;

    seed_idle_producers(large, FANOUT_PRODUCERS, LARGE_FANOUT).await?;
    let before = producer_rows(db, large).await?;
    let took = timed_sweep(sweeper).await?;
    let after = producer_rows(db, large).await?;
    one_turn.restore().await?;
    println!(
        "Step 2: one statement with {LARGE_FANOUT} partitions under each: {took:?}; \
         rows {before:?} -> {after:?}"
    );
    let (sequences, batches) = (before.1 - after.1, before.2 - after.2);
    if sequences > STATEMENT_ROW_CAP || batches > STATEMENT_ROW_CAP {
        return Err(format!(
            "one statement deleted {sequences} sequence rows and {batches} cached batches: \
             more than {STATEMENT_ROW_CAP} of a table"
        )
        .into());
    }
    if sequences + batches == 0 {
        return Err("the statement deleted no child row: it does not test the cap".into());
    }
    let statement_limit = control * 2 + Duration::from_millis(250);
    if took > statement_limit {
        return Err(format!(
            "one statement took {took:?} with {LARGE_FANOUT} partitions under each producer, \
             {control:?} with {SMALL_FANOUT}: over {statement_limit:?}"
        )
        .into());
    }

    // The worker's own sweep, on the DB thread every request shares.
    let stall_limit = PASS_BUDGET + control * 5 + Duration::from_secs(1);
    let stop = Arc::new(AtomicBool::new(false));
    let probe = spawn_db_thread_probe(Arc::clone(&stop));
    release(sweeper).await?;
    let waited = Instant::now();
    let swept = loop {
        if probe.is_finished() {
            break false;
        }
        if producer_rows(db, large).await? != after {
            // Its pass has committed; the probe has seen all of it.
            break true;
        }
        if waited.elapsed() > WORKER_SWEEP_WAIT {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    stop.store(true, Ordering::SeqCst);
    let (slowest, answers) = probe.await.map_err(boxed)??;
    sweeper
        .execute(
            "SELECT pg_advisory_lock($1)",
            &[&super::MAINTENANCE_LOCK_KEY],
        )
        .await
        .map_err(boxed)?;
    if !swept {
        return Err(
            format!("the worker's sweep pruned nothing within {WORKER_SWEEP_WAIT:?}").into(),
        );
    }
    println!(
        "Step 3: during the worker's sweep, the slowest of {answers} Metadata answers took \
         {slowest:?} (limit {stall_limit:?}); left {:?}",
        producer_rows(db, large).await?
    );
    if answers < 20 {
        return Err(format!("the probe got only {answers} answers").into());
    }
    if slowest > stall_limit {
        return Err(format!(
            "a Metadata request waited {slowest:?} behind the worker's sweep: over the pass \
             budget plus five control statements plus 1 s ({stall_limit:?})"
        )
        .into());
    }

    for sweep in 1..=MAX_DRAIN_SWEEPS {
        if producer_rows(db, large).await? == (0, 0, 0) {
            println!(
                "Step 4: every producer, sequence row and batch gone after {sweep} more sweep(s)"
            );
            println!("✅ the producer prune stayed bounded and drained");
            return Ok(());
        }
        let took = timed_sweep(sweeper).await?;
        if took > stall_limit {
            return Err(format!("drain sweep {sweep} took {took:?}: over {stall_limit:?}").into());
        }
    }
    Err(format!(
        "rows left after {MAX_DRAIN_SWEEPS} sweeps: {:?}",
        producer_rows(db, large).await?
    )
    .into())
}

/// Terminal transactions seeded.
const FANOUT_TRANSACTIONS: i64 = 500;
/// Partitions registered under each in the control: 20,000 rows.
const SMALL_TXN_FANOUT: i32 = 40;
/// Partitions registered under each in the measured run: 500,000 rows.
const LARGE_TXN_FANOUT: i32 = 1_000;

/// `(transactions, registered partitions, registered groups)` left under `prefix`.
async fn transaction_rows(db: &Client, prefix: &str) -> SendResult<(i64, i64, i64)> {
    let row = db
        .query_one(
            "SELECT (SELECT count(*) FROM kafka.transactions WHERE starts_with(transactional_id, $1)),
                    (SELECT count(*) FROM kafka.txn_partitions WHERE starts_with(transactional_id, $1)),
                    (SELECT count(*) FROM kafka.txn_groups WHERE starts_with(transactional_id, $1))",
            &[&prefix],
        )
        .await
        .map_err(boxed)?;
    Ok((row.get(0), row.get(1), row.get(2)))
}

/// `transactions` CompleteCommit transactions idle for 30 years (ids starting with
/// `prefix`), each keeping `partitions` kafka.txn_partitions rows and one kafka.txn_groups
/// row, as a committed transaction does until its next one begins. Their producers are
/// active (client id `prefix`), so only the terminal prune takes anything.
async fn seed_terminal_transactions(
    db: &Client,
    prefix: &str,
    transactions: i64,
    partitions: i32,
) -> SendResult<()> {
    let topic: i32 = db
        .query_one(
            "INSERT INTO kafka.topics (name, partitions) VALUES ($1, $2) RETURNING id",
            &[&prefix, &partitions],
        )
        .await
        .map_err(boxed)?
        .get(0);
    db.execute(
        "WITH p AS (
             INSERT INTO kafka.producer_ids (producer_id, client_id, created_at, last_active_at)
             SELECT base.id - g, $1, now(), now()
             FROM generate_series(1, $2::bigint) AS g,
                  (SELECT -(floor(random() * 1000000)::bigint + 1) * 1000000 AS id) AS base
             RETURNING producer_id)
         INSERT INTO kafka.transactions (transactional_id, producer_id, producer_epoch, state,
                                         timeout_ms, last_updated_at)
         SELECT $1 || p.producer_id, p.producer_id, 0, 'CompleteCommit', 60000,
                now() - INTERVAL '30 years'
         FROM p",
        &[&prefix, &transactions],
    )
    .await
    .map_err(boxed)?;
    db.execute(
        "INSERT INTO kafka.txn_partitions (transactional_id, topic_id, partition_id, written)
         SELECT t.transactional_id, $2, part, true
         FROM kafka.transactions t, generate_series(0, $3::int - 1) AS part
         WHERE starts_with(t.transactional_id, $1)",
        &[&prefix, &topic, &partitions],
    )
    .await
    .map_err(boxed)?;
    db.execute(
        "INSERT INTO kafka.txn_groups (transactional_id, group_id)
         SELECT t.transactional_id, 'g' FROM kafka.transactions t
         WHERE starts_with(t.transactional_id, $1)",
        &[&prefix],
    )
    .await
    .map_err(boxed)?;
    db.batch_execute("ANALYZE kafka.transactions, kafka.txn_partitions, kafka.txn_groups")
        .await
        .map_err(boxed)?;
    Ok(())
}

/// Finding 1 of the round-16 review, the terminal-transaction prune: it locked every
/// child row of its batch of transactions, read them twice and compared the two reads,
/// and the delete cascaded to all of them. With 1,000 terminal transactions keeping 2,000
/// registered partitions each, one statement took 5.2 s on the DB thread.
///
/// Asserts, with 500 transactions terminal for 30 years: one statement (a sweep at pass
/// budget 0) with 1,000 registered partitions under each deletes at most 10,000
/// kafka.txn_partitions rows and takes no more than twice (plus 250 ms) what it takes
/// with 40 under each (the control, same run); on-demand sweeps at the default budget
/// then remove every transaction with its partitions and groups.
pub async fn test_sweep_terminal_prune_is_bounded_in_child_rows() -> TestResult {
    into_test_result(terminal_fanout().await)
}

async fn terminal_fanout() -> SendResult<()> {
    println!("=== Test: the terminal-transaction prune is bounded in child rows ===\n");
    let db = session().await?;
    let sweeper = sweeper_session().await?;
    let small = unique("txfan-small");
    let large = unique("txfan-large");
    let result = terminal_fanout_with(&db, &sweeper, &small, &large).await;
    release(&sweeper).await?;
    remove_seeded(&small).await?;
    remove_seeded(&large).await?;
    result
}

async fn terminal_fanout_with(
    db: &Client,
    sweeper: &Client,
    small: &str,
    large: &str,
) -> SendResult<()> {
    sweeper
        .batch_execute("SET statement_timeout = '120s'")
        .await
        .map_err(boxed)?;
    seed_terminal_transactions(db, small, FANOUT_TRANSACTIONS, SMALL_TXN_FANOUT).await?;
    let one_turn = pass_budget(db, "0").await?;
    let control = timed_sweep(sweeper).await?.max(timed_sweep(sweeper).await?);
    println!(
        "Step 1: one statement with {SMALL_TXN_FANOUT} partitions under each of \
         {FANOUT_TRANSACTIONS} transactions: {control:?} (left {:?})",
        transaction_rows(db, small).await?
    );
    remove_seeded(small).await?;

    seed_terminal_transactions(db, large, FANOUT_TRANSACTIONS, LARGE_TXN_FANOUT).await?;
    let before = transaction_rows(db, large).await?;
    let took = timed_sweep(sweeper).await?;
    let after = transaction_rows(db, large).await?;
    one_turn.restore().await?;
    println!(
        "Step 2: one statement with {LARGE_TXN_FANOUT} partitions under each: {took:?}; \
         rows {before:?} -> {after:?}"
    );
    let partitions = before.1 - after.1;
    if partitions > STATEMENT_ROW_CAP {
        return Err(format!(
            "one statement deleted {partitions} kafka.txn_partitions rows: more than \
             {STATEMENT_ROW_CAP}"
        )
        .into());
    }
    if partitions == 0 {
        return Err("the statement deleted no child row: it does not test the cap".into());
    }
    let statement_limit = control * 2 + Duration::from_millis(250);
    if took > statement_limit {
        return Err(format!(
            "one statement took {took:?} with {LARGE_TXN_FANOUT} partitions under each \
             transaction, {control:?} with {SMALL_TXN_FANOUT}: over {statement_limit:?}"
        )
        .into());
    }

    let pass_limit = PASS_BUDGET + control * 5 + Duration::from_secs(1);
    for sweep in 1..=MAX_DRAIN_SWEEPS {
        if transaction_rows(db, large).await? == (0, 0, 0) {
            println!(
                "Step 3: every transaction, partition and group gone after {sweep} more sweep(s)"
            );
            println!("✅ the terminal prune stayed bounded and drained");
            return Ok(());
        }
        let took = timed_sweep(sweeper).await?;
        if took > pass_limit {
            return Err(format!("drain sweep {sweep} took {took:?}: over {pass_limit:?}").into());
        }
    }
    Err(format!(
        "rows left after {MAX_DRAIN_SWEEPS} sweeps: {:?}",
        transaction_rows(db, large).await?
    )
    .into())
}

/// Producers seeded for the statistics test, each with a terminal transaction: after the
/// control sweep, two prune batches of each are left.
const STALE_STATS_PRODUCERS: i64 = 40_000;
/// Idle producers without a transaction seeded beside them (one prune batch): the first
/// statement of the stale-producer prune deletes them, each checked by the foreign keys
/// of the tables that reference kafka.producer_ids, so that statement does real work
/// under the stale statistics too (with its transactions still there, no seeded producer
/// is a candidate yet).
const STALE_STATS_IDLE_PRODUCERS: i64 = 10_000;
/// How many times the control one statement under stale statistics may take, plus
/// [`STALE_STATS_SLACK`].
const STALE_STATS_SLOWDOWN: u32 = 10;
/// Added to that bound.
const STALE_STATS_SLACK: Duration = Duration::from_secs(5);
/// The tables whose statistics the test makes stale, and that no prune may read whole.
const PRUNED_TABLES: [&str; 2] = ["transactions", "producer_ids"];

/// Sequential scans the transaction in `sweeper` has started on the prunes' tables
/// (`pg_stat_xact_user_tables`: this transaction's own counts, no reporting delay).
async fn seq_scans_in_transaction(sweeper: &Client) -> SendResult<Vec<(String, i64)>> {
    Ok(sweeper
        .query(
            "SELECT relname::text, seq_scan FROM pg_stat_xact_user_tables
             WHERE schemaname = 'kafka'
               AND relname IN ('transactions', 'producer_ids', 'producer_sequences',
                               'producer_batches', 'txn_partitions', 'txn_groups',
                               'txn_pending_offsets')
               AND seq_scan > 0
             ORDER BY relname",
            &[],
        )
        .await
        .map_err(boxed)?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect())
}

/// Finding 2 of the round-16 review. The prunes named the rows to delete by `= ANY
/// (ARRAY(subquery))`, an array the planner cannot see. With statistics that call the
/// table small (analyzed when nearly empty, then filled: reltuples 3 over 706 pages) it
/// chose a sequential scan that compared every row with every element of the
/// 10,000-element array: one batch took 7.7 s with 90,000 rows in the table, and 101 s
/// with 100,000 in both tables.
///
/// The test makes that state itself, so it does not depend on what earlier tests left:
/// autovacuum off for both tables, kafka.producer_ids_pkey grown past 3/4 of the heap's
/// pages (250,000 ids inserted, deleted and vacuumed: [`bloat_producer_ids_pkey`],
/// asserted), ANALYZE before the rows are seeded, then 40,000
/// producers idle for 30 years, each with a terminal transaction as old, and 10,000 idle
/// as long without one, and reltuples = 3, relpages = 706 forced on both tables. Asserts:
/// one statement of each prune (a sweep at pass budget 0) then starts no sequential scan
/// on any table of the prunes, deletes transactions and the 10,000 producers without one
/// (each checked by the foreign keys that reference kafka.producer_ids: without the
/// prunes' planner settings, a sequential scan of kafka.producer_ids per deleted id), and
/// takes no more than ten times (plus 5 s) what the next one takes
/// after ANALYZE (the control, same run, same rows); and so does a third with the
/// statistics of a kafka.transactions emptied, analyzed and filled again (reltuples = 0
/// over its pages: every scan of it estimated at one row; the plan that state gave a
/// prune is what `test_sweep_prunes_producers_within_its_budget` checks).
pub async fn test_sweep_prunes_keep_their_plans_under_stale_statistics() -> TestResult {
    into_test_result(stale_statistics().await)
}

async fn stale_statistics() -> SendResult<()> {
    println!("=== Test: the prunes keep their plans under stale statistics ===\n");
    let db = session().await?;
    let sweeper = sweeper_session().await?;
    let prefix = unique("stale-stats");
    for table in PRUNED_TABLES {
        db.batch_execute(&format!(
            "ALTER TABLE kafka.{table} SET (autovacuum_enabled = false)"
        ))
        .await
        .map_err(boxed)?;
    }
    let result = stale_statistics_with(&db, &sweeper, &prefix).await;
    release(&sweeper).await?;
    for table in PRUNED_TABLES {
        db.batch_execute(&format!(
            "ALTER TABLE kafka.{table} RESET (autovacuum_enabled)"
        ))
        .await
        .map_err(boxed)?;
    }
    // Also puts real statistics back (VACUUM ANALYZE).
    remove_seeded(&prefix).await?;
    result
}

/// Producer ids inserted, deleted and vacuumed away before the test seeds its own, to grow
/// kafka.producer_ids_pkey (as pruned producers do over time: the heap's pages are reused,
/// the index keeps its leaf pages).
const PKEY_BLOAT_IDS: i64 = 250_000;

/// Grow kafka.producer_ids_pkey past 3/4 of the heap's pages. The foreign keys that
/// reference kafka.producer_ids re-check every pruned producer id
/// (`SELECT 1 FROM ONLY kafka.producer_ids x WHERE producer_id = $1 FOR KEY SHARE`, a
/// generic plan cached by the RI trigger). Under the forced stale statistics the planner
/// prices that by the index's size against the heap's: with an index as small as a fresh
/// cluster's it reads the index anyway, and only once the index is that large (one step
/// of 250,000 ids: 933 index pages next to 626 of the heap) does it pick a sequential
/// scan of kafka.producer_ids per deleted id (31.5 s for one statement, against 0.34 s
/// with the prunes' planner settings), which only those settings prevent.
async fn bloat_producer_ids_pkey(db: &Client) -> SendResult<()> {
    db.execute(
        "INSERT INTO kafka.producer_ids (producer_id, client_id, created_at, last_active_at)
         SELECT -3000000000000 - g, 'stale-stats-pkey-bloat', now(), now()
         FROM generate_series(1, $1::bigint) AS g",
        &[&PKEY_BLOAT_IDS],
    )
    .await
    .map_err(boxed)?;
    db.execute(
        "DELETE FROM kafka.producer_ids WHERE client_id = 'stale-stats-pkey-bloat'",
        &[],
    )
    .await
    .map_err(boxed)?;
    db.batch_execute("VACUUM kafka.producer_ids")
        .await
        .map_err(boxed)
}

/// (heap pages, primary key pages) of kafka.producer_ids.
async fn producer_ids_pages(db: &Client) -> SendResult<(i64, i64)> {
    let row = db
        .query_one(
            "SELECT pg_relation_size('kafka.producer_ids') / 8192,
                    pg_relation_size('kafka.producer_ids_pkey') / 8192",
            &[],
        )
        .await
        .map_err(boxed)?;
    Ok((row.get(0), row.get(1)))
}

async fn stale_statistics_with(db: &Client, sweeper: &Client, prefix: &str) -> SendResult<()> {
    sweeper
        .batch_execute("SET statement_timeout = '180s'")
        .await
        .map_err(boxed)?;
    bloat_producer_ids_pkey(db).await?;
    // Statistics of the tables as they are before the rows arrive.
    db.batch_execute("ANALYZE kafka.transactions, kafka.producer_ids")
        .await
        .map_err(boxed)?;
    // The first $2 producers are transactional, each with a terminal transaction; the
    // other $3 are idempotent producers (no transactional id) without one.
    db.execute(
        "WITH p AS (
             INSERT INTO kafka.producer_ids (producer_id, client_id, transactional_id,
                                             created_at, last_active_at)
             SELECT base.id - g, $1, CASE WHEN g <= $2 THEN $1 || '-' || g END,
                    now() - INTERVAL '30 years', now() - INTERVAL '30 years'
             FROM generate_series(1, $2::bigint + $3::bigint) AS g,
                  (SELECT -(floor(random() * 1000000)::bigint + 1) * 1000000 AS id) AS base
             RETURNING producer_id, transactional_id)
         INSERT INTO kafka.transactions (transactional_id, producer_id, producer_epoch, state,
                                         last_updated_at)
         SELECT transactional_id, producer_id, 0, 'CompleteCommit', now() - INTERVAL '30 years'
         FROM p WHERE transactional_id IS NOT NULL",
        &[&prefix, &STALE_STATS_PRODUCERS, &STALE_STATS_IDLE_PRODUCERS],
    )
    .await
    .map_err(boxed)?;
    let left = || async move {
        db.query_one(
            "SELECT (SELECT count(*) FROM kafka.producer_ids WHERE client_id = $1),
                    (SELECT count(*) FROM kafka.transactions WHERE starts_with(transactional_id, $1))",
            &[&prefix],
        )
        .await
        .map(|r| (r.get::<_, i64>(0), r.get::<_, i64>(1)))
        .map_err(boxed)
    };

    let (heap, pkey) = producer_ids_pages(db).await?;
    println!("   kafka.producer_ids: {heap} heap pages, {pkey} primary key pages");
    if pkey * 4 < heap * 3 {
        return Err(format!(
            "kafka.producer_ids_pkey has {pkey} pages next to {heap} of the heap: under \
             3/4 of them, the foreign keys' re-check of kafka.producer_ids would read its \
             index whatever the prunes' settings, and the test would not see a seq scan"
        )
        .into());
    }
    db.execute(
        "UPDATE pg_class SET reltuples = 3, relpages = 706
         WHERE oid = ANY (ARRAY['kafka.transactions'::regclass, 'kafka.producer_ids'::regclass])",
        &[],
    )
    .await
    .map_err(boxed)?;
    let one_turn = pass_budget(db, "0").await?;
    let before = left().await?;
    sweeper.batch_execute("BEGIN").await.map_err(boxed)?;
    let swept = timed_sweep(sweeper).await;
    let scans = seq_scans_in_transaction(sweeper).await;
    sweeper.batch_execute("COMMIT").await.map_err(boxed)?;
    let (took, scans) = (swept?, scans?);
    let after = left().await?;
    println!(
        "Step 1: with reltuples = 3 over 706 pages one statement of each prune took {took:?}: \
         {before:?} -> {after:?}; sequential scans: {scans:?}"
    );

    db.batch_execute("ANALYZE kafka.transactions, kafka.producer_ids")
        .await
        .map_err(boxed)?;
    let control = timed_sweep(sweeper).await?;
    println!(
        "Step 2: with fresh statistics the next took {control:?}, left {:?}",
        left().await?
    );
    // What kafka.transactions looks like once emptied, analyzed and filled again: no rows
    // in the pages it has, so every scan of it is estimated at one row (and one scan of
    // all of it, kept in memory, at less than a probe for each of several producers).
    db.execute(
        "UPDATE pg_class SET reltuples = 0, relpages = pg_relation_size(oid) / 8192
         WHERE oid = 'kafka.transactions'::regclass",
        &[],
    )
    .await
    .map_err(boxed)?;
    let emptied = timed_sweep(sweeper).await;
    one_turn.restore().await?;
    let emptied = emptied?;
    println!(
        "Step 3: with reltuples = 0 over the pages of kafka.transactions the next took {emptied:?}, left {:?}",
        left().await?
    );
    if !scans.is_empty() {
        return Err(
            format!("the sweep read tables of its prunes by sequential scan: {scans:?}").into(),
        );
    }
    if after.1 >= before.1 {
        return Err("the sweep pruned no transaction: it does not test the prune".into());
    }
    if before.0 - after.0 < STALE_STATS_IDLE_PRODUCERS {
        return Err(format!(
            "the sweep pruned {} of the {STALE_STATS_IDLE_PRODUCERS} producers without a \
             transaction: it does not test the producer prune",
            before.0 - after.0
        )
        .into());
    }
    // The seq-scan check above is what tells the plans apart; this bound only catches a
    // statement that is slow some other way. Wide enough for a loaded host (3.3 s against
    // a 1 s control seen in a full run), far below what a lost plan costs (31.5 s for one
    // statement re-checking kafka.producer_ids by sequential scan).
    let limit = control * STALE_STATS_SLOWDOWN + STALE_STATS_SLACK;
    if took > limit {
        return Err(format!(
            "one statement of each prune took {took:?} under stale statistics, {control:?} \
             with fresh ones: over {limit:?}"
        )
        .into());
    }
    if emptied > limit {
        return Err(format!(
            "one statement of each prune took {emptied:?} with statistics of empty tables, \
             {control:?} with fresh ones: over {limit:?}"
        )
        .into());
    }
    println!("✅ the prunes read through indexes and TIDs whatever the statistics");
    Ok(())
}
