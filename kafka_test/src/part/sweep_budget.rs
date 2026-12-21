//! Retention-sweep passes that run out of budget: what such passes still reach, and
//! that a pass stays within its budget when its leaf drops are blocked or a step has a
//! large backlog.

use super::drop_extension::MAINTENANCE_LOCK_KEY;
use super::leaves::{hour_leaf, past_leaf, MaintenanceHold};
use crate::common::{create_producer, TestResult};
use crate::setup::SystemGucGuard;
use crate::worker::{boxed, into_test_result, send, session, unique, SendResult};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_postgres::Client;

/// Empty past leaves a blocked drop step faces: dropped one after another, each
/// waiting its 2 s lock_timeout, they would hold a pass for about 16 s.
const BLOCKED_LEAVES: i32 = 8;
/// What a pass may take with its drops blocked: the 1.5 s budget, one 2 s drop, and
/// slack (including waiting for a worker pass in progress, bounded the same way).
const BLOCKED_PASS_LIMIT: Duration = Duration::from_secs(6);

/// The slowest produce ack the blocked-drops test accepts. Its own sweep is not the only
/// one: the worker's (every 60 s) may run just before it and, bounded the same way, stall
/// the DB thread for one 2 s drop wait plus its other steps, so the ceiling sits above
/// one bounded drop wait; dropping every blocked leaf in turn would stall for about 16 s.
const PRODUCE_ACK_CEILING: Duration = Duration::from_secs(5);

/// Test-only GUC: the sweep's pass budget in ms (0 = every bounded step runs exactly
/// one statement per pass).
const PASS_BUDGET_GUC: &str = "pg_kafka.test_retention_pass_budget_ms";

/// Set the pass budget until the returned guard is restored (or dropped: after a
/// failed assert or a timeout).
pub(super) async fn pass_budget(db: &Client, ms: &str) -> SendResult<SystemGucGuard> {
    SystemGucGuard::set(db, PASS_BUDGET_GUC, ms)
        .await?
        .ok_or_else(|| format!("{PASS_BUDGET_GUC} is not known to the server").into())
}

/// Sets a flag when dropped: stops a background task on every exit path of a test.
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// `rows` committed rows of `topic_id` in the leaf of `hour`, from `first_offset`.
pub(super) async fn fill_leaf(
    db: &Client,
    topic_id: i32,
    hour: i32,
    first_offset: i64,
    rows: i64,
) -> SendResult<()> {
    db.execute(
        "INSERT INTO kafka.messages (topic_id, partition_id, partition_offset, value, created_at)
         SELECT $1, 0, $2::bigint + g, 'v'::bytea,
                timestamptz '2000-01-01 00:00+00' + $3::int * INTERVAL '1 hour'
                    + g * INTERVAL '1 second'
         FROM generate_series(0::bigint, $4::bigint - 1) AS g",
        &[&topic_id, &first_offset, &hour, &rows],
    )
    .await
    .map_err(boxed)?;
    Ok(())
}

async fn leaf_exists(db: &Client, leaf: &str) -> SendResult<bool> {
    Ok(db
        .query_one("SELECT to_regclass($1) IS NOT NULL", &[&leaf])
        .await
        .map_err(boxed)?
        .get(0))
}

pub(super) async fn create_topic(db: &Client, name: &str, retention_ms: i64) -> SendResult<i32> {
    Ok(db
        .query_one(
            "INSERT INTO kafka.topics (name, partitions, retention_ms) VALUES ($1, 1, $2)
             RETURNING id",
            &[&name, &retention_ms],
        )
        .await
        .map_err(boxed)?
        .get(0))
}

/// The contents probes rotate over every candidate leaf whatever the list size, by the
/// probes each pass actually made. A pass whose budget other steps spent makes only its
/// one mandatory probe; if the rotation did not advance by it (lists of at most 64
/// candidates always restarted at the oldest), every such pass probed the same leaf,
/// and a wholly expired leaf further along was never dropped while the oldest stays
/// (here because it also holds an infinite-retention topic).
///
/// Asserts: with the pass budget at 0, the oldest past leaf holding an expired and an
/// infinite-retention topic, and the next one only the expired topic, repeated sweeps
/// drop the second leaf within two rotations over the probe candidates, and keep the
/// first leaf with the infinite-retention topic's rows.
pub async fn test_sweep_probe_rotation_reaches_every_leaf() -> TestResult {
    into_test_result(probe_rotation().await)
}

async fn probe_rotation() -> SendResult<()> {
    println!("=== Test: contents probes rotate over every leaf on a spent budget ===\n");
    let db = session().await?;
    super::drain_droppable_leaves(&db).await?;
    db.batch_execute("SET statement_timeout = '30s'")
        .await
        .map_err(boxed)?;
    // The worker's sweep skips while this session holds the lock: it would drop the
    // droppable leaf before the test's own passes probe for it.
    let mut hold = MaintenanceHold::take(&db).await?;
    let expired = create_topic(&db, &unique("rot-expired"), 1000).await?;
    let forever = create_topic(&db, &unique("rot-forever"), -1).await?;
    let mut leaves = Vec::new();
    let result = probe_rotation_run(&db, &hold, expired, forever, &mut leaves).await;
    // On every path: the leaves still there (both hold only this test's topics: dropped
    // as if both were expired) and the topics, whose 1 s window would otherwise give
    // every later pass row-level expiry items ahead of later tests' topics.
    for leaf in &leaves {
        db.query(
            "SELECT dropped FROM kafka.drop_message_partition(to_regclass($1), ARRAY[$2::int, $3::int])",
            &[leaf, &expired, &forever],
        )
        .await
        .map_err(boxed)?;
    }
    db.execute(
        "DELETE FROM kafka.topics WHERE id = ANY($1)",
        &[&vec![expired, forever]],
    )
    .await
    .map_err(boxed)?;
    hold.release(&db).await?;
    result?;
    println!("✅ every probe candidate was reached");
    Ok(())
}

async fn probe_rotation_run(
    db: &Client,
    hold: &MaintenanceHold,
    expired: i32,
    forever: i32,
    leaves: &mut Vec<String>,
) -> SendResult<()> {
    let base_hour: i32 = db
        .query_one("SELECT (random() * 8000)::int", &[])
        .await
        .map_err(boxed)?
        .get(0);
    let kept = hour_leaf(db, hold, base_hour).await?;
    leaves.push(kept.clone());
    let droppable = hour_leaf(db, hold, base_hour + 1).await?;
    leaves.push(droppable.clone());
    fill_leaf(db, expired, base_hour, 0, 20).await?;
    fill_leaf(db, forever, base_hour, 0, 20).await?;
    fill_leaf(db, expired, base_hour + 1, 20, 20).await?;
    println!("Step 0: {kept} (expired + infinite topic), {droppable} (expired topic only)");

    let budget = pass_budget(db, "0").await?;
    let result: SendResult<()> = async {
        let candidates: i64 = db
            .query_one(
                "SELECT count(*) FROM kafka.message_partitions()
                 WHERE NOT is_default AND upper_bound <= now()",
                &[],
            )
            .await
            .map_err(boxed)?
            .get(0);
        // Both of the test's leaves are among them (nothing else sweeps meanwhile): a
        // run in which the droppable leaf was gone before the first pass proves nothing.
        if !leaf_exists(db, &droppable).await? || candidates < 2 {
            return Err(format!(
                "{droppable} was gone, or not among {candidates} past leaves, before the \
                 test's first sweep"
            )
            .into());
        }
        let passes = 2 * candidates + 2;
        let mut dropped_after = None;
        for pass in 1..=passes {
            db.query("SELECT * FROM pg_kafka_run_retention_sweep(0, 3600)", &[])
                .await
                .map_err(boxed)?;
            if !leaf_exists(db, &droppable).await? {
                dropped_after = Some(pass);
                break;
            }
        }
        let Some(pass) = dropped_after else {
            return Err(format!(
                "{droppable} still exists after {passes} sweeps over {candidates} past leaves"
            )
            .into());
        };
        println!("Step 1: {droppable} dropped after {pass} sweep(s) ({candidates} past leaves)");
        if !leaf_exists(db, &kept).await? {
            return Err(format!("{kept} must stay").into());
        }
        let left: i64 = db
            .query_one(
                &format!("SELECT count(*) FROM {kept} WHERE topic_id = $1"),
                &[&forever],
            )
            .await
            .map_err(boxed)?
            .get(0);
        if left != 20 {
            return Err(format!("the infinite-retention rows must stay: {left} of 20 left").into());
        }
        Ok(())
    }
    .await;
    let restored = budget.restore().await;
    result?;
    restored?;
    Ok(())
}

/// The whole-leaf drop step is bounded like the others: within the pass budget, and it
/// stops after a drop that ran out of a lock wait. Each `drop_message_partition` call can
/// wait 2 s for a session holding a lock on kafka.messages or a leaf (here a reader idle
/// in transaction after a SELECT on kafka.messages), and without the bound a pass tried
/// every planned leaf in turn, holding the worker's single DB thread for 2 s per leaf.
///
/// Asserts: with a reader holding ACCESS SHARE on kafka.messages and eight empty past
/// leaves, a sweep returns within 6 s having dropped none, a producer running meanwhile
/// sees no ack slower than 5 s; once the reader ends, the next sweep drops all eight.
pub async fn test_sweep_drops_bounded_behind_a_held_reader() -> TestResult {
    into_test_result(blocked_drops().await)
}

async fn blocked_drops() -> SendResult<()> {
    println!("=== Test: a sweep's leaf drops stay within its budget behind a reader ===\n");
    let db = session().await?;
    super::drain_droppable_leaves(&db).await?;
    db.batch_execute("SET statement_timeout = '60s'")
        .await
        .map_err(boxed)?;
    let base_hour: i32 = db
        .query_one("SELECT (random() * 8000)::int", &[])
        .await
        .map_err(boxed)?
        .get(0);
    // The worker's sweep skips while this session holds the lock: it would drop the
    // empty leaves before the reader holds them, and its drops would hold kafka.messages
    // behind the reader beside the test's own sweep. The test's sweeps re-enter it.
    let mut hold = MaintenanceHold::take(&db).await?;
    let mut leaves = Vec::new();
    for k in 0..BLOCKED_LEAVES {
        leaves.push(hour_leaf(&db, &hold, base_hour + k).await?);
    }
    println!(
        "Step 0: {} empty past leaves from {}",
        leaves.len(),
        leaves[0]
    );

    let reader = session().await?;
    reader
        .batch_execute("BEGIN; SELECT count(*) FROM kafka.messages")
        .await
        .map_err(boxed)?;

    let topic = unique("blocked-drops");
    let stop = Arc::new(AtomicBool::new(false));
    let stop_producer = StopOnDrop(stop.clone());
    let producing = {
        let stop = stop.clone();
        let topic = topic.clone();
        tokio::spawn(async move {
            let producer = create_producer().map_err(boxed)?;
            let mut slowest = Duration::ZERO;
            while !stop.load(Ordering::SeqCst) {
                let t = Instant::now();
                send(&producer, &topic, "p").await?;
                slowest = slowest.max(t.elapsed());
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            SendResult::Ok(slowest)
        })
    };
    // Let the producer create its topic before the sweep starts.
    tokio::time::sleep(Duration::from_secs(1)).await;

    let t = Instant::now();
    let swept = dropped_partitions(&db).await;
    let took = t.elapsed();
    drop(stop_producer);
    let slowest = producing.await.map_err(boxed)?;
    reader.batch_execute("ROLLBACK").await.map_err(boxed)?;
    let dropped = swept?;
    println!("Step 1: sweep behind the reader took {took:?}, dropped {dropped}");
    assert!(
        took < BLOCKED_PASS_LIMIT,
        "a sweep with blocked drops took {took:?}"
    );
    assert_eq!(
        dropped, 0,
        "no leaf can be dropped while the reader holds its lock"
    );
    let slowest = slowest?;
    println!("Step 2: slowest produce ack during the sweep {slowest:?}");
    assert!(
        slowest < PRODUCE_ACK_CEILING,
        "a produce ack took {slowest:?} during the sweep"
    );

    let mut left = leaves.len();
    for _ in 0..3 {
        dropped_partitions(&db).await?;
        left = 0;
        for leaf in &leaves {
            if leaf_exists(&db, leaf).await? {
                left += 1;
            }
        }
        if left == 0 {
            break;
        }
    }
    hold.release(&db).await?;
    assert_eq!(
        left, 0,
        "the leaves must be dropped once the reader is gone"
    );
    println!("✅ the blocked pass stayed bounded and the next one dropped every leaf");
    Ok(())
}

/// One sweep (global retention off, aborted grace 1 h); returns dropped_partitions.
async fn dropped_partitions(db: &Client) -> SendResult<i64> {
    let rows = db
        .query(
            "SELECT category, deleted FROM pg_kafka_run_retention_sweep(0, 3600)",
            &[],
        )
        .await
        .map_err(boxed)?;
    rows.iter()
        .find(|r| r.get::<_, String>(0) == "dropped_partitions")
        .map(|r| r.get::<_, i64>(1))
        .ok_or_else(|| "missing dropped_partitions".into())
}

/// The aborted-row cleanup rotates over the leaves too. Each leaf it visits costs at
/// least one probe of its partial index, so a pass whose budget runs out (many retained
/// leaves, or earlier steps that spent it) stops part way; starting from the oldest
/// leaf (DEFAULT first) every pass, the aborted rows of newer leaves were never
/// deleted, and with infinite retention nothing else removes them.
///
/// Asserts: with the pass budget at 0 and aborted rows in a past leaf that is kept
/// (it also holds a committed row of an infinite-retention topic), repeated sweeps
/// delete every aborted row within two rotations over the leaves and keep the
/// committed row.
pub async fn test_sweep_aborted_cleanup_reaches_every_leaf() -> TestResult {
    into_test_result(aborted_rotation().await)
}

async fn aborted_rotation() -> SendResult<()> {
    println!("=== Test: the aborted-row cleanup rotates over every leaf on a spent budget ===\n");
    let db = session().await?;
    db.batch_execute("SET statement_timeout = '30s'")
        .await
        .map_err(boxed)?;
    let forever = create_topic(&db, &unique("abort-forever"), -1).await?;
    let hour: i32 = db
        .query_one("SELECT (random() * 8000)::int", &[])
        .await
        .map_err(boxed)?
        .get(0);
    // The worker's sweep skips while this session holds the lock (the test's sweeps
    // re-enter it): the aborted rows are this test's passes' to delete.
    let mut hold = MaintenanceHold::take(&db).await?;
    let leaf = hour_leaf(&db, &hold, hour).await?;
    fill_leaf(&db, forever, hour, 0, 1).await?;
    db.execute(
        "INSERT INTO kafka.messages (topic_id, partition_id, partition_offset, value,
                                     created_at, txn_state)
         SELECT $1, 0, 1 + g, 'v'::bytea,
                timestamptz '2000-01-01 00:00+00' + $2::int * INTERVAL '1 hour'
                    + (1 + g) * INTERVAL '1 second',
                'aborted'
         FROM generate_series(0::bigint, 19) AS g",
        &[&forever, &hour],
    )
    .await
    .map_err(boxed)?;
    println!("Step 0: {leaf} holds 1 committed and 20 aborted rows");

    let budget = pass_budget(&db, "0").await?;
    let result: SendResult<()> = async {
        let leaves: i64 = db
            .query_one("SELECT count(*) FROM kafka.message_partitions()", &[])
            .await
            .map_err(boxed)?
            .get(0);
        let passes = 2 * leaves + 2;
        let count = |state: &'static str| {
            let db = &db;
            let leaf = leaf.clone();
            async move {
                let sql = format!(
                    "SELECT count(*) FROM {leaf} WHERE topic_id = $1 AND txn_state IS NOT DISTINCT FROM {state}"
                );
                db.query_one(&sql, &[&forever])
                    .await
                    .map(|r| r.get::<_, i64>(0))
                    .map_err(boxed)
            }
        };
        let mut cleaned_after = None;
        for pass in 1..=passes {
            db.query("SELECT * FROM pg_kafka_run_retention_sweep(0, 3600)", &[])
                .await
                .map_err(boxed)?;
            if count("'aborted'").await? == 0 {
                cleaned_after = Some(pass);
                break;
            }
        }
        let Some(pass) = cleaned_after else {
            return Err(format!(
                "aborted rows still in {leaf} after {passes} sweeps over {leaves} leaves"
            )
            .into());
        };
        println!("Step 1: aborted rows of {leaf} deleted after {pass} sweep(s) ({leaves} leaves)");
        let committed = count("NULL").await?;
        if committed != 1 {
            return Err(format!("the committed row must stay: {committed} left").into());
        }
        Ok(())
    }
    .await;
    let restored = budget.restore().await;
    db.query(
        "SELECT dropped FROM kafka.drop_message_partition($1::text::regclass, ARRAY[$2::int])",
        &[&leaf, &forever],
    )
    .await
    .map_err(boxed)?;
    db.execute("DELETE FROM kafka.topics WHERE id = $1", &[&forever])
        .await
        .map_err(boxed)?;
    hold.release(&db).await?;
    result?;
    restored?;
    println!("✅ the aborted-row cleanup reached every leaf");
    Ok(())
}

/// Rows of `topic_id` whose created_at is `age` before now, in the leaf that holds now
/// (not the DEFAULT leaf); `first_offset` onwards.
async fn fill_current_leaf(
    db: &Client,
    topic_id: i32,
    first_offset: i64,
    rows: i64,
    age: &str,
    txn_state: Option<&str>,
) -> SendResult<()> {
    db.execute(
        "INSERT INTO kafka.messages (topic_id, partition_id, partition_offset, value,
                                     created_at, txn_state)
         SELECT $1, 0, $2::bigint + g, 'v'::bytea, now() - $4::text::interval, $5::text
         FROM generate_series(0::bigint, $3::bigint - 1) AS g",
        &[&topic_id, &first_offset, &rows, &age, &txn_state],
    )
    .await
    .map_err(boxed)?;
    let in_default: bool = db
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM kafka.messages_default WHERE topic_id = $1)",
            &[&topic_id],
        )
        .await
        .map_err(boxed)?
        .get(0);
    if in_default {
        return Err("the rows landed in the DEFAULT leaf: no leaf holds now()".into());
    }
    Ok(())
}

async fn topic_rows(db: &Client, topic_id: i32) -> SendResult<i64> {
    Ok(db
        .query_one(
            "SELECT count(*) FROM kafka.messages WHERE topic_id = $1",
            &[&topic_id],
        )
        .await
        .map_err(boxed)?
        .get(0))
}

/// Row expiry keeps a cursor over its (topic, leaf) work items, so a pass with no budget
/// left for it still moves on. Each topic's items begin with the DEFAULT leaf, which is
/// always in scope; when every pass started from the first item, a pass whose budget an
/// earlier step had spent ran only that DEFAULT delete (usually of nothing), and a
/// short-window topic's rows in the current leaf were never expired.
///
/// Asserts: with the pass budget at 0 and committed rows of two 1 s retention topics in
/// the current leaf (so the first topic's items come before the second's), repeated
/// sweeps expire both within one rotation over the work items (topics with a finite
/// window times leaves, plus two).
pub async fn test_sweep_expiry_reaches_the_current_leaf_on_a_spent_budget() -> TestResult {
    into_test_result(expiry_rotation().await)
}

async fn expiry_rotation() -> SendResult<()> {
    println!("=== Test: row expiry reaches the current leaf on a spent budget ===\n");
    let db = session().await?;
    db.batch_execute("SET statement_timeout = '30s'")
        .await
        .map_err(boxed)?;
    let first = create_topic(&db, &unique("expiry-rot-a"), 1000).await?;
    let topic = create_topic(&db, &unique("expiry-rot-b"), 1000).await?;
    fill_current_leaf(&db, first, 0, 20, "5 seconds", None).await?;
    fill_current_leaf(&db, topic, 0, 20, "5 seconds", None).await?;
    println!("Step 0: 20 rows each of two 1 s retention topics in the current leaf");

    let budget = pass_budget(&db, "0").await?;
    let result: SendResult<()> = async {
        let items: i64 = db
            .query_one(
                "SELECT (SELECT count(*) FROM kafka.topics WHERE retention_ms >= 0)
                        * (SELECT count(*) FROM kafka.message_partitions())",
                &[],
            )
            .await
            .map_err(boxed)?
            .get(0);
        let passes = items + 2;
        for pass in 1..=passes {
            db.query("SELECT * FROM pg_kafka_run_retention_sweep(0, 3600)", &[])
                .await
                .map_err(boxed)?;
            if topic_rows(&db, first).await? + topic_rows(&db, topic).await? == 0 {
                println!("Step 1: expired after {pass} sweep(s) ({items} work items)");
                return Ok(());
            }
        }
        Err(format!(
            "{} + {} rows still there after {passes} sweeps over {items} work items",
            topic_rows(&db, first).await?,
            topic_rows(&db, topic).await?
        )
        .into())
    }
    .await;
    let restored = budget.restore().await;
    db.execute(
        "DELETE FROM kafka.topics WHERE id = ANY($1)",
        &[&vec![first, topic]],
    )
    .await
    .map_err(boxed)?;
    result?;
    restored?;
    println!("✅ the current leaf's expired rows were reached");
    Ok(())
}

/// Past leaves kept by an infinite-retention topic in the row-expiry cost test.
const ITEMS_LEAVES: i32 = 40;
/// Short-window topics (1 s retention, no rows) in that test.
const SHORT_TOPICS: i32 = 30;

/// Row expiry's row-level items grow with the short-window topics, not with topics
/// times leaves: each such topic has items only at its cutoff (the leaf holding it and
/// the newest leaf wholly behind it); the contents probes find its rows in older leaves.
/// With an item for every short-window topic in every past leaf, a rotation over them
/// took (topics x leaves) turns, and a topic's expired rows in the current leaf waited
/// as many passes when the budget was spent.
///
/// Asserts: with the pass budget at 0 (one expiry turn a pass), 40 past leaves kept by
/// an infinite-retention topic and 30 short-window topics, the rows of a 1 s retention
/// topic in the current leaf are expired within three passes per topic with a window
/// (plus ten), far fewer than the topics times the leaves.
pub async fn test_sweep_expiry_items_do_not_grow_with_the_leaves() -> TestResult {
    into_test_result(expiry_items_cost().await)
}

async fn expiry_items_cost() -> SendResult<()> {
    println!("=== Test: row expiry's items do not grow with the leaves ===\n");
    let db = session().await?;
    db.batch_execute("SET statement_timeout = '30s'")
        .await
        .map_err(boxed)?;
    let forever = create_topic(&db, &unique("items-forever"), -1).await?;
    let mut topics = vec![forever];
    for i in 0..SHORT_TOPICS {
        topics.push(create_topic(&db, &unique(&format!("items-short-{i}")), 1000).await?);
    }
    let target = create_topic(&db, &unique("items-target"), 1000).await?;
    topics.push(target);
    // One-hour leaves in 2002 (a year no other test's leaves use), each holding a row of
    // the infinite topic, so none is empty or droppable.
    let base_hour: i32 = db
        .query_one("SELECT (random() * 8000)::int", &[])
        .await
        .map_err(boxed)?
        .get(0);
    // The worker's sweep skips while this session holds the lock (the test's sweeps
    // re-enter it): it would drop a leaf between its creation and its row.
    let mut hold = MaintenanceHold::take(&db).await?;
    let mut leaves = Vec::new();
    for h in 0..ITEMS_LEAVES {
        let hour = base_hour + h;
        leaves.push(past_leaf(&db, &hold, "2002-01-01 00:00+00", hour, 1).await?);
        db.execute(
            "INSERT INTO kafka.messages (topic_id, partition_id, partition_offset, value, created_at)
             VALUES ($1, 0, $2, 'v'::bytea,
                     timestamptz '2002-01-01 00:00+00' + $3::int * INTERVAL '1 hour')",
            &[&forever, &i64::from(h), &hour],
        )
        .await
        .map_err(boxed)?;
    }
    fill_current_leaf(&db, target, 0, 20, "5 seconds", None).await?;
    println!(
        "Step 0: {ITEMS_LEAVES} kept past leaves, {SHORT_TOPICS} short-window topics, 20 \
         expired rows of the target topic in the current leaf"
    );

    let budget = pass_budget(&db, "0").await?;
    let result: SendResult<()> = async {
        let (finite, all_leaves): (i64, i64) = {
            let row = db
                .query_one(
                    "SELECT (SELECT count(*) FROM kafka.topics WHERE retention_ms >= 0),
                            (SELECT count(*) FROM kafka.message_partitions())",
                    &[],
                )
                .await
                .map_err(boxed)?;
            (row.get(0), row.get(1))
        };
        let passes = 3 * finite + 10;
        for pass in 1..=passes {
            db.query("SELECT * FROM pg_kafka_run_retention_sweep(0, 3600)", &[])
                .await
                .map_err(boxed)?;
            if topic_rows(&db, target).await? == 0 {
                println!(
                    "Step 1: expired after {pass} sweep(s) ({finite} topics with a window, \
                     {all_leaves} leaves)"
                );
                return Ok(());
            }
        }
        Err(format!(
            "{} rows still there after {passes} sweeps ({finite} topics with a window, \
             {all_leaves} leaves)",
            topic_rows(&db, target).await?
        )
        .into())
    }
    .await;
    let restored = budget.restore().await;
    for leaf in &leaves {
        db.query(
            "SELECT dropped FROM kafka.drop_message_partition($1::text::regclass, ARRAY[$2::int])",
            &[leaf, &forever],
        )
        .await
        .map_err(boxed)?;
    }
    db.execute(
        "DELETE FROM kafka.messages WHERE topic_id = ANY($1)",
        &[&topics],
    )
    .await
    .map_err(boxed)?;
    db.execute("DELETE FROM kafka.topics WHERE id = ANY($1)", &[&topics])
        .await
        .map_err(boxed)?;
    hold.release(&db).await?;
    result?;
    restored?;
    println!("✅ the current leaf's expired rows were reached within the topics' rotation");
    Ok(())
}

/// Wholly expired topics in the kept leaf of the probe-cost test, one row each: a client
/// can create this many one-partition topics (the default cap is 200,000 partitions),
/// each with a short `retention.ms`.
const PROBED_TOPICS: i32 = 100_000;
/// What that test's pass may take: the 1.5 s budget, one turn per step (the probe of the
/// leaf reads one btree descent per topic), and slack for a loaded host. When the expiry
/// step checked each new trim against every item of its lap, the turn after the probe
/// took about 5.7 s, which the budget does not see. On a host where the probe of the leaf,
/// as the test times it, is slow, the limit is the budget plus two such probes (the pass's
/// own probe and a turn started just within the budget) plus [`PROBE_SLACK`].
const PROBE_PASS_LIMIT: Duration = Duration::from_millis(4_000);
/// The sweep's built-in pass budget.
const DEFAULT_PASS_BUDGET: Duration = Duration::from_millis(1_500);
/// The rest of a pass beside its budget and probes: the other steps' turns.
const PROBE_SLACK: Duration = Duration::from_millis(1_000);
/// Passes after the probe's that test allows for its found trims to start: the pass whose
/// expiry turn adds them to its lap, the one whose turn does the first, and one to spare
/// (a pass that ends early, behind a waiting session, gives a step no turn).
const PROBE_PASSES: i64 = 3;
/// The most passes that test runs: about two minutes at its pass limit. More would mean
/// other tests left expiry work behind (finite-window topics, expired rows) that the
/// test would have to wait out.
const PROBE_MAX_PASSES: i64 = 30;

/// A probe can find a trim for every topic of a kept leaf, and the expiry step adds them
/// all to its lap in its next turn: that costs O(log n) per trim, not a comparison with
/// every item already there (T^2/2 for T topics), and the probe replaces only that leaf's
/// found trims, not a scan of all of them.
///
/// Expiry turns go in (topic, leaf) order from the session's cursor, so the items of
/// finite-window topics older than the test's (other tests' or leaked ones) come first,
/// and a pass whose budget the probe spent gives the expiry step one turn: when the first
/// trim is done depends on them. The test therefore bounds the passes by what can come
/// first, counted before the first sweep (past leaves older than its own, which the
/// probes reach first, and up to `3 + leaves + rows / 10 000` turns per older topic with
/// a window), and asserts the time of every pass.
///
/// Asserts: with a past leaf holding one row of each of 100,000 one-second retention
/// topics and one row of an infinite topic (so the leaf is kept and every short topic is
/// a trim), each on-demand sweep at the default budget returns within 4 s (on a host
/// where the leaf's probe, timed by the test, is slow: the 1.5 s budget, two such
/// probes and 1 s), and rows of the topics are expired within that bound plus three
/// passes.
pub async fn test_sweep_probe_of_many_expired_topics_stays_within_its_budget() -> TestResult {
    into_test_result(probe_of_many_topics().await)
}

async fn probe_of_many_topics() -> SendResult<()> {
    println!("=== Test: a probe finding a trim per topic stays within the budget ===\n");
    let db = session().await?;
    db.batch_execute("SET statement_timeout = '120s'")
        .await
        .map_err(boxed)?;
    // The worker's own sweep skips while this session holds the maintenance lock.
    let mut hold = MaintenanceHold::take(&db).await?;
    let prefix = unique("probe-cost");
    let mut leaf = None;
    let outcome = probe_of_many_topics_run(&db, &hold, &prefix, &mut leaf).await;
    // On every path: the 100,000 topics (and their rows, by cascade) and the leaf.
    let cleanup = drop_probe_fixture(&db, &prefix, leaf.as_deref()).await;
    hold.release(&db).await?;
    let (took, expired, passes, bound, probe) = outcome?;
    cleanup?;
    let limit = PROBE_PASS_LIMIT.max(DEFAULT_PASS_BUDGET + 2 * probe + PROBE_SLACK);
    if took > limit || expired < 1 {
        return Err(format!(
            "of {passes} passes (bound {bound}) after a probe found {PROBED_TOPICS} trims \
             the slowest took {took:?} (limit {limit:?}, a probe of the leaf {probe:?}) and \
             they expired {expired} of their rows"
        )
        .into());
    }
    println!("✅ the pass stayed within its budget");
    Ok(())
}

/// The fixture and the sweeps of [`probe_of_many_topics`]; `leaf` is set as soon as the
/// leaf exists. Returns the slowest sweep's time, how many of the topics' rows the sweeps
/// expired, the passes run and their bound, and the faster of two timed probes of the leaf.
async fn probe_of_many_topics_run(
    db: &Client,
    hold: &MaintenanceHold,
    prefix: &str,
    leaf: &mut Option<String>,
) -> SendResult<(Duration, i64, i64, i64, Duration)> {
    let forever = create_topic(db, &format!("{prefix}-forever"), -1).await?;
    let mut topics: Vec<i32> = db
        .query(
            "INSERT INTO kafka.topics (name, partitions, retention_ms)
             SELECT $1 || '-' || g, 1, 1000 FROM generate_series(1, $2) AS g
             RETURNING id",
            &[&prefix, &PROBED_TOPICS],
        )
        .await
        .map_err(boxed)?
        .iter()
        .map(|r| r.get(0))
        .collect();
    let first_topic = topics.iter().copied().min().ok_or("no topic created")?;
    // A one-hour leaf in 1995, older than most other tests' leaves, so the probes reach it
    // early.
    let hour: i32 = db
        .query_one("SELECT (random() * 8000)::int", &[])
        .await
        .map_err(boxed)?
        .get(0);
    let name = past_leaf(db, hold, "1995-01-01 00:00+00", hour, 1).await?;
    *leaf = Some(name.clone());
    topics.push(forever);
    db.execute(
        "INSERT INTO kafka.messages (topic_id, partition_id, partition_offset, value, created_at)
         SELECT t, 0, 0, 'v'::bytea,
                timestamptz '1995-01-01 00:00+00' + $2::int * INTERVAL '1 hour'
         FROM unnest($1::int[]) AS t",
        &[&topics, &hour],
    )
    .await
    .map_err(boxed)?;
    // The control, on this host now: the probe the sweep runs on the leaf.
    let mut probe = Duration::MAX;
    for _ in 0..2 {
        let started = Instant::now();
        db.query_one(
            "SELECT cardinality(topic_ids) FROM kafka.message_partition_contents($1::text::regclass)",
            &[&name],
        )
        .await
        .map_err(boxed)?;
        probe = probe.min(started.elapsed());
    }
    println!(
        "Step 0: {name} holds {PROBED_TOPICS} expired topics and an infinite one (a probe of \
         it takes {probe:?})"
    );

    // What can take the probes' and the expiry step's turns before the test's first trim:
    // the past leaves older than the test's (probe candidates first in its rotation), and
    // per finite-window topic with a lower id two row-level items, one in the DEFAULT
    // leaf, a found trim per leaf holding its rows, and a turn per 10,000 of its rows.
    let ahead: i64 = db
        .query_one(
            "WITH older AS (
                 SELECT id FROM kafka.topics WHERE retention_ms >= 0 AND id < $1
             ), held AS (
                 SELECT m.topic_id, count(DISTINCT m.tableoid) AS leaves, count(*) AS n
                 FROM kafka.messages m WHERE m.topic_id IN (SELECT id FROM older)
                 GROUP BY m.topic_id
             )
             SELECT ((SELECT count(*) FROM kafka.message_partitions()
                      WHERE NOT is_default
                        AND upper_bound <= (SELECT lower_bound FROM kafka.message_partitions()
                                            WHERE partition_oid = $2::text::regclass::oid))
                     + COALESCE((SELECT sum(3 + COALESCE(h.leaves, 0) + COALESCE(h.n, 0) / 10000)
                                 FROM older o LEFT JOIN held h ON h.topic_id = o.id), 0))::bigint",
            &[&first_topic, &name],
        )
        .await
        .map_err(boxed)?
        .get(0);
    let bound = 1 + ahead + PROBE_PASSES;
    if bound > PROBE_MAX_PASSES {
        return Err(format!(
            "{ahead} probes and expiry turns can come before the test's trims (finite-window \
             topics and past leaves other tests left behind): more than the test's \
             {PROBE_MAX_PASSES} passes"
        )
        .into());
    }

    // The pass that probes the leaf need not expire a row itself: its trims are found by
    // the probe's turn and done by the expiry step's next one, which falls in the same
    // pass only if budget is left after the probe (on a loaded host, or behind other
    // steps' backlogs in a full run, it is not: the pass took its 1.5 s and expired
    // nothing). Every pass gives the expiry step a turn, and its lap reaches the first
    // trim after the items ahead of it.
    let mut slowest = Duration::ZERO;
    let mut expired = 0_i64;
    let mut passes = 0;
    while passes < bound {
        passes += 1;
        let started = Instant::now();
        db.query("SELECT * FROM pg_kafka_run_retention_sweep(0, 3600)", &[])
            .await
            .map_err(boxed)?;
        let took = started.elapsed();
        slowest = slowest.max(took);
        expired = db
            .query_one(
                &format!("SELECT {PROBED_TOPICS} - count(*) FROM {name} WHERE topic_id <> $1"),
                &[&forever],
            )
            .await
            .map_err(boxed)?
            .get(0);
        println!(
            "Step {passes}: the sweep took {took:?}; {expired} of the topics' rows expired \
             (bound {bound} passes)"
        );
        if expired > 0 {
            break;
        }
    }
    Ok((slowest, expired, passes, bound, probe))
}

/// Drop what [`probe_of_many_topics_run`] created, however far it got: the leaf (when
/// it exists) and every topic named after `prefix`.
async fn drop_probe_fixture(db: &Client, prefix: &str, leaf: Option<&str>) -> SendResult<()> {
    let topics: Vec<i32> = db
        .query(
            "SELECT id FROM kafka.topics WHERE starts_with(name, $1 || '-')",
            &[&prefix],
        )
        .await
        .map_err(boxed)?
        .iter()
        .map(|r| r.get(0))
        .collect();
    if let Some(leaf) = leaf {
        db.query(
            "SELECT dropped FROM kafka.drop_message_partition($1::text::regclass, $2::int[])",
            &[&leaf, &topics],
        )
        .await
        .map_err(boxed)?;
    }
    db.execute("DELETE FROM kafka.topics WHERE id = ANY($1)", &[&topics])
        .await
        .map_err(boxed)?;
    Ok(())
}

/// Aborted rows a pass deletes before the expiry: 80 full batches, more than the whole
/// pass budget clears.
const ABORTED_BACKLOG: i64 = 800_000;

/// A backlog in one step cannot take the whole pass: the budget goes to the steps with
/// work, least-served first, so row expiry keeps a share behind the aborted-row cleanup.
/// When the steps ran in turn, each until the budget, a client that aborts enough
/// transactions left row expiry its one mandatory statement per pass.
///
/// Asserts: with 800,000 aborted rows due (grace 0) and committed rows of a 1 s
/// retention topic in the current leaf, the first sweep at the default budget expires
/// them.
pub async fn test_sweep_expiry_keeps_its_share_behind_an_aborted_backlog() -> TestResult {
    into_test_result(expiry_share().await)
}

async fn expiry_share() -> SendResult<()> {
    println!("=== Test: row expiry keeps its share of a pass behind an aborted backlog ===\n");
    let db = session().await?;
    db.batch_execute("SET statement_timeout = '120s'")
        .await
        .map_err(boxed)?;
    let aborted = create_topic(&db, &unique("share-aborted"), -1).await?;
    let short = create_topic(&db, &unique("share-short"), 1000).await?;
    let result: SendResult<()> = async {
        // 10 s old: past this sweep's grace (0), within the worker's (60 s).
        fill_current_leaf(
            &db,
            aborted,
            0,
            ABORTED_BACKLOG,
            "10 seconds",
            Some("aborted"),
        )
        .await?;
        fill_current_leaf(&db, short, 0, 20, "5 seconds", None).await?;
        println!("Step 0: {ABORTED_BACKLOG} aborted rows due, 20 expired rows of a 1 s topic");
        let t = Instant::now();
        let rows = db
            .query(
                "SELECT category, deleted FROM pg_kafka_run_retention_sweep(0, 0)",
                &[],
            )
            .await
            .map_err(boxed)?;
        let took = t.elapsed();
        let stat = |name: &str| {
            rows.iter()
                .find(|r| r.get::<_, String>(0) == name)
                .map_or(0, |r| r.get::<_, i64>(1))
        };
        let left = topic_rows(&db, short).await?;
        println!(
            "Step 1: one sweep in {took:?}: {} aborted, {} expired; {left} of the 20 left",
            stat("aborted_messages"),
            stat("expired_messages")
        );
        if stat("aborted_messages") >= ABORTED_BACKLOG {
            return Err("the pass cleared the whole backlog: it does not test the cap".into());
        }
        if left != 0 {
            return Err(format!("{left} expired rows left after the first sweep").into());
        }
        Ok(())
    }
    .await;
    db.execute(
        "DELETE FROM kafka.topics WHERE id = ANY($1)",
        &[&vec![aborted, short]],
    )
    .await
    .map_err(boxed)?;
    result?;
    println!("✅ row expiry ran behind the aborted backlog");
    Ok(())
}

/// Idle producer ids with a terminal transaction each, seeded for the prune test.
const EXPIRING_PRODUCERS: i64 = 100_000;
/// The producers one statement of the prune examines (the server's batch size).
const PRUNE_BATCH: i64 = 10_000;
/// What one sweep with that backlog may take at least: the 1.5 s budget, one statement
/// per step and slack.
const PRUNE_PASS_LIMIT: Duration = Duration::from_secs(5);
/// What a sweep may take in terms of the run's first, when that allows more than
/// [`PRUNE_PASS_LIMIT`]. The first sweep is the control: it prunes transactions only
/// (every producer still has one), a later one also deletes a batch of producers, each
/// checked against kafka.transactions by its foreign key, and measured up to three times
/// the first on a slow host (4.2 to 5.0 s against 2.4 s before round 16; 6.3 s against
/// 2.0 s once, after a full functional run). An unbounded statement is far beyond it
/// (18.6 s for 40,000 ids).
const PRUNE_PASS_FACTOR: u32 = 4;

/// The terminal-transaction and stale-producer prunes are bounded steps: index-driven
/// (every deleted producer id checks the transactions that reference it through an
/// index on transactions.producer_id), in batches within the pass budget, carrying
/// their progress to the next pass. Without the index each deleted id read the whole
/// kafka.transactions table for its foreign key, so the prune of N ids cost N full
/// scans in one statement (40,000 ids: 18.6 s on the DB thread).
///
/// Asserts: with 100,000 producer ids idle for 11 days, each with a CompleteCommit
/// transaction as old, every sweep returns within 5 s or four times the run's first
/// sweep, whichever is longer (statement_timeout 30 s), and repeated sweeps remove every
/// seeded id and transaction; the first sweep is planned with reltuples = 3 over 706
/// pages of kafka.transactions (analyzed nearly empty, filled since) and starts no
/// sequential scan of it and at least one scan of idx_transactions_terminal (the
/// terminal-transaction prune reads it through that index and deletes by TID: its
/// delete by `transactional_id = ANY (ARRAY(..))` was a sequential scan there, round 16's
/// finding 2, which the time bound alone caught by a margin of about 1.1). And the same
/// for a second such backlog seeded after the first is drained, whose first sweep is
/// planned with reltuples = 0 over the pages of kafka.transactions (a table analyzed with
/// every row dead and filled again) and must also start at least one scan of
/// idx_transactions_producer for each of the 10,000 producers its prune examines.
/// Planned without hash joins, the prune's `NOT EXISTS` against kafka.transactions
/// became a nested loop over one kept scan of the whole table (one index scan, 50
/// million row comparisons, 8 s for the batch, sweeps of 5 to 6 s).
pub async fn test_sweep_prunes_producers_within_its_budget() -> TestResult {
    into_test_result(producer_prune().await)
}

async fn producer_prune() -> SendResult<()> {
    println!("=== Test: the producer prune stays within the pass budget ===\n");
    let db = session().await?;
    db.batch_execute("SET statement_timeout = '30s'")
        .await
        .map_err(boxed)?;
    // The worker's own sweep skips while this session holds the maintenance lock (it is
    // released when the session ends): without it the worker pruned part of the seed
    // between this test's sweeps, or held the lock when the first one started, and "the
    // first sweep" measured either.
    db.execute("SELECT pg_advisory_lock($1)", &[&MAINTENANCE_LOCK_KEY])
        .await
        .map_err(boxed)?;
    // The second backlog is planned from the statistics a drained kafka.transactions can
    // be left with (analyzed with every row dead, then filled again): no rows in the
    // pages it has. Autovacuum is kept off the table for the whole test, so that none
    // started on the first round's dead rows corrects them before the sweep they are for.
    db.batch_execute("ALTER TABLE kafka.transactions SET (autovacuum_enabled = false)")
        .await
        .map_err(boxed)?;
    let result = async {
        let first = producer_prune_round(&db, 1, PruneStatistics::Shrunk, PRUNE_PASS_LIMIT).await?;
        let limit = PRUNE_PASS_LIMIT.max(first * PRUNE_PASS_FACTOR);
        producer_prune_round(&db, 2, PruneStatistics::Emptied, limit).await
    }
    .await;
    db.batch_execute(
        "ALTER TABLE kafka.transactions RESET (autovacuum_enabled);
         ANALYZE kafka.transactions",
    )
    .await
    .map_err(boxed)?;
    result?;
    println!("✅ the prune stayed bounded and drained");
    Ok(())
}

/// The statistics of kafka.transactions a round's first sweep is planned with.
#[derive(Clone, Copy, PartialEq)]
enum PruneStatistics {
    /// reltuples = 3 over 706 pages, the table's own indexes as analyzed: a table
    /// analyzed when nearly empty and filled since, as round 16's finding 2 found it.
    /// The terminal-transaction prune's delete by `transactional_id = ANY (ARRAY(..))`
    /// was then a sequential scan comparing every row with each of 10,000 elements.
    Shrunk,
    /// reltuples = 0 over its pages and its indexes as a vacuum of the emptied table
    /// left them (analyzed with every row dead, then filled again).
    Emptied,
}

/// Seed [`EXPIRING_PRODUCERS`] idle producers with a terminal transaction each and
/// sweep until they are gone, every sweep within [`PRUNE_PASS_LIMIT`]. The first sweep
/// runs with the `statistics` of kafka.transactions (real statistics are put back after
/// it) and must start no sequential scan of the table and at least one scan of
/// idx_transactions_terminal (the terminal-transaction prune reads the table through
/// that index and deletes by TID); with [`PruneStatistics::Emptied`] it must also check
/// its producers against the table by one probe of idx_transactions_producer each. The
/// first sweep may take `first_limit`, the later ones that or [`PRUNE_PASS_FACTOR`]
/// times the first; returns what the first took.
async fn producer_prune_round(
    db: &Client,
    round: u32,
    statistics: PruneStatistics,
    first_limit: Duration,
) -> SendResult<Duration> {
    let prefix = unique("prune");
    // The producers first, analyzed before the transactions that reference them arrive:
    // the transactions' foreign-key check is planned at its first use, and planned
    // against a kafka.producer_ids the statistics call empty it could read the whole
    // table for each of the 100,000 rows (the seed once ran into its statement timeout).
    db.execute(
        "INSERT INTO kafka.producer_ids (producer_id, transactional_id, created_at,
                                         last_active_at)
         SELECT base.id - g, $1 || '-' || g, now() - INTERVAL '11 days',
                now() - INTERVAL '11 days'
         FROM generate_series(1, $2::bigint) AS g,
              -- Explicit negative ids, never issued by the sequence: drawing 100,000
              -- values from it would move the ids later tests are handed far past the
              -- creation-time range the idempotent tests check them against.
              (SELECT -(floor(random() * 1000000)::bigint + 1) * 1000000 AS id) AS base",
        &[&prefix, &EXPIRING_PRODUCERS],
    )
    .await
    .map_err(boxed)?;
    db.batch_execute("ANALYZE kafka.producer_ids")
        .await
        .map_err(boxed)?;
    db.execute(
        "INSERT INTO kafka.transactions (transactional_id, producer_id, producer_epoch, state,
                                         last_updated_at)
         SELECT p.transactional_id, p.producer_id, 0, 'CompleteCommit',
                now() - INTERVAL '11 days'
         FROM kafka.producer_ids p WHERE p.transactional_id LIKE $1 || '-%'",
        &[&prefix],
    )
    .await
    .map_err(boxed)?;
    println!(
        "Round {round}, step 0: {EXPIRING_PRODUCERS} producer ids idle 11 days, each with a \
         terminal transaction"
    );
    let left = || {
        let prefix = &prefix;
        async move {
            db.query_one(
            "SELECT (SELECT count(*) FROM kafka.producer_ids WHERE transactional_id LIKE $1 || '-%'),
                    (SELECT count(*) FROM kafka.transactions WHERE transactional_id LIKE $1 || '-%')",
            &[prefix],
        )
        .await
        .map(|r| (r.get::<_, i64>(0), r.get::<_, i64>(1)))
        .map_err(boxed)
        }
    };

    let (reltuples_set, relpages_set) = match statistics {
        PruneStatistics::Shrunk => ("3", "706"),
        PruneStatistics::Emptied => ("0", "pg_relation_size(oid) / 8192"),
    };
    db.execute(
        &format!(
            "UPDATE pg_class SET reltuples = {reltuples_set}, relpages = {relpages_set}
             WHERE oid = 'kafka.transactions'::regclass"
        ),
        &[],
    )
    .await
    .map_err(boxed)?;
    if statistics == PruneStatistics::Emptied {
        // And its indexes as a vacuum of the emptied table left them.
        db.execute(
            "UPDATE pg_class SET reltuples = 0, relpages = 1
             WHERE oid IN (SELECT indexrelid FROM pg_index
                           WHERE indrelid = 'kafka.transactions'::regclass)",
            &[],
        )
        .await
        .map_err(boxed)?;
    }
    let mut slowest = Duration::ZERO;
    let mut limit = first_limit;
    let mut first = Duration::ZERO;
    for pass in 1..=60 {
        let counted = pass == 1;
        if counted {
            db.batch_execute("BEGIN").await.map_err(boxed)?;
        }
        let t = Instant::now();
        let swept = db
            .query("SELECT * FROM pg_kafka_run_retention_sweep(0, 3600)", &[])
            .await
            .map_err(boxed);
        let took = t.elapsed();
        if counted {
            // The scans this transaction started on the index: the sweep's only use of it
            // here is the producer prune's check of its candidates (no producer is
            // deleted in this sweep, every one still has its transaction).
            let probes = db
                .query_one(
                    "SELECT pg_stat_get_xact_numscans('kafka.idx_transactions_producer'::regclass)",
                    &[],
                )
                .await
                .map(|r| r.get::<_, i64>(0))
                .map_err(boxed);
            // And the terminal-transaction prune's: it reads kafka.transactions only
            // through idx_transactions_terminal and deletes by TID. A sequential scan
            // of it here is the plan of round 16's finding 2 (every row compared with
            // each of 10,000 array elements), which the time bound alone catches only by
            // a thin margin.
            let seq_scans = db
                .query_one(
                    "SELECT coalesce((SELECT seq_scan FROM pg_stat_xact_user_tables
                                      WHERE relid = 'kafka.transactions'::regclass), 0),
                            pg_stat_get_xact_numscans('kafka.idx_transactions_terminal'::regclass)",
                    &[],
                )
                .await
                .map(|r| (r.get::<_, i64>(0), r.get::<_, i64>(1)))
                .map_err(boxed);
            let reltuples = db
                .query_one(
                    "SELECT reltuples FROM pg_class WHERE oid = 'kafka.transactions'::regclass",
                    &[],
                )
                .await
                .map(|r| r.get::<_, f32>(0))
                .map_err(boxed);
            db.batch_execute("COMMIT; ANALYZE kafka.transactions")
                .await
                .map_err(boxed)?;
            let (probes, reltuples) = (probes?, reltuples?);
            let (seq_scans, terminal_scans) = seq_scans?;
            if (reltuples - reltuples_set.parse::<f32>().map_err(boxed)?).abs() > 0.5 {
                return Err(format!(
                    "kafka.transactions had reltuples = {reltuples} after the sweep: something \
                     analyzed it, and the sweep did not run with the statistics under test"
                )
                .into());
            }
            println!(
                "Round {round}: with reltuples = {reltuples_set} over {relpages_set} pages of \
                 kafka.transactions the first sweep started {probes} scans of \
                 idx_transactions_producer, \
                 {terminal_scans} of idx_transactions_terminal and {seq_scans} sequential \
                 scans of the table"
            );
            if seq_scans != 0 || terminal_scans == 0 {
                return Err(format!(
                    "the terminal-transaction prune read kafka.transactions by {seq_scans} \
                     sequential scan(s) and {terminal_scans} scan(s) of \
                     idx_transactions_terminal: not through the index"
                )
                .into());
            }
            if statistics == PruneStatistics::Emptied && probes < PRUNE_BATCH {
                return Err(format!(
                    "the producer prune checked a batch of {PRUNE_BATCH} producers against \
                     kafka.transactions with {probes} scans of idx_transactions_producer: not \
                     one probe for each"
                )
                .into());
            }
        }
        swept?;
        slowest = slowest.max(took);
        let now = left().await?;
        if took >= limit {
            return Err(format!(
                "round {round}: sweep {pass} with the prune backlog took {took:?} (limit \
                 {limit:?}), left {now:?}"
            )
            .into());
        }
        if pass == 1 {
            println!("Round {round}, step 1: first sweep took {took:?}, left {now:?}");
            first = took;
            limit = first_limit.max(first * PRUNE_PASS_FACTOR);
        }
        if now == (0, 0) {
            println!(
                "Round {round}, step 2: every seeded id and transaction gone after {pass} \
                 sweep(s), the slowest {slowest:?} (limit {limit:?})"
            );
            return Ok(first);
        }
    }
    Err(format!(
        "round {round}: seeded rows left after 60 sweeps: {:?}",
        left().await?
    )
    .into())
}

/// The server's pass budget setting, and its `postgresql.auto.conf` entry if any.
/// Read on a new session, which starts with the reloaded configuration.
async fn budget_now() -> SendResult<(String, Option<String>)> {
    let check = session().await?;
    let setting: String = check
        .query_one(
            "SELECT setting FROM pg_settings WHERE name = $1",
            &[&PASS_BUDGET_GUC],
        )
        .await
        .map_err(boxed)?
        .get(0);
    let entry: Option<String> = check
        .query_opt(
            "SELECT setting FROM pg_file_settings
             WHERE name = $1 AND sourcefile LIKE '%postgresql.auto.conf'
             ORDER BY seqno DESC LIMIT 1",
            &[&PASS_BUDGET_GUC],
        )
        .await
        .map_err(boxed)?
        .map(|r| r.get(0));
    Ok((setting, entry))
}

/// The tests above rely on `SystemGucGuard` putting `ALTER SYSTEM` settings back: a
/// pass budget left at 0 would change every later sweep of the run.
///
/// Asserts: a guard restored explicitly, and one dropped by a panicking task, leave the
/// pass budget at its default with no `postgresql.auto.conf` entry; a guard over an
/// earlier `ALTER SYSTEM` value (7) restores that value rather than resetting it.
pub async fn test_system_guc_guard_restores_on_every_path() -> TestResult {
    into_test_result(guard_paths().await)
}

async fn guard_paths() -> SendResult<()> {
    println!("=== Test: SystemGucGuard restores the setting on every path ===\n");
    let db = session().await?;
    let (default, entry) = budget_now().await?;
    if entry.is_some() {
        return Err(
            format!("{PASS_BUDGET_GUC} already has an ALTER SYSTEM entry {entry:?}").into(),
        );
    }

    pass_budget(&db, "0").await?.restore().await?;
    let after = budget_now().await?;
    println!("Step 1: after restore(): {after:?}");
    if after != (default.clone(), None) {
        return Err(format!("restore() left {after:?}, expected ({default:?}, None)").into());
    }

    let guard = pass_budget(&db, "0").await?;
    let panicked = tokio::spawn(async move {
        let _guard = guard;
        panic!("a failed assert with the guard held");
    })
    .await;
    if panicked.is_ok() {
        return Err("the task was expected to panic".into());
    }
    let after = budget_now().await?;
    println!("Step 2: after a panic with the guard held: {after:?}");
    if after != (default.clone(), None) {
        return Err(format!("the drop left {after:?}, expected ({default:?}, None)").into());
    }

    let outer = pass_budget(&db, "7").await?;
    pass_budget(&db, "0").await?.restore().await?;
    let after = budget_now().await?;
    println!("Step 3: a guard over an earlier value 7: {after:?}");
    outer.restore().await?;
    if after != ("7".to_string(), Some("7".to_string())) {
        return Err(format!("the inner guard left {after:?}, expected 7").into());
    }
    let after = budget_now().await?;
    if after != (default.clone(), None) {
        return Err(format!("the outer guard left {after:?}, expected ({default:?}, None)").into());
    }
    println!("✅ every path restored the setting");
    Ok(())
}

/// Kept leaves for the trim test: each holds an infinite-retention topic (so it stays)
/// and a long-window topic wholly expired (so that topic's rows must be trimmed).
const KEPT_LEAVES: i32 = 5;

/// A probe finds a trim (a long-window topic's expired rows in a leaf a longer or
/// infinite topic keeps), and the expiry step does it; when the trim existed only in the
/// pass whose probe reached that leaf, the probes (rotating over the leaves) and row
/// expiry (rotating over its (topic, leaf) items, here the short-window topic's in every
/// leaf) had to meet in the same pass, and on a spent budget they phase-locked: the
/// trim of a leaf came round only after many rotations, or never. A found trim is now
/// kept until its delete is done.
///
/// Asserts: with the pass budget at 0, five past leaves each holding rows of an
/// infinite-retention topic and of a topic with a one-partition-width window (wholly
/// expired there), and a 1 s retention topic (expired row by row in every leaf), repeated
/// sweeps remove the long-window topic's rows from every leaf within the bound of the
/// sweep's guarantee (one rotation of the probes plus one of the expiry items, plus
/// slack), and keep the infinite topic's rows.
pub async fn test_sweep_trims_reach_every_kept_leaf() -> TestResult {
    into_test_result(kept_leaf_trims().await)
}

async fn kept_leaf_trims() -> SendResult<()> {
    println!("=== Test: found trims reach every kept leaf on a spent budget ===\n");
    let db = session().await?;
    db.batch_execute("SET statement_timeout = '30s'")
        .await
        .map_err(boxed)?;
    let width_ms: i64 = db
        .query_one(
            "SELECT current_setting('pg_kafka.message_partition_minutes')::bigint * 60000",
            &[],
        )
        .await
        .map_err(boxed)?
        .get(0);
    // Created in this order, so the long topic's items sort after the short one's.
    let short = create_topic(&db, &unique("trim-short"), 1000).await?;
    let long = create_topic(&db, &unique("trim-long"), width_ms).await?;
    let forever = create_topic(&db, &unique("trim-forever"), -1).await?;
    let base_hour: i32 = db
        .query_one("SELECT (random() * 8000)::int", &[])
        .await
        .map_err(boxed)?
        .get(0);
    // The worker's sweep skips while this session holds the lock (the test's sweeps
    // re-enter it): the trims are this test's passes' to find and do.
    let mut hold = MaintenanceHold::take(&db).await?;
    let mut leaves = Vec::new();
    for k in 0..KEPT_LEAVES {
        leaves.push(hour_leaf(&db, &hold, base_hour + k).await?);
        fill_leaf(&db, forever, base_hour + k, i64::from(k) * 3, 3).await?;
        fill_leaf(&db, long, base_hour + k, i64::from(k) * 3, 3).await?;
    }
    println!(
        "Step 0: {KEPT_LEAVES} past leaves from {} with an infinite and a long-window topic",
        leaves[0]
    );

    let budget = pass_budget(&db, "0").await?;
    let result: SendResult<()> = async {
        // The bound: probe candidates (every past leaf) plus the expiry items (every
        // row-level topic's leaves in scope, plus one trim per kept leaf).
        let bound: i64 = db
            .query_one(
                "SELECT (SELECT count(*) FROM kafka.message_partitions()
                         WHERE NOT is_default AND upper_bound <= now())
                      + (SELECT count(*) FROM kafka.topics t, kafka.message_partitions() l
                         WHERE t.retention_ms >= 0 AND t.retention_ms < $1 AND NOT l.is_default
                           AND (l.lower_bound IS NULL
                                OR l.lower_bound < now() - t.retention_ms * INTERVAL '1 ms'))
                      + $2::bigint",
                &[&width_ms, &i64::from(KEPT_LEAVES)],
            )
            .await
            .map_err(boxed)?
            .get(0);
        let passes = bound + 4;
        let left = || async {
            db.query_one(
                "SELECT count(*) FROM kafka.messages WHERE topic_id = $1",
                &[&long],
            )
            .await
            .map(|r| r.get::<_, i64>(0))
            .map_err(boxed)
        };
        let mut done_after = None;
        for pass in 1..=passes {
            db.query("SELECT * FROM pg_kafka_run_retention_sweep(0, 3600)", &[])
                .await
                .map_err(boxed)?;
            if left().await? == 0 {
                done_after = Some(pass);
                break;
            }
        }
        let Some(pass) = done_after else {
            let per_leaf = db
                .query(
                    "SELECT tableoid::regclass::text, count(*) FROM kafka.messages
                     WHERE topic_id = $1 GROUP BY 1 ORDER BY 1",
                    &[&long],
                )
                .await
                .map_err(boxed)?
                .iter()
                .map(|r| format!("{} {}", r.get::<_, String>(0), r.get::<_, i64>(1)))
                .collect::<Vec<_>>();
            return Err(format!(
                "long-window rows still in {per_leaf:?} after {passes} sweeps (bound {bound})"
            )
            .into());
        };
        println!("Step 1: every kept leaf trimmed after {pass} sweep(s) (bound {bound})");
        let kept: i64 = db
            .query_one(
                "SELECT count(*) FROM kafka.messages WHERE topic_id = $1",
                &[&forever],
            )
            .await
            .map_err(boxed)?
            .get(0);
        if kept != i64::from(KEPT_LEAVES) * 3 {
            return Err(format!("the infinite-retention rows must stay: {kept} left").into());
        }
        Ok(())
    }
    .await;
    let restored = budget.restore().await;
    for leaf in &leaves {
        db.query(
            "SELECT dropped FROM kafka.drop_message_partition($1::text::regclass,
                                                              ARRAY[$2::int, $3::int, $4::int])",
            &[leaf, &short, &long, &forever],
        )
        .await
        .map_err(boxed)?;
    }
    db.execute(
        "DELETE FROM kafka.topics WHERE id = ANY($1)",
        &[&vec![short, long, forever]],
    )
    .await
    .map_err(boxed)?;
    hold.release(&db).await?;
    result?;
    restored?;
    println!("✅ every found trim was done");
    Ok(())
}

/// Idle producer ids for the prune-plan test: enough that reading kafka.producer_ids
/// whole is far more than a batch's index probes.
const IDLE_PRODUCERS: i64 = 220_000;
/// Producer ids with a transaction row each (recent, so kept): a kafka.transactions the
/// prune's anti-join must probe, not read whole.
const TRANSACTIONAL_PRODUCERS: i64 = 50_000;
/// Tuples a sweep may read sequentially from each of the producer tables: far below
/// either table, above what other tests' leftovers in a small table cost.
const MAX_SEQ_TUPLES: i64 = 20_000;

/// The stale-producer prune probes indexes: each batch names its candidates through an
/// array, so the delete reaches kafka.producer_ids through its primary key and each
/// candidate's transaction and sequence rows through idx_transactions_producer and the
/// sequences' primary key. Joined to the candidates instead, the planner hashed them and
/// read kafka.producer_ids and kafka.transactions whole for every batch (220,000 ids:
/// 115 ms a batch), so a statement cost O(table), not O(batch).
///
/// Asserts: with 220,000 producer ids idle for 11 days (no transaction or sequence rows)
/// and 50,000 recent ids with a transaction row each, analyzed, one sweep (in a
/// transaction, read through `pg_stat_xact_user_tables`) deletes idle ids and reads at
/// most 20,000 tuples sequentially from each of kafka.producer_ids, kafka.transactions
/// and kafka.producer_sequences.
pub async fn test_sweep_producer_prune_reads_through_indexes() -> TestResult {
    into_test_result(producer_prune_plan().await)
}

async fn producer_prune_plan() -> SendResult<()> {
    println!("=== Test: the producer prune reads through indexes ===\n");
    let db = session().await?;
    db.batch_execute("SET statement_timeout = '120s'")
        .await
        .map_err(boxed)?;
    let prefix = unique("prune-plan");
    // Explicit negative ids, never issued by the sequence (see the prune test above).
    let base: i64 = db
        .query_one(
            "SELECT -(floor(random() * 1000000)::bigint + 1) * 1000000",
            &[],
        )
        .await
        .map_err(boxed)?
        .get(0);
    let result: SendResult<()> = async {
        db.execute(
            "INSERT INTO kafka.producer_ids (producer_id, created_at, last_active_at)
             SELECT $1::bigint - g, now() - INTERVAL '11 days', now() - INTERVAL '11 days'
             FROM generate_series(1, $2::bigint) AS g",
            &[&base, &IDLE_PRODUCERS],
        )
        .await
        .map_err(boxed)?;
        db.execute(
            "WITH p AS (
                 INSERT INTO kafka.producer_ids (producer_id, transactional_id, created_at,
                                                 last_active_at)
                 SELECT $1::bigint - $3::bigint - g, $2 || '-' || g, now(), now()
                 FROM generate_series(1, $4::bigint) AS g
                 RETURNING producer_id, transactional_id)
             INSERT INTO kafka.transactions (transactional_id, producer_id, producer_epoch, state)
             SELECT transactional_id, producer_id, 0, 'Empty' FROM p",
            &[&base, &prefix, &IDLE_PRODUCERS, &TRANSACTIONAL_PRODUCERS],
        )
        .await
        .map_err(boxed)?;
        db.batch_execute(
            "ANALYZE kafka.producer_ids; ANALYZE kafka.transactions;
             ANALYZE kafka.producer_sequences;",
        )
        .await
        .map_err(boxed)?;
        println!(
            "Step 0: {IDLE_PRODUCERS} idle producer ids, {TRANSACTIONAL_PRODUCERS} recent ones \
             with a transaction each"
        );

        db.batch_execute("BEGIN").await.map_err(boxed)?;
        let rows = db
            .query(
                "SELECT category, deleted FROM pg_kafka_run_retention_sweep(0, 3600)",
                &[],
            )
            .await
            .map_err(boxed)?;
        let read = db
            .query(
                "SELECT relname::text, COALESCE(seq_tup_read, 0)::bigint
                 FROM pg_stat_xact_user_tables
                 WHERE schemaname = 'kafka'
                   AND relname IN ('producer_ids', 'transactions', 'producer_sequences')
                 ORDER BY 1",
                &[],
            )
            .await
            .map_err(boxed)?;
        db.batch_execute("COMMIT").await.map_err(boxed)?;
        let pruned = rows
            .iter()
            .find(|r| r.get::<_, String>(0) == "stale_producers")
            .map_or(0, |r| r.get::<_, i64>(1));
        let read: Vec<(String, i64)> = read.iter().map(|r| (r.get(0), r.get(1))).collect();
        println!("Step 1: one sweep pruned {pruned} ids; sequential tuples read {read:?}");
        if pruned == 0 {
            return Err("the sweep pruned no idle producer id".into());
        }
        if let Some((table, n)) = read.iter().find(|(_, n)| *n > MAX_SEQ_TUPLES) {
            return Err(format!("the sweep read {n} tuples of kafka.{table} sequentially").into());
        }
        Ok(())
    }
    .await;
    db.execute(
        "DELETE FROM kafka.transactions WHERE transactional_id LIKE $1 || '-%'",
        &[&prefix],
    )
    .await
    .map_err(boxed)?;
    db.execute(
        "DELETE FROM kafka.producer_ids
         WHERE producer_id BETWEEN $1::bigint - $2::bigint AND $1::bigint - 1",
        &[&base, &(IDLE_PRODUCERS + TRANSACTIONAL_PRODUCERS)],
    )
    .await
    .map_err(boxed)?;
    result?;
    println!("✅ the prune read through its indexes");
    Ok(())
}

/// A drop found in one sweep and deferred (here because a reader holds kafka.messages
/// past the drop's lock wait) is done by a later sweep only if retention still expires
/// every topic of the leaf then. `kafka.drop_message_partition` re-checks the leaf's
/// topics against the expired set it is given, not against retention, so a found drop
/// kept across a raised window dropped the leaf with rows the new window keeps.
///
/// Asserts: with the pass budget at 0, the oldest past leaf holding only rows of a
/// one-day topic (wider than the leaf, so only a whole-leaf drop removes them) and the
/// next one rows of an infinite topic (so the next probe goes there), and the worker's
/// sweep held off by the maintenance lock, a sweep behind a reader tries the drop (it
/// waits for the reader's lock) and drops nothing; after the topic's retention is made
/// infinite and the reader ends, the next sweep keeps the leaf and all of its rows.
pub async fn test_sweep_forgets_a_deferred_drop_when_retention_is_raised() -> TestResult {
    into_test_result(deferred_drop_after_raise().await)
}

/// Rows of the deferred-drop test's topic in its leaf.
const DEFERRED_ROWS: i64 = 10;
/// The deferred-drop test's window before it is raised: wider than its one-hour leaf, so
/// the leaf's rows are not expired row by row, and long past for a leaf before 2000.
const ONE_DAY_MS: i64 = 86_400_000;

async fn deferred_drop_after_raise() -> SendResult<()> {
    println!("=== Test: a deferred leaf drop is re-checked against raised retention ===\n");
    let db = session().await?;
    db.batch_execute("SET statement_timeout = '30s'")
        .await
        .map_err(boxed)?;
    // Held from before the leaves exist until they are gone: the worker's own sweep
    // (every 60 s) skips while this session holds it, so it can neither drop the
    // expired leaf before the reader holds its lock nor do the deferred drop; this
    // session's sweeps re-enter it.
    let mut hold = MaintenanceHold::take(&db).await?;
    let mut made = DeferredDropFixture::default();
    let result = deferred_drop_steps(&db, &hold, &mut made).await;
    let cleaned = made.cleanup(&db).await;
    let unlocked = hold.release(&db).await;
    result?;
    cleaned?;
    unlocked?;
    println!("✅ the deferred drop was re-checked and the leaf kept");
    Ok(())
}

/// What the deferred-drop test created, for its cleanup on every path.
#[derive(Default)]
struct DeferredDropFixture {
    topics: Vec<i32>,
    leaves: Vec<String>,
}

impl DeferredDropFixture {
    async fn cleanup(&self, db: &Client) -> SendResult<()> {
        db.execute(
            "DELETE FROM kafka.messages WHERE topic_id = ANY($1)",
            &[&self.topics],
        )
        .await
        .map_err(boxed)?;
        for l in &self.leaves {
            db.query(
                "SELECT dropped FROM kafka.drop_message_partition(to_regclass($1), '{}')",
                &[l],
            )
            .await
            .map_err(boxed)?;
        }
        db.execute(
            "DELETE FROM kafka.topics WHERE id = ANY($1)",
            &[&self.topics],
        )
        .await
        .map_err(boxed)?;
        Ok(())
    }
}

async fn deferred_drop_steps(
    db: &Client,
    hold: &MaintenanceHold,
    made: &mut DeferredDropFixture,
) -> SendResult<()> {
    let raised = create_topic(db, &unique("deferred-raised"), ONE_DAY_MS).await?;
    made.topics.push(raised);
    let forever = create_topic(db, &unique("deferred-forever"), -1).await?;
    made.topics.push(forever);
    // Before 2000, so these are the oldest leaves and the first probes reach them.
    let hour: i32 = db
        .query_one("SELECT -2 - (random() * 8000)::int", &[])
        .await
        .map_err(boxed)?
        .get(0);
    let leaf = hour_leaf(db, hold, hour).await?;
    made.leaves.push(leaf.clone());
    let next = hour_leaf(db, hold, hour + 1).await?;
    made.leaves.push(next.clone());
    fill_leaf(db, raised, hour, 0, DEFERRED_ROWS).await?;
    fill_leaf(db, forever, hour + 1, 0, DEFERRED_ROWS).await?;
    println!(
        "Step 0: {leaf} holds {DEFERRED_ROWS} rows of a one-day topic, {next} an infinite one's"
    );

    let budget = pass_budget(db, "0").await?;
    let reader = session().await?;
    let watcher = session().await?;
    let result: SendResult<()> = async {
        reader
            .batch_execute("BEGIN; SELECT count(*) FROM kafka.messages")
            .await
            .map_err(boxed)?;
        let pid: i32 = db
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .map_err(boxed)?
            .get(0);
        // The drop is found only if the sweep waits for the reader's lock: watch for
        // that wait while the sweep runs, so the step cannot pass on a sweep that never
        // tried the drop.
        let (dropped, waited) = tokio::join!(dropped_partitions(db), async {
            for _ in 0..80 {
                let waiting: bool = watcher
                    .query_one(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks
                                        WHERE pid = $1 AND NOT granted
                                          AND mode = 'AccessExclusiveLock')",
                        &[&pid],
                    )
                    .await
                    .map_err(boxed)?
                    .get(0);
                if waiting {
                    return SendResult::Ok(true);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok(false)
        });
        let dropped = dropped?;
        if !waited? {
            return Err(format!("the sweep never waited to drop {leaf} behind the reader").into());
        }
        if dropped != 0 || !leaf_exists(db, &leaf).await? {
            return Err(format!("{leaf} must not be dropped behind the reader").into());
        }
        println!("Step 1: the sweep behind the reader found the drop and could not do it");

        db.execute(
            "UPDATE kafka.topics SET retention_ms = -1 WHERE id = $1",
            &[&raised],
        )
        .await
        .map_err(boxed)?;
        reader.batch_execute("ROLLBACK").await.map_err(boxed)?;
        println!("Step 2: retention made infinite, then the reader ended");

        let dropped = dropped_partitions(db).await?;
        let rows: i64 = if leaf_exists(db, &leaf).await? {
            db.query_one(&format!("SELECT count(*) FROM {leaf}"), &[])
                .await
                .map_err(boxed)?
                .get(0)
        } else {
            0
        };
        println!("Step 3: the next sweep dropped {dropped}; {leaf} holds {rows} rows");
        if rows != DEFERRED_ROWS {
            return Err(format!(
                "{leaf} holds {rows} rows: all {DEFERRED_ROWS} must be kept once its topic's \
                 retention is infinite"
            )
            .into());
        }
        Ok(())
    }
    .await;
    // The reader's lock would block the cleanup's drops.
    let ended = reader.batch_execute("ROLLBACK").await.map_err(boxed);
    let restored = budget.restore().await;
    result?;
    ended?;
    restored?;
    Ok(())
}
