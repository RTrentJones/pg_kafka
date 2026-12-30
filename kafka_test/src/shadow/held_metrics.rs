//! Shadow tests of a `kafka.shadow_metrics` row held by another session.
//!
//! The per-partition counters are shared rows: an operator's `SELECT ... FOR UPDATE`
//! (or `UPDATE`, `LOCK TABLE`, `VACUUM FULL`) in an open transaction holds one. No
//! client request writes them (a Produce or an EndTxn commit to a sampled topic only
//! counts its sampled-out records in memory), and the outbox tick folds the counts in
//! with rows it can lock, leaving a held row's counts for a later tick.

use crate::common::{create_db_client, create_producer, create_transactional_producer, TestResult};
use crate::setup::TestContext;
use rdkafka::producer::{FutureRecord, Producer};
use std::time::{Duration, Instant};
use tokio_postgres::Client;

use super::external_client::verify_external_kafka_ready;
use super::helpers::{enable_shadow_mode, ShadowMode, ShadowTopicConfig, SyncMode, WriteMode};

/// Records produced per step: at 50 % routing some of each step's are sampled out.
const RECORDS: i64 = 20;

/// `(messages_skipped, messages_forwarded)` of the topic's partition 0, and how many
/// of its records have an outbox row.
async fn counts(db: &Client, topic_id: i32) -> Result<(i64, i64, i64), Box<dyn std::error::Error>> {
    let row = db
        .query_one(
            "SELECT COALESCE((SELECT messages_skipped FROM kafka.shadow_metrics
                              WHERE topic_id = $1 AND partition_id = 0), 0),
                    COALESCE((SELECT messages_forwarded FROM kafka.shadow_metrics
                              WHERE topic_id = $1 AND partition_id = 0), 0),
                    (SELECT count(*) FROM kafka.shadow_tracking WHERE topic_id = $1)",
            &[&topic_id],
        )
        .await?;
    Ok((row.get(0), row.get(1), row.get(2)))
}

/// A held `kafka.shadow_metrics` row fails no client request and stalls nothing.
///
/// The sampled-out records of a Produce, and of an EndTxn commit, were counted by an
/// `INSERT ... ON CONFLICT DO UPDATE` of the partition's metrics row in the request's
/// own subtransaction: while another session held that row, the request waited
/// `pg_kafka.worker_lock_timeout_ms` (5 s) on the DB thread, then failed with
/// UNKNOWN_SERVER_ERROR, and every request queued behind it waited too. The delivery
/// acks' upsert of the same row also failed every tick, so no ack of any topic was
/// applied while the row was held.
///
/// Asserts, with partition 0's metrics row of a 50 % async shadow topic held
/// `FOR UPDATE` by another session: 20 Produce requests (one record each) are each
/// answered successfully within 1.5 s; a transaction of 20 records commits within
/// 3 s; the records routing selected are forwarded (their outbox rows marked
/// delivered) within 10 s. After the holder commits, `messages_skipped` reaches the
/// number of records without an outbox row (40 in all) and `messages_forwarded` the
/// number with one, within 5 s.
pub async fn test_shadow_held_metrics_row_fails_no_request() -> TestResult {
    println!("=== Test: a held kafka.shadow_metrics row fails no request ===\n");
    let ctx = TestContext::new().await?;
    let topic = ctx.unique_topic("held-metrics").await;
    verify_external_kafka_ready().await?;
    enable_shadow_mode(
        ctx.db(),
        &topic,
        &ShadowTopicConfig {
            mode: ShadowMode::Shadow,
            forward_percentage: 50,
            external_topic_name: None,
            sync_mode: SyncMode::Async,
            write_mode: WriteMode::DualWrite,
        },
    )
    .await?;
    let topic_id: i32 = ctx
        .db()
        .query_one("SELECT id FROM kafka.topics WHERE name = $1", &[&topic])
        .await?
        .get(0);
    // Warm the topic up (metadata, the producer's connection) before holding anything.
    let producer = create_producer()?;
    producer
        .send(
            FutureRecord::to(&topic).key("warm").payload("up"),
            Duration::from_secs(10),
        )
        .await
        .map_err(|(e, _)| e)?;
    let txn_producer = create_transactional_producer(&format!("{topic}-txn"))?;
    txn_producer.init_transactions(Duration::from_secs(10))?;
    // Wait until the warm-up record's count (skipped, or forwarded) is in.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (skipped, forwarded, _) = counts(ctx.db(), topic_id).await?;
        if skipped + forwarded >= 1 {
            break;
        }
        if Instant::now() >= deadline {
            return Err("the warm-up record was never counted in kafka.shadow_metrics".into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (skipped_before, forwarded_before, queued_before) = counts(ctx.db(), topic_id).await?;
    println!(
        "Step 1: warm-up record counted (skipped {skipped_before}, forwarded {forwarded_before})"
    );

    let holder = create_db_client().await?;
    holder
        .batch_execute("SET statement_timeout = '60s'")
        .await?;
    holder.batch_execute("BEGIN").await?;
    let held = holder
        .query(
            "SELECT * FROM kafka.shadow_metrics WHERE topic_id = $1 AND partition_id = 0 \
             FOR UPDATE",
            &[&topic_id],
        )
        .await?
        .len();
    assert_eq!(held, 1, "the partition's metrics row must exist to be held");
    println!("Step 2: another session holds the partition's kafka.shadow_metrics row");

    let result = async {
        let mut slowest = Duration::ZERO;
        for i in 0..RECORDS {
            let started = Instant::now();
            let sent = producer
                .send(
                    FutureRecord::to(&topic)
                        .key(format!("k{i}").as_bytes())
                        .payload("x"),
                    Duration::from_secs(30),
                )
                .await;
            let took = started.elapsed();
            sent.map_err(|(e, _)| format!("Produce {i} failed after {took:?}: {e}"))?;
            slowest = slowest.max(took);
        }
        println!("Step 3: {RECORDS} Produce requests answered, slowest {slowest:?}");
        assert!(
            slowest < Duration::from_millis(1500),
            "a Produce to a sampled topic must not wait for a held metrics row ({slowest:?})"
        );

        let started = Instant::now();
        txn_producer.begin_transaction()?;
        for i in 0..RECORDS {
            txn_producer
                .send(
                    FutureRecord::to(&topic)
                        .key(format!("t{i}").as_bytes())
                        .payload("x"),
                    Duration::from_secs(30),
                )
                .await
                .map_err(|(e, _)| e)?;
        }
        txn_producer
            .commit_transaction(Duration::from_secs(30))
            .map_err(|e| format!("EndTxn commit failed after {:?}: {e}", started.elapsed()))?;
        let took = started.elapsed();
        println!("Step 4: a transaction of {RECORDS} records committed in {took:?}");
        assert!(
            took < Duration::from_secs(3),
            "an EndTxn commit to a sampled topic must not wait for a held metrics row ({took:?})"
        );

        // The records routing selected are forwarded and their acks applied.
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let pending: i64 = ctx
                .db()
                .query_one(
                    "SELECT count(*) FROM kafka.shadow_tracking
                     WHERE topic_id = $1 AND external_offset IS NULL",
                    &[&topic_id],
                )
                .await?
                .get(0);
            if pending == 0 {
                break;
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "{pending} outbox row(s) still not marked delivered while the metrics \
                     row is held"
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        println!("Step 5: the selected records were forwarded while the row was held");
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await
    .map_err(|e| e.to_string());

    holder.batch_execute("COMMIT").await?;
    println!("Step 6: the holder committed");
    result?;

    // Every record is either queued (an outbox row) or counted skipped, once.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (skipped, forwarded, queued) = counts(ctx.db(), topic_id).await?;
        let new_skipped = skipped - skipped_before;
        let new_queued = queued - queued_before;
        let new_forwarded = forwarded - forwarded_before;
        if new_skipped + new_queued == 2 * RECORDS && new_forwarded == new_queued {
            println!(
                "Step 7: {new_skipped} skipped and {new_forwarded} forwarded counted after the \
                 release"
            );
            assert!(new_skipped > 0, "50 % routing must skip some records");
            break;
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "after the release: {new_skipped} skipped + {new_queued} queued != {} \
                 records, or {new_forwarded} forwarded != {new_queued} queued",
                2 * RECORDS
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// Partitions of the mostly-held topic: one write's chunk is 1 000 partitions, so its
/// rows and the sync topic's fill a chunk together.
const HELD_PARTITIONS: i32 = 999;
/// Sync Produce requests per measured window.
const SYNC_SENDS: usize = 150;
/// The DB thread's CPU over the held window may be this many thousandths of the larger
/// control's, plus [`HELD_EXTRA_TICKS`]. Measured on a dirty PG16 cluster (150 sync
/// requests, ticks of 1/100 s): with every tick probing the held rows, held 141-168
/// against controls of 89-108 (1.54-1.58x); with them left out for a pause, held 97-128
/// against 101-123 (0.96-1.04x).
const HELD_CPU_PERMILLE: u64 = 1_300;
/// Clock ticks (1/100 s) the held window may add beyond the factor: the held rows are
/// still probed about once a second (about 7 ms for 999 rows).
const HELD_EXTRA_TICKS: u64 = 5;

/// CPU time (user + system, in clock ticks of 1/100 s) used by thread `tid` of `pid`
/// (the worker's main thread is the DB thread, `tid == pid`), or `None` when its
/// /proc entry is not readable here (the DB runs elsewhere).
fn thread_cpu_ticks(pid: i32, tid: i32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/task/{tid}/stat")).ok()?;
    let rest = stat.rsplit_once(')')?.1;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    Some(fields.get(11)?.parse::<u64>().ok()? + fields.get(12)?.parse::<u64>().ok()?)
}

/// `SYNC_SENDS` sync Produce requests, one at a time; returns the DB thread's CPU ticks
/// over them (`None`: not readable) and how long they took.
async fn sync_window(
    producer: &rdkafka::producer::FutureProducer,
    topic: &str,
    pid: i32,
) -> Result<(Option<u64>, Duration), Box<dyn std::error::Error>> {
    let cpu_before = thread_cpu_ticks(pid, pid);
    let started = Instant::now();
    for i in 0..SYNC_SENDS {
        producer
            .send(
                FutureRecord::to(topic)
                    .key(format!("s{i}").as_bytes())
                    .payload("x"),
                Duration::from_secs(30),
            )
            .await
            .map_err(|(e, _)| e)?;
    }
    let took = started.elapsed();
    let cpu_after = thread_cpu_ticks(pid, pid);
    Ok((cpu_before.zip(cpu_after).map(|(b, a)| a - b), took))
}

/// `(sum of messages_skipped, rows)` of a topic's kafka.shadow_metrics rows.
async fn skipped_rows(
    db: &Client,
    topic_id: i32,
) -> Result<(i64, i64), Box<dyn std::error::Error>> {
    let row = db
        .query_one(
            "SELECT COALESCE(SUM(messages_skipped), 0)::bigint, count(*)
             FROM kafka.shadow_metrics WHERE topic_id = $1",
            &[&topic_id],
        )
        .await?;
    Ok((row.get(0), row.get(1)))
}

/// One record to each partition of `topic`, sampled out (1 % routing).
async fn one_per_partition(
    producer: &rdkafka::producer::FutureProducer,
    topic: &str,
    partitions: i32,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut sent = Vec::new();
    for p in 0..partitions {
        sent.push(
            producer
                .send_result(
                    FutureRecord::to(topic)
                        .partition(p)
                        .key("sampled-out")
                        .payload("x"),
                )
                .map_err(|(e, _)| e)?,
        );
    }
    for delivery in sent {
        delivery.await?.map_err(|(e, _)| e)?;
    }
    Ok(())
}

/// Wait until a topic's metrics rows read `expected`.
async fn wait_skipped(
    db: &Client,
    topic_id: i32,
    expected: (i64, i64),
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let found = skipped_rows(db, topic_id).await?;
        if found == expected {
            return Ok(());
        }
        if found.0 > expected.0 || Instant::now() >= deadline {
            return Err(
                format!("kafka.shadow_metrics reads {found:?}, expected {expected:?}").into(),
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Rows held beside counts that keep flowing cost the DB thread little.
///
/// A write of the counts locks each partition's row `FOR UPDATE SKIP LOCKED`; a write
/// that found every row held paused for a second, but one that also wrote a free
/// partition did not, so with most of a chunk's rows held and one partition's counts
/// flowing, every tick probed the held rows again (999 rows, about 7 ms; round 18:
/// plain Produce lost 13-31 % of its throughput, p99 21 -> 34 ms). A held row is now
/// left out of the writes for a pause after it was found held.
///
/// Asserts, with the 999 rows of a 999-partition topic held `FOR UPDATE` by another
/// session and a count waiting for each, that the DB thread's CPU over 150 sync Produce
/// requests to another topic (each acked by the external broker: an outbox tick that
/// writes that topic's count) is at most 1.3 times that over the same
/// requests in the larger of two controls measured in the same run without the hold
/// (before and after), plus HELD_EXTRA_TICKS; and that after the release every count is
/// written exactly once. Skips the CPU check when the worker's /proc entry is not
/// readable.
pub async fn test_shadow_mostly_held_metrics_rows_cost_the_db_thread_little() -> TestResult {
    println!("=== Test: rows held beside flowing counts cost the DB thread little ===\n");
    let ctx = TestContext::new().await?;
    verify_external_kafka_ready().await?;
    let db = ctx.db();
    let sync_topic = ctx.unique_topic("held-cost-sync").await;
    enable_shadow_mode(
        db,
        &sync_topic,
        &ShadowTopicConfig {
            mode: ShadowMode::Shadow,
            forward_percentage: 100,
            external_topic_name: None,
            sync_mode: SyncMode::Sync,
            write_mode: WriteMode::DualWrite,
        },
    )
    .await?;
    let held_topic = ctx.unique_topic("held-cost-rows").await;
    db.execute(
        "INSERT INTO kafka.topics (name, partitions) VALUES ($1, $2)",
        &[&held_topic, &HELD_PARTITIONS],
    )
    .await?;
    enable_shadow_mode(
        db,
        &held_topic,
        &ShadowTopicConfig {
            mode: ShadowMode::Shadow,
            forward_percentage: 1,
            external_topic_name: None,
            sync_mode: SyncMode::Async,
            write_mode: WriteMode::DualWrite,
        },
    )
    .await?;
    let held_id: i32 = db
        .query_one(
            "SELECT id FROM kafka.topics WHERE name = $1",
            &[&held_topic],
        )
        .await?
        .get(0);
    let pid: i32 = db
        .query_one(
            "SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_kafka_listener'",
            &[],
        )
        .await?
        .get(0);

    let bulk = create_producer()?;
    one_per_partition(&bulk, &held_topic, HELD_PARTITIONS).await?;
    let n = i64::from(HELD_PARTITIONS);
    wait_skipped(db, held_id, (n, n)).await?;
    println!("Step 1: {HELD_PARTITIONS} rows of the held topic exist");

    let sync = create_producer()?;
    // Warm up the sync topic (metadata, its metrics row), then the first control.
    let _ = sync_window(&sync, &sync_topic, pid).await?;
    let (control1, took) = sync_window(&sync, &sync_topic, pid).await?;
    println!(
        "Step 2: control: DB thread {control1:?} ticks over {SYNC_SENDS} sync requests in {took:?}"
    );

    let holder = create_db_client().await?;
    holder
        .batch_execute("SET statement_timeout = '120s'")
        .await?;
    holder.batch_execute("BEGIN").await?;
    let held = holder
        .query(
            "SELECT 1 FROM kafka.shadow_metrics WHERE topic_id = $1 FOR UPDATE",
            &[&held_id],
        )
        .await?
        .len();
    assert_eq!(held, usize::try_from(HELD_PARTITIONS)?, "every row held");
    let measured = async {
        one_per_partition(&bulk, &held_topic, HELD_PARTITIONS).await?;
        // The first write that finds them held.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let window = sync_window(&sync, &sync_topic, pid).await?;
        Ok::<_, Box<dyn std::error::Error>>(window)
    }
    .await
    .map_err(|e| e.to_string());
    holder.batch_execute("COMMIT").await?;
    let (held_cpu, took) = measured?;
    println!(
        "Step 3: held: DB thread {held_cpu:?} ticks over {SYNC_SENDS} sync requests in {took:?}"
    );

    wait_skipped(db, held_id, (2 * n, n)).await?;
    println!("Step 4: after the release every count is written, once");
    let (control2, took) = sync_window(&sync, &sync_topic, pid).await?;
    println!(
        "Step 5: control: DB thread {control2:?} ticks over {SYNC_SENDS} sync requests in {took:?}"
    );

    match (control1.zip(control2), held_cpu) {
        (Some((c1, c2)), Some(held_cpu)) => {
            let bound = HELD_CPU_PERMILLE * c1.max(c2) / 1_000 + HELD_EXTRA_TICKS;
            println!(
                "SHADOW_HELD_ROWS_DB_THREAD_TICKS control={c1},{c2} held={held_cpu} bound={bound}"
            );
            assert!(
                held_cpu <= bound,
                "the held rows cost the DB thread {held_cpu} ticks over {SYNC_SENDS} sync \
                 requests, controls {c1} and {c2} (bound {bound}): they are probed on every tick"
            );
        }
        _ => println!("  (the worker's /proc entry is not readable here: CPU not checked)"),
    }
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}
