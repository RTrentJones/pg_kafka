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
