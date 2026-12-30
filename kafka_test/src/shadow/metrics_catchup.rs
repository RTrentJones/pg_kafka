//! Shadow test of the `kafka.shadow_metrics` catch-up after a long hold over many
//! partitions.
//!
//! While another session locks the table the worker keeps the counts in memory; once
//! the lock is gone it writes them. That write runs on the DB thread, so it must not
//! stall the requests behind it however many partitions have counts, and every count
//! must reach the table exactly once.

use crate::common::{create_db_client, create_producer, TestResult};
use crate::setup::TestContext;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::{Duration, Instant};
use tokio_postgres::Client;

use super::helpers::{enable_shadow_mode, ShadowMode, ShadowTopicConfig, SyncMode, WriteMode};

type DynError = Box<dyn std::error::Error>;

/// A key percentage routing samples out at 1 % (its murmur2 hash is 80 modulo 100):
/// every record sent with it adds one to its partition's `messages_skipped` and
/// nothing is forwarded.
const SAMPLED_OUT_KEY: &str = "sampled-out";

/// Partitions of the control phase: what one write covers (the chunk), so the control
/// catch-up is one write before and after the change.
const CONTROL_PARTITIONS: i32 = 1_000;
/// Topics and partitions of the measured phase: 30 times the control's.
const TOPICS: i32 = 3;
const PARTITIONS_PER_TOPIC: i32 = 10_000;
/// The longest Produce during the measured catch-up may take this many times the
/// longest of as many Produce requests during and after the control's catch-up (like
/// with like: the longest of ~1,100 requests against the longest of ~1,100, not of the
/// 13-98 the control's catch-up alone lasts; that comparison reached 2.7x on correct
/// code). Before the chunked writes the measured catch-up was one write of 30,000
/// partitions (95x in round 17).
const ALLOWED_RATIO: u32 = 3;

fn sampled_config() -> ShadowTopicConfig {
    ShadowTopicConfig {
        mode: ShadowMode::Shadow,
        forward_percentage: 1,
        external_topic_name: None,
        sync_mode: SyncMode::Async,
        write_mode: WriteMode::DualWrite,
    }
}

fn bulk_producer() -> Result<FutureProducer, DynError> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", crate::common::get_bootstrap_servers())
        .set("broker.address.family", "v4")
        .set("linger.ms", "20")
        .set("batch.num.messages", "10000")
        .set("message.timeout.ms", "120000")
        .set("queue.buffering.max.messages", "200000")
        .create()?)
}

/// A topic of `partitions` partitions whose records are all sampled out; its id.
async fn sampled_topic(db: &Client, name: &str, partitions: i32) -> Result<i32, DynError> {
    let id: i32 = db
        .query_one(
            "INSERT INTO kafka.topics (name, partitions) VALUES ($1, $2) RETURNING id",
            &[&name, &partitions],
        )
        .await?
        .get(0);
    enable_shadow_mode(db, name, &sampled_config()).await?;
    Ok(id)
}

/// `messages_skipped` summed over the topics' rows, the rows, and the least and most
/// of one row.
async fn skipped(db: &Client, ids: &[i32]) -> Result<(i64, i64, i64, i64), DynError> {
    let row = db
        .query_one(
            "SELECT COALESCE(SUM(messages_skipped), 0)::bigint, count(*),
                    COALESCE(MIN(messages_skipped), 0), COALESCE(MAX(messages_skipped), 0)
             FROM kafka.shadow_metrics WHERE topic_id = ANY($1)",
            &[&ids],
        )
        .await?;
    Ok((row.get(0), row.get(1), row.get(2), row.get(3)))
}

/// One phase: with `kafka.shadow_metrics` locked, one record to every partition of
/// `topics`; then the lock is released and Produce requests to `probe` are sent one
/// after the other until every count is in the table and at least `min_probes` were
/// sent. Returns the longest of them, how long the catch-up took and how many were
/// sent. Asserts the counts are exact: one row per partition, each holding 1.
async fn catch_up(
    db: &Client,
    bulk: &FutureProducer,
    probe: &FutureProducer,
    probe_topic: &str,
    topics: &[(String, i32, i32)],
    what: &str,
    min_probes: usize,
) -> Result<(Duration, Duration, usize), DynError> {
    let holder = create_db_client().await?;
    holder
        .batch_execute(
            "SET statement_timeout = '300s'; BEGIN; \
             LOCK TABLE kafka.shadow_metrics IN SHARE MODE",
        )
        .await?;
    let mut sent = Vec::new();
    for (name, _, partitions) in topics {
        for p in 0..*partitions {
            sent.push(
                bulk.send_result(
                    FutureRecord::to(name)
                        .partition(p)
                        .key(SAMPLED_OUT_KEY)
                        .payload("x"),
                )
                .map_err(|(e, _)| e)?,
            );
        }
    }
    for f in sent {
        f.await?.map_err(|(e, _)| e)?;
    }
    let ids: Vec<i32> = topics.iter().map(|(_, id, _)| *id).collect();
    let expected: i64 = topics.iter().map(|(_, _, p)| i64::from(*p)).sum();
    // The batches' counts reach the worker's memory at their commit; the writes fail
    // meanwhile (the table is locked).
    tokio::time::sleep(Duration::from_millis(600)).await;
    let early = skipped(db, &ids).await?.0;
    if early != 0 {
        return Err(format!("{what}: {early} counted while the table was locked").into());
    }
    println!("  {what}: {expected} records sampled out with kafka.shadow_metrics locked");

    holder.batch_execute("COMMIT").await?;
    let released = Instant::now();
    let mut longest = Duration::ZERO;
    let mut probes = 0usize;
    let mut last_check = Instant::now();
    let mut took = Vec::new();
    let mut caught_up = None;
    while caught_up.is_none() || probes < min_probes {
        let started = Instant::now();
        probe
            .send(
                FutureRecord::to(probe_topic).key("p").payload("x"),
                Duration::from_secs(30),
            )
            .await
            .map_err(|(e, _)| e)?;
        took.push(started.elapsed());
        longest = longest.max(started.elapsed());
        probes += 1;
        if caught_up.is_none() && last_check.elapsed() >= Duration::from_millis(100) {
            last_check = Instant::now();
            let (sum, _, _, _) = skipped(db, &ids).await?;
            if sum > expected {
                return Err(format!("{what}: {sum} counted, {expected} sent").into());
            }
            if sum == expected {
                caught_up = Some(released.elapsed());
            } else if released.elapsed() > Duration::from_secs(120) {
                return Err(format!("{what}: {sum} of {expected} counted after 120 s").into());
            }
        }
    }
    let caught_up = caught_up.unwrap_or_default();
    let (sum, rows, least, most) = skipped(db, &ids).await?;
    if (sum, rows, least, most) != (expected, expected, 1, 1) {
        return Err(format!(
            "{what}: {sum} counted in {rows} rows (each {least} to {most}); one row per \
             partition, each counting its one record, expected ({expected})"
        )
        .into());
    }
    took.sort_unstable();
    println!(
        "  {what}: counted in {caught_up:?}; {probes} Produce requests from the release, \
         the longest {longest:?}, p99 {:?}",
        took[took.len() * 99 / 100]
    );
    Ok((longest, caught_up, probes))
}

/// The counts kept in memory during a long lock of `kafka.shadow_metrics` reach the
/// table without stalling the DB thread, however many partitions they cover, and
/// exactly once.
///
/// The write after the lock was one statement covering every partition with counts:
/// 30,000 partitions took about half a second, every request behind it waiting. Now a
/// write covers a bounded chunk of partitions and the rest follow in later ticks.
///
/// Phases: a catch-up of 30 chunks (3 topics of 10,000 partitions), then a control
/// whose catch-up is one chunk ([`CONTROL_PARTITIONS`] partitions of one topic). In
/// each, with the table locked `IN SHARE MODE`, one sampled-out record is sent to every
/// partition, the lock is released, and Produce requests to a plain topic are sent one
/// after the other until the counts are in the table; in the control, also until as
/// many were sent as during the large catch-up, so the two maxima are over equal counts.
///
/// Asserts: the longest Produce during the large catch-up at most 3 times the longest
/// of as many in the control; in both, one row per partition holding
/// `messages_skipped` 1 (never more counted than sent, checked every 100 ms).
pub async fn test_shadow_metrics_catch_up_does_not_stall_requests() -> TestResult {
    println!("=== Test: the counts write after a long hold does not stall requests ===\n");
    let ctx = TestContext::new().await?;
    // The topics hold 31,000 partitions: removed whatever the outcome.
    let result = run(&ctx).await.map_err(|e| e.to_string());
    ctx.cleanup().await?;
    result?;
    println!("✅ Test PASSED\n");
    Ok(())
}

async fn run(ctx: &TestContext) -> Result<(), DynError> {
    let db = ctx.db();
    let probe_topic = ctx.unique_topic("metrics-catchup-probe").await;
    db.execute(
        "INSERT INTO kafka.topics (name, partitions) VALUES ($1, 1)",
        &[&probe_topic],
    )
    .await?;
    let control_name = ctx.unique_topic("metrics-catchup-control").await;
    let control_id = sampled_topic(db, &control_name, CONTROL_PARTITIONS).await?;
    let mut large = Vec::new();
    for i in 0..TOPICS {
        let name = ctx.unique_topic(&format!("metrics-catchup-{i}")).await;
        let id = sampled_topic(db, &name, PARTITIONS_PER_TOPIC).await?;
        large.push((name, id, PARTITIONS_PER_TOPIC));
    }
    let bulk = bulk_producer()?;
    let probe = create_producer()?;
    // Warm up the probe's connection and metadata.
    for _ in 0..20 {
        probe
            .send(
                FutureRecord::to(&probe_topic).key("p").payload("x"),
                Duration::from_secs(30),
            )
            .await
            .map_err(|(e, _)| e)?;
    }
    println!("Step 1: topics created ({CONTROL_PARTITIONS} + {TOPICS} x {PARTITIONS_PER_TOPIC} partitions)");

    let (longest, _, probes) =
        catch_up(db, &bulk, &probe, &probe_topic, &large, "large", 0).await?;
    let control = [(control_name, control_id, CONTROL_PARTITIONS)];
    let (control_longest, _, _) =
        catch_up(db, &bulk, &probe, &probe_topic, &control, "control", probes).await?;
    println!(
        "Step 2: longest Produce {longest:?} during the large catch-up, {control_longest:?} \
         over as many during the control's ({:.1}x)",
        longest.as_secs_f64() / control_longest.as_secs_f64()
    );
    if longest > control_longest * ALLOWED_RATIO {
        return Err(format!(
            "a Produce during the catch-up of {} partitions took {longest:?}, during the \
             control's ({CONTROL_PARTITIONS} partitions) at most {control_longest:?}",
            TOPICS * PARTITIONS_PER_TOPIC
        )
        .into());
    }
    Ok(())
}
