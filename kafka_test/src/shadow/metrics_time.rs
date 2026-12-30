//! Shadow test of `kafka.shadow_metrics.last_forwarded_at` across a daylight saving
//! time change in the worker's time zone.
//!
//! The column is a `TIMESTAMP`: the delivery time as local time in the worker's
//! `TimeZone`. It must follow the latest delivery even when the clocks go back, where
//! a later delivery has an earlier local time.

use crate::common::{create_db_client, create_producer, TestResult};
use crate::setup::{SystemGucGuard, TestContext};
use rdkafka::producer::FutureRecord;
use std::time::{Duration, Instant};
use tokio_postgres::Client;

use super::external_client::verify_external_kafka_ready;
use super::helpers::{enable_shadow_mode, SyncMode};
use super::metrics_locks::{config, topic_id, wait_forwarded};

type DynError = Box<dyn std::error::Error>;

/// How far ahead of the test's start the clocks of its time zone go back: room for the
/// first delivery to be counted before the change.
const CHANGE_AFTER_SECS: f64 = 12.0;

/// Seconds between the topic's `last_forwarded_at` and `UTC + offset_hours` now.
async fn stored_minus_now(db: &Client, id: i32, offset_hours: i32) -> Result<f64, DynError> {
    Ok(db
        .query_one(
            "SELECT extract(epoch FROM last_forwarded_at
                    - ((now() AT TIME ZONE 'UTC') + make_interval(hours => $2)))::float8
             FROM kafka.shadow_metrics WHERE topic_id = $1 AND partition_id = 0",
            &[&id, &offset_hours],
        )
        .await?
        .get(0))
}

async fn send(producer: &rdkafka::producer::FutureProducer, topic: &str) -> TestResult {
    producer
        .send(
            FutureRecord::to(topic).key("k").payload("x"),
            Duration::from_secs(30),
        )
        .await
        .map_err(|(e, _)| e)?;
    Ok(())
}

/// `last_forwarded_at` moves to a delivery made after the clocks of the worker's time
/// zone went back.
///
/// The column was moved with `GREATEST(last_forwarded_at, <delivery as local time>)`.
/// After the change a later delivery has a local time up to an hour below the stored
/// one, so for up to an hour the column kept the last delivery before the change.
///
/// The worker's `TimeZone` is set to a POSIX zone, UTC in standard time and UTC+1 in
/// summer time, whose summer time starts at 00:00 the day before and ends 12 s after
/// the test starts (a rule over the turn of the year when it ends on 1 January, so the
/// test runs at any time of the year), and restored by a guard however the test ends
/// (a runner timeout included). Asserts: (1) a
/// record delivered before the change is stored as UTC+1 (the worker uses the zone);
/// (2) a record delivered after the change is stored as UTC, an hour below the first.
pub async fn test_shadow_last_forwarded_at_follows_a_dst_change() -> TestResult {
    println!("=== Test: last_forwarded_at across the clocks going back ===\n");
    let ctx = TestContext::new().await?;
    verify_external_kafka_ready().await?;
    let topic = ctx.unique_topic("metrics-dst").await;
    enable_shadow_mode(ctx.db(), &topic, &config(SyncMode::Async)).await?;
    let db = ctx.db();
    let id = topic_id(db, &topic).await?;
    let producer = create_producer()?;
    send(&producer, &topic).await?;
    wait_forwarded(db, id, 1, Duration::from_secs(15), "warm-up").await?;
    println!("Step 1: warmed up; the partition has a kafka.shadow_metrics row");

    // The change: a whole second CHANGE_AFTER_SECS ahead (UTC), written in the rule as
    // the summer (UTC+1) local time it happens at, on its zero-based day of the year
    // (`n`, counting 29 February). Summer time starts at 00:00 standard time the day
    // before (day 364 of the year before for a change on 1 January: a rule spanning the
    // turn of the year, as in the southern hemisphere), at least 23 hours before it.
    let row = db
        .query_one(
            "SELECT x::text, (extract(doy FROM x + interval '1 hour')::int - 1),
                    to_char(x + interval '1 hour', 'HH24:MI:SS')
             FROM (SELECT date_trunc('second', now() AT TIME ZONE 'UTC')
                          + make_interval(secs => $1) AS x) s",
            &[&CHANGE_AFTER_SECS],
        )
        .await?;
    let change_utc: String = row.get(0);
    let day: i32 = row.get(1);
    let at: String = row.get(2);
    let start = (day + 364) % 365;
    let zone = format!("KTS0KTD,{start}/0,{day}/{at}");

    let guard = SystemGucGuard::set(db, "TimeZone", &zone)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("TimeZone could not be set")?;
    let result = async {
        let check = create_db_client().await?;
        let offset: f64 = check
            .query_one(
                "SELECT extract(epoch FROM now()::timestamp - (now() AT TIME ZONE 'UTC'))::float8",
                &[],
            )
            .await?
            .get(0);
        if (offset - 3600.0).abs() > 0.5 {
            return Err(format!("{zone}: UTC{offset:+} s before the change, not summer time").into());
        }
        println!("Step 2: TimeZone = '{zone}' (UTC+1 until {change_utc} UTC, then UTC)");

        send(&producer, &topic).await?;
        wait_forwarded(db, id, 2, Duration::from_secs(10), "before the change").await?;
        let before: bool = db
            .query_one(
                "SELECT (now() AT TIME ZONE 'UTC') < $1::text::timestamp",
                &[&change_utc],
            )
            .await?
            .get(0);
        if !before {
            return Err(format!(
                "the first delivery was not counted within {CHANGE_AFTER_SECS} s: rerun"
            )
            .into());
        }
        let skew = stored_minus_now(db, id, 1).await?;
        if skew.abs() >= 60.0 {
            return Err(format!("a delivery before the change is stored as UTC+1 ({skew} s off)").into());
        }
        println!("Step 3: a delivery before the change is stored as local summer time");

        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let past: bool = db
                .query_one(
                    "SELECT (now() AT TIME ZONE 'UTC') >= $1::text::timestamp + interval '1 second'",
                    &[&change_utc],
                )
                .await?
                .get(0);
            if past {
                break;
            }
            if Instant::now() >= deadline {
                return Err("the change never came".into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        send(&producer, &topic).await?;
        wait_forwarded(db, id, 3, Duration::from_secs(10), "after the change").await?;
        let skew = stored_minus_now(db, id, 0).await?;
        if skew.abs() >= 60.0 {
            return Err(format!(
                "last_forwarded_at must move to a delivery after the clocks went back (stored \
                 {skew} s from the delivery's local time; about 3600 when it kept the earlier one)"
            )
            .into());
        }
        println!("Step 4: a delivery after the change moved last_forwarded_at back an hour");
        Ok::<(), DynError>(())
    }
    .await
    .map_err(|e| e.to_string());

    guard.restore().await.map_err(|e| e.to_string())?;
    result?;

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// A `last_forwarded_at` at the far end of the `TIMESTAMP` range (an operator's
/// `UPDATE`) stalls no count.
///
/// The statement that adds the counts read the stored local time a day later through
/// the time zone (`last_forwarded_at + interval '1 day'`), which raised "timestamp out of
/// range" for a value in the range's last day. That ERROR failed the whole write, every
/// partition of it, on every attempt: no count of any topic reached the table again.
///
/// Asserts, with partition 0 of topic A set to `294276-12-31 12:00`: 5 records
/// delivered to A and 5 to another topic B are counted (`messages_forwarded` 6 each,
/// with the warm-up record) within 10 s, and A's `last_forwarded_at` keeps the stored
/// value (no delivery is later).
pub async fn test_shadow_out_of_range_last_forwarded_at_stalls_no_count() -> TestResult {
    println!("=== Test: an out-of-range last_forwarded_at stalls no count ===\n");
    let ctx = TestContext::new().await?;
    // The topics are removed whatever the outcome (a row left at the range's end would
    // fail an unfixed worker's every write).
    let result = out_of_range(&ctx).await.map_err(|e| e.to_string());
    ctx.cleanup().await?;
    result?;
    println!("✅ Test PASSED\n");
    Ok(())
}

async fn out_of_range(ctx: &TestContext) -> Result<(), DynError> {
    const FAR: &str = "294276-12-31 12:00:00";
    verify_external_kafka_ready().await?;
    let db = ctx.db();
    let a = ctx.unique_topic("metrics-far-a").await;
    let b = ctx.unique_topic("metrics-far-b").await;
    enable_shadow_mode(db, &a, &config(SyncMode::Async)).await?;
    enable_shadow_mode(db, &b, &config(SyncMode::Async)).await?;
    let a_id = topic_id(db, &a).await?;
    let b_id = topic_id(db, &b).await?;
    let producer = create_producer()?;
    send(&producer, &a).await?;
    send(&producer, &b).await?;
    wait_forwarded(db, a_id, 1, Duration::from_secs(15), "warm-up A").await?;
    wait_forwarded(db, b_id, 1, Duration::from_secs(15), "warm-up B").await?;
    db.execute(
        "UPDATE kafka.shadow_metrics SET last_forwarded_at = $2::text::timestamp
         WHERE topic_id = $1 AND partition_id = 0",
        &[&a_id, &FAR],
    )
    .await?;
    println!("Step 1: A's last_forwarded_at set to {FAR}");

    for _ in 0..5 {
        send(&producer, &a).await?;
        send(&producer, &b).await?;
    }
    wait_forwarded(db, b_id, 6, Duration::from_secs(10), "B beside A").await?;
    wait_forwarded(db, a_id, 6, Duration::from_secs(10), "A").await?;
    println!("Step 2: the deliveries of both topics were counted");
    let stored: String = db
        .query_one(
            "SELECT last_forwarded_at::text FROM kafka.shadow_metrics
             WHERE topic_id = $1 AND partition_id = 0",
            &[&a_id],
        )
        .await?
        .get(0);
    if stored != FAR {
        return Err(format!(
            "A's last_forwarded_at moved to {stored}: no delivery is later than {FAR}"
        )
        .into());
    }
    println!("Step 3: A's last_forwarded_at kept {stored}");
    Ok(())
}
