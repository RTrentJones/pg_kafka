//! Shadow test of `kafka.shadow_metrics.last_forwarded_at` across a daylight saving
//! time change in the worker's time zone.
//!
//! The column is a `TIMESTAMP`: the delivery time as local time in the worker's
//! `TimeZone`. It must follow the latest delivery even when the clocks go back, where
//! a later delivery has an earlier local time.

use crate::common::{create_db_client, create_producer, TestResult};
use crate::setup::TestContext;
use rdkafka::producer::FutureRecord;
use std::time::{Duration, Instant};
use tokio_postgres::Client;

use super::external_client::verify_external_kafka_ready;
use super::helpers::{enable_shadow_mode, SyncMode};
use super::metrics_locks::{config, set_guc, topic_id, wait_forwarded};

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
/// summer time, whose summer time ends 12 s after the test starts. Asserts: (1) a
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
    // the summer (UTC+1) local time it happens at; summer time starts on 1 January.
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
    if day == 0 && at.as_str() < "01:00:00" {
        return Err("summer time of the test's zone starts on 1 January: rerun after 01:00".into());
    }
    let zone = format!("KTS0KTD,0/0,{day}/{at}");

    let result = async {
        set_guc(db, "timezone", Some(&zone)).await?;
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

    set_guc(db, "timezone", None).await?;
    result?;

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}
