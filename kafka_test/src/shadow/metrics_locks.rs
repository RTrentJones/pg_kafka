//! Shadow tests of `kafka.shadow_metrics` beside the forwarding path.
//!
//! The per-partition counters are written by the worker only, after everything else an
//! outbox tick does, and never by a client request. Whatever another session does to the
//! table (a table lock of any mode, a row held `FOR UPDATE`, a row inserted by a
//! transaction still open, a `VACUUM FULL` queued behind a reader) must cost forwarding
//! nothing, and the counts kept in memory meanwhile must reach the table exactly once
//! when the holder is gone. The rows of a deleted topic are removed by the worker, and
//! counts and acks left over when shadow mode is switched off are still settled.

use crate::common::{create_admin_client, create_db_client, create_producer, TestResult};
use crate::setup::{SystemGucGuard, TestContext};
use rdkafka::admin::AdminOptions;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::{Duration, Instant};
use tokio_postgres::Client;

use super::external_client::verify_external_kafka_ready;
use super::helpers::{enable_shadow_mode, ShadowMode, ShadowTopicConfig, SyncMode, WriteMode};

type DynError = Box<dyn std::error::Error>;

pub(super) fn config(sync_mode: SyncMode) -> ShadowTopicConfig {
    ShadowTopicConfig {
        mode: ShadowMode::Shadow,
        forward_percentage: 100,
        external_topic_name: None,
        sync_mode,
        write_mode: WriteMode::DualWrite,
    }
}

/// A batching pg_kafka producer (acks=1).
fn bulk_producer() -> Result<FutureProducer, DynError> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", crate::common::get_bootstrap_servers())
        .set("broker.address.family", "v4")
        .set("linger.ms", "5")
        .set("batch.num.messages", "1000")
        .set("message.timeout.ms", "60000")
        .set("queue.buffering.max.messages", "200000")
        .create()?)
}

pub(super) async fn topic_id(db: &Client, topic: &str) -> Result<i32, DynError> {
    Ok(db
        .query_one("SELECT id FROM kafka.topics WHERE name = $1", &[&topic])
        .await?
        .get(0))
}

/// Outbox rows of the topic not marked delivered.
async fn pending(db: &Client, topic_id: i32) -> Result<i64, DynError> {
    Ok(db
        .query_one(
            "SELECT count(*) FROM kafka.shadow_tracking
             WHERE topic_id = $1 AND external_offset IS NULL",
            &[&topic_id],
        )
        .await?
        .get(0))
}

/// `messages_forwarded` summed over the topic's `kafka.shadow_metrics` rows, and the
/// number of those rows.
async fn forwarded(db: &Client, topic_id: i32) -> Result<(i64, i64), DynError> {
    let row = db
        .query_one(
            "SELECT COALESCE(SUM(messages_forwarded), 0)::bigint, count(*)
             FROM kafka.shadow_metrics WHERE topic_id = $1",
            &[&topic_id],
        )
        .await?;
    Ok((row.get(0), row.get(1)))
}

/// Wait until none of the topic's outbox rows is pending.
async fn wait_delivered(db: &Client, topic_id: i32, within: Duration) -> Result<(), DynError> {
    let deadline = Instant::now() + within;
    loop {
        let left = pending(db, topic_id).await?;
        if left == 0 {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("{left} outbox row(s) still pending after {within:?}").into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Wait until the topic's `messages_forwarded` is `expected`; more is an error at once.
pub(super) async fn wait_forwarded(
    db: &Client,
    topic_id: i32,
    expected: i64,
    within: Duration,
    what: &str,
) -> Result<(), DynError> {
    let deadline = Instant::now() + within;
    loop {
        let (count, _) = forwarded(db, topic_id).await?;
        if count == expected {
            return Ok(());
        }
        if count > expected {
            return Err(format!("{what}: {count} counted forwarded, {expected} were sent").into());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "{what}: {count} of {expected} counted forwarded {within:?} after the release"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Produce `n` records and return how long it took until every one was marked delivered.
async fn drain_time(
    db: &Client,
    producer: &FutureProducer,
    topic: &str,
    topic_id: i32,
    n: usize,
) -> Result<Duration, DynError> {
    let value = vec![b'x'; 100];
    let started = Instant::now();
    let mut sent = Vec::with_capacity(n);
    for i in 0..n {
        let key = format!("k{}", i % 97);
        sent.push(
            producer
                .send_result(FutureRecord::to(topic).key(key.as_bytes()).payload(&value))
                .map_err(|(e, _)| e)?,
        );
    }
    for f in sent {
        f.await?.map_err(|(e, _)| e)?;
    }
    wait_delivered(db, topic_id, Duration::from_secs(120)).await?;
    Ok(started.elapsed())
}

/// The median latency of `n` Produce requests sent one after the other.
async fn sync_median(
    producer: &FutureProducer,
    topic: &str,
    n: usize,
) -> Result<Duration, DynError> {
    let mut took = Vec::with_capacity(n);
    for i in 0..n {
        let started = Instant::now();
        producer
            .send(
                FutureRecord::to(topic)
                    .key(format!("s{i}").as_bytes())
                    .payload("x"),
                Duration::from_secs(30),
            )
            .await
            .map_err(|(e, _)| e)?;
        took.push(started.elapsed());
    }
    took.sort_unstable();
    Ok(took[n / 2])
}

/// What another session does to `kafka.shadow_metrics` during a phase.
#[derive(Clone, Copy, Debug)]
enum Holder {
    /// Nothing: the control.
    None,
    /// `LOCK TABLE kafka.shadow_metrics IN <mode> MODE` in an open transaction.
    Table(&'static str),
    /// The two measured partitions' rows, `SELECT ... FOR UPDATE` in an open transaction.
    Rows,
    /// A row inserted for a partition the worker has counts for and no row yet, in a
    /// transaction still open.
    UncommittedRow,
    /// `VACUUM FULL kafka.shadow_metrics` waiting behind a reader's open transaction:
    /// every later lock request on the table queues behind its ACCESS EXCLUSIVE.
    QueuedVacuumFull,
}

/// The sessions of a [`Holder`]; dropping them ends their transactions.
struct Held {
    session: Option<Client>,
    vacuum: Option<tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>>,
}

impl Held {
    async fn release(self) -> Result<(), DynError> {
        if let Some(session) = &self.session {
            session.batch_execute("COMMIT").await?;
        }
        if let Some(vacuum) = self.vacuum {
            vacuum.await??;
        }
        Ok(())
    }
}

async fn hold(holder: Holder, measured: &[i32], fresh_topic_id: i32) -> Result<Held, DynError> {
    let mut held = Held {
        session: None,
        vacuum: None,
    };
    if matches!(holder, Holder::None) {
        return Ok(held);
    }
    let session = create_db_client().await?;
    session
        .batch_execute("SET statement_timeout = '300s'; BEGIN")
        .await?;
    match holder {
        Holder::None => {}
        Holder::Table(mode) => {
            session
                .batch_execute(&format!("LOCK TABLE kafka.shadow_metrics IN {mode} MODE"))
                .await?;
        }
        Holder::Rows => {
            let rows = session
                .query(
                    "SELECT 1 FROM kafka.shadow_metrics WHERE topic_id = ANY($1) FOR UPDATE",
                    &[&measured],
                )
                .await?
                .len();
            assert_eq!(
                rows,
                measured.len(),
                "the measured partitions' rows must exist"
            );
        }
        Holder::UncommittedRow => {
            session
                .execute(
                    "INSERT INTO kafka.shadow_metrics (topic_id, partition_id) VALUES ($1, 0)",
                    &[&fresh_topic_id],
                )
                .await?;
        }
        Holder::QueuedVacuumFull => {
            session
                .query("SELECT count(*) FROM kafka.shadow_metrics", &[])
                .await?;
            let vacuum = create_db_client().await?;
            held.vacuum = Some(tokio::spawn(async move {
                vacuum
                    .batch_execute("VACUUM FULL kafka.shadow_metrics")
                    .await
            }));
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let waiting: bool = session
                    .query_one(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks
                             WHERE relation = 'kafka.shadow_metrics'::regclass
                               AND mode = 'AccessExclusiveLock' AND NOT granted)",
                        &[],
                    )
                    .await?
                    .get(0);
                if waiting {
                    break;
                }
                if Instant::now() >= deadline {
                    return Err("VACUUM FULL never queued for kafka.shadow_metrics".into());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    held.session = Some(session);
    Ok(held)
}

/// Records of the drain measurement: several outbox ticks' worth (5 batches of the
/// default `pg_kafka.shadow_batch_size`), so a per-tick cost shows.
const DRAIN_RECORDS: usize = 5_000;
/// Produce requests of the sync-latency measurement.
const SYNC_PRODUCES: usize = 30;
/// Records sent to the partition whose metrics row another session inserted.
const FRESH_RECORDS: usize = 10;
/// A phase may take this many times the slower control's time. Before the fix the
/// conflicting holders cost 7 to 10 times the control's drain time and 20 times its
/// sync latency; with the counts written before the claim (round 16), `SHARE` and
/// `SHARE ROW EXCLUSIVE` cost 11 to 13 times its sync latency.
const ALLOWED_RATIO: u32 = 3;
/// Holder phases between two controls.
const HOLDERS_PER_CONTROL: usize = 2;

/// Whatever another session holds on `kafka.shadow_metrics`, forwarding runs at the
/// unlocked control's speed and the counts are exact afterwards.
///
/// The metrics write ran inside the outbox tick before its claim, under the tick's
/// 50 ms `lock_timeout`: with the table locked (or a row inserted by an open
/// transaction) every tick waited 50 ms, then counted as failed, which paused the next
/// tick 250 ms and dropped the request for an immediate one. A 30,000-record backlog
/// drained in 13 s instead of 1.5 s, and a sync-mode Produce took 555 ms instead of
/// 24 ms, for every topic.
///
/// Phases, each measured the same way on a 100 % async topic and a 100 % sync topic:
/// the time to produce 5,000 records and see every outbox row delivered, and the
/// median latency of 30 sequential sync Produce requests. One phase per holder:
/// `LOCK TABLE` in each of the eight modes, the two partitions' rows `FOR UPDATE`, a
/// row inserted by an open transaction for a third topic's partition that has counts to
/// write, and a `VACUUM FULL` queued behind a reader; and a control with nothing held
/// before every second of them and after the last (the tables grow during the test).
///
/// Asserts, for every holder phase: drain time and sync latency at most 3 times the
/// slowest control's; after the holder is gone `messages_forwarded` of each topic equals
/// the records sent to it so far within 15 s, never more; under the held rows
/// `last_forwarded_at` is the delivery time (before the release), not the write time;
/// and 2 s after the last phase the counts are still exact.
pub async fn test_shadow_metrics_holders_cost_forwarding_nothing() -> TestResult {
    println!("=== Test: nothing held on kafka.shadow_metrics slows forwarding ===\n");
    let ctx = TestContext::new().await?;
    verify_external_kafka_ready().await?;
    let async_topic = ctx.unique_topic("metrics-locks-async").await;
    let sync_topic = ctx.unique_topic("metrics-locks-sync").await;
    let fresh_topic = ctx.unique_topic("metrics-locks-fresh").await;
    enable_shadow_mode(ctx.db(), &async_topic, &config(SyncMode::Async)).await?;
    enable_shadow_mode(ctx.db(), &sync_topic, &config(SyncMode::Sync)).await?;
    enable_shadow_mode(ctx.db(), &fresh_topic, &config(SyncMode::Async)).await?;
    let db = ctx.db();
    let async_id = topic_id(db, &async_topic).await?;
    let sync_id = topic_id(db, &sync_topic).await?;
    let fresh_id = topic_id(db, &fresh_topic).await?;
    let bulk = bulk_producer()?;
    let single = create_producer()?;

    // Warm up: connections, metadata, the external topics, and the two metrics rows.
    let mut sent_async = 100i64;
    let mut sent_sync = 5i64;
    drain_time(db, &bulk, &async_topic, async_id, 100).await?;
    sync_median(&single, &sync_topic, 5).await?;
    wait_forwarded(db, async_id, sent_async, Duration::from_secs(15), "warm-up").await?;
    wait_forwarded(db, sync_id, sent_sync, Duration::from_secs(15), "warm-up").await?;
    println!("Step 1: warmed up; both partitions have a kafka.shadow_metrics row\n");

    let holders = [
        Holder::Table("ACCESS SHARE"),
        Holder::Table("ROW SHARE"),
        Holder::Table("ROW EXCLUSIVE"),
        Holder::Table("SHARE UPDATE EXCLUSIVE"),
        Holder::Table("SHARE"),
        Holder::Table("SHARE ROW EXCLUSIVE"),
        Holder::Table("EXCLUSIVE"),
        Holder::Table("ACCESS EXCLUSIVE"),
        Holder::Rows,
        Holder::UncommittedRow,
        Holder::QueuedVacuumFull,
    ];
    // A control before every second holder phase and one after the last: the tables
    // grow during the test, and each holder is reported beside the last control before
    // it.
    let mut phases = vec![Holder::None];
    for pair in holders.chunks(HOLDERS_PER_CONTROL) {
        phases.extend_from_slice(pair);
        phases.push(Holder::None);
    }
    let mut measured: Vec<(Holder, Duration, Duration)> = Vec::new();
    for holder in phases {
        let held = hold(holder, &[async_id, sync_id], fresh_id).await?;
        if matches!(holder, Holder::UncommittedRow) {
            // Counts for a partition with no row the worker can see: its insert meets
            // the open transaction's row.
            for i in 0..FRESH_RECORDS {
                single
                    .send(
                        FutureRecord::to(&fresh_topic)
                            .key(format!("f{i}").as_bytes())
                            .payload("x"),
                        Duration::from_secs(30),
                    )
                    .await
                    .map_err(|(e, _)| e)?;
            }
            wait_delivered(db, fresh_id, Duration::from_secs(30)).await?;
        }
        let drained = drain_time(db, &bulk, &async_topic, async_id, DRAIN_RECORDS).await?;
        sent_async += i64::try_from(DRAIN_RECORDS)?;
        let median = sync_median(&single, &sync_topic, SYNC_PRODUCES).await?;
        sent_sync += i64::try_from(SYNC_PRODUCES)?;
        println!(
            "  {holder:?}: {DRAIN_RECORDS} records drained in {drained:?}, sync Produce \
             median {median:?}"
        );
        let last_control = measured
            .iter()
            .rev()
            .find(|(h, _, _)| matches!(h, Holder::None));
        if let (false, Some((_, control_drain, control_sync))) =
            (matches!(holder, Holder::None), last_control)
        {
            println!(
                "      = {:.2}x and {:.2}x the last control before it",
                drained.as_secs_f64() / control_drain.as_secs_f64(),
                median.as_secs_f64() / control_sync.as_secs_f64()
            );
        }
        // Deliveries ended here; under the held rows their counts are written later.
        let delivered_by = if matches!(holder, Holder::Rows) {
            tokio::time::sleep(Duration::from_millis(1200)).await;
            let now: String = db
                .query_one("SELECT clock_timestamp()::timestamp::text", &[])
                .await?
                .get(0);
            Some(now)
        } else {
            None
        };
        held.release().await?;
        let what = format!("{holder:?}");
        wait_forwarded(db, async_id, sent_async, Duration::from_secs(15), &what).await?;
        wait_forwarded(db, sync_id, sent_sync, Duration::from_secs(15), &what).await?;
        if matches!(holder, Holder::UncommittedRow) {
            let fresh = i64::try_from(FRESH_RECORDS)?;
            wait_forwarded(db, fresh_id, fresh, Duration::from_secs(15), &what).await?;
        }
        if let Some(delivered_by) = delivered_by {
            let late: i64 = db
                .query_one(
                    "SELECT count(*) FROM kafka.shadow_metrics
                     WHERE topic_id = ANY($1)
                       AND (last_forwarded_at IS NULL OR last_forwarded_at >= $2::text::timestamp)",
                    &[&vec![async_id, sync_id], &delivered_by],
                )
                .await?
                .get(0);
            assert_eq!(
                late, 0,
                "last_forwarded_at must be the delivery time, not when the held row was written"
            );
        }
        measured.push((holder, drained, median));
    }

    let controls: Vec<_> = measured
        .iter()
        .filter(|(h, _, _)| matches!(h, Holder::None))
        .collect();
    let control_drain = controls
        .iter()
        .map(|(_, d, _)| *d)
        .max()
        .unwrap_or_default();
    let control_sync = controls
        .iter()
        .map(|(_, _, s)| *s)
        .max()
        .unwrap_or_default();
    println!(
        "\nStep 2: controls: drain {control_drain:?}, sync median {control_sync:?} (the \
         slowest of {})",
        controls.len()
    );
    for (holder, drained, median) in &measured {
        assert!(
            *drained <= control_drain * ALLOWED_RATIO,
            "{holder:?}: {DRAIN_RECORDS} records drained in {drained:?}, the control in \
             {control_drain:?}"
        );
        assert!(
            *median <= control_sync * ALLOWED_RATIO,
            "{holder:?}: sync Produce median {median:?}, the control's {control_sync:?}"
        );
    }
    println!("Step 3: every holder phase within {ALLOWED_RATIO}x the control");

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        forwarded(db, async_id).await?.0,
        sent_async,
        "counted twice"
    );
    assert_eq!(forwarded(db, sync_id).await?.0, sent_sync, "counted twice");
    assert_eq!(
        forwarded(db, fresh_id).await?.0,
        i64::try_from(FRESH_RECORDS)?,
        "counted twice"
    );
    println!("Step 4: counts exact 2 s later ({sent_async} async, {sent_sync} sync)");

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

pub(super) async fn set_guc(db: &Client, name: &str, value: Option<&str>) -> Result<(), DynError> {
    let sql = match value {
        Some(v) => format!("ALTER SYSTEM SET {name} = '{v}'"),
        None => format!("ALTER SYSTEM RESET {name}"),
    };
    db.batch_execute(&sql).await?;
    db.batch_execute("SELECT pg_reload_conf()").await?;
    // The worker reloads on SIGHUP at its next loop iteration; the forwarder reads the
    // reloaded configuration on its next record.
    tokio::time::sleep(Duration::from_millis(700)).await;
    Ok(())
}

/// Counts and acks the worker still holds when shadow mode is switched off are settled
/// with it off.
///
/// The outbox tick ran only while `pg_kafka.shadow_mode_enabled` was on, and it alone
/// wrote the counts kept in memory and applied the forwarder's acks. Counts not yet
/// written when the switch went off (their row was held) stayed in memory, and acks
/// that arrived afterwards stayed in the channel: a worker restart lost both, the
/// counts for good and the acks at the price of a second delivery after the switch came
/// back on.
///
/// Asserts: (1) with partition 0's metrics row held `FOR UPDATE`, 20 records are
/// delivered, shadow mode is switched off, the holder commits, and `messages_forwarded`
/// reaches 21 (with the warm-up record) within 5 s while the switch is still off;
/// (2) with acks delayed 3 s (`pg_kafka.test_forward_ack_delay_ms`), a record is
/// dispatched, shadow mode is switched off before its ack arrives, and its outbox row is
/// marked delivered and counted (22) within 10 s while the switch is still off.
pub async fn test_shadow_backlog_is_settled_with_shadow_mode_off() -> TestResult {
    println!("=== Test: counts and acks are settled with shadow mode off ===\n");
    let ctx = TestContext::new().await?;
    verify_external_kafka_ready().await?;
    let topic = ctx.unique_topic("metrics-off").await;
    enable_shadow_mode(ctx.db(), &topic, &config(SyncMode::Async)).await?;
    let db = ctx.db();
    let id = topic_id(db, &topic).await?;
    let producer = create_producer()?;
    let send = |key: String| {
        let producer = producer.clone();
        let topic = topic.clone();
        async move {
            producer
                .send(
                    FutureRecord::to(&topic).key(key.as_bytes()).payload("x"),
                    Duration::from_secs(30),
                )
                .await
                .map(|_| ())
                .map_err(|(e, _)| e)
        }
    };
    send("warm".to_string()).await?;
    wait_forwarded(db, id, 1, Duration::from_secs(15), "warm-up").await?;

    // Restored by drop guards however the test ends (a runner timeout included): the
    // switch to its earlier setting, the ack delay unset.
    let mut mode_guard = None;
    let mut delay_guard = None;
    let result = async {
        let holder = create_db_client().await?;
        holder
            .batch_execute("SET statement_timeout = '120s'; BEGIN")
            .await?;
        holder
            .query(
                "SELECT 1 FROM kafka.shadow_metrics WHERE topic_id = $1 FOR UPDATE",
                &[&id],
            )
            .await?;
        for i in 0..20 {
            send(format!("k{i}")).await?;
        }
        wait_delivered(db, id, Duration::from_secs(30)).await?;
        println!("Step 1: 20 records delivered while the partition's metrics row is held");
        mode_guard = Some(
            SystemGucGuard::set(db, "pg_kafka.shadow_mode_enabled", "off")
                .await
                .map_err(|e| e.to_string())?
                .ok_or("pg_kafka.shadow_mode_enabled could not be set")?,
        );
        holder.batch_execute("COMMIT").await?;
        println!("Step 2: shadow mode switched off, then the holder committed");
        wait_forwarded(db, id, 21, Duration::from_secs(5), "with shadow mode off").await?;
        println!("Step 3: the 20 deliveries were counted with shadow mode off");

        set_guc(db, "pg_kafka.shadow_mode_enabled", Some("on")).await?;
        delay_guard = Some(
            SystemGucGuard::set(db, "pg_kafka.test_forward_ack_delay_ms", "3000")
                .await
                .map_err(|e| e.to_string())?
                .ok_or("pg_kafka.test_forward_ack_delay_ms could not be set")?,
        );
        send("late-ack".to_string()).await?;
        // Dispatched (its attempt is open) but not acked yet.
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let open: i64 = db
                .query_one(
                    "SELECT count(*) FROM kafka.shadow_tracking
                     WHERE topic_id = $1 AND external_offset IS NULL AND attempt_open",
                    &[&id],
                )
                .await?
                .get(0);
            if open == 1 {
                break;
            }
            if Instant::now() >= deadline {
                return Err("the record was not dispatched within 2 s".into());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        db.batch_execute("ALTER SYSTEM SET pg_kafka.shadow_mode_enabled = 'off'")
            .await?;
        db.batch_execute("SELECT pg_reload_conf()").await?;
        println!("Step 4: a record dispatched, shadow mode switched off before its ack");
        wait_delivered(db, id, Duration::from_secs(10)).await?;
        wait_forwarded(db, id, 22, Duration::from_secs(5), "late ack").await?;
        // A new session reads the reloaded configuration at its start.
        let check = create_db_client().await?;
        let enabled: String = check
            .query_one("SHOW pg_kafka.shadow_mode_enabled", &[])
            .await?
            .get(0);
        assert_eq!(enabled, "off", "the switch must still be off");
        println!("Step 5: its ack was applied and counted with shadow mode off");
        Ok::<(), DynError>(())
    }
    .await
    .map_err(|e| e.to_string());

    if let Some(guard) = delay_guard {
        guard.restore().await.map_err(|e| e.to_string())?;
    }
    if let Some(guard) = mode_guard {
        guard.restore().await.map_err(|e| e.to_string())?;
    }
    result?;

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// Wait until the topic has no `kafka.shadow_metrics` row.
async fn wait_no_metrics_rows(
    db: &Client,
    topic_id: i32,
    within: Duration,
    what: &str,
) -> Result<(), DynError> {
    let deadline = Instant::now() + within;
    loop {
        let (_, rows) = forwarded(db, topic_id).await?;
        if rows == 0 {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "{what}: {rows} kafka.shadow_metrics row(s) of the deleted topic left after \
                 {within:?}"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn delete_topic(topic: &str) -> Result<Duration, DynError> {
    let admin = create_admin_client()?;
    let started = Instant::now();
    let results = admin
        .delete_topics(
            &[topic],
            &AdminOptions::new().request_timeout(Some(Duration::from_secs(30))),
        )
        .await?;
    for result in results {
        result.map_err(|(name, code)| format!("DeleteTopics of {name} failed: {code}"))?;
    }
    Ok(started.elapsed())
}

/// A deleted topic's `kafka.shadow_metrics` rows go with it, and no count kept in memory
/// brings one back.
///
/// The table has no foreign key to `kafka.topics` and DeleteTopics left its rows; the
/// next write of a count still in memory then updated the orphan, or inserted a fresh
/// one. The request does not delete them itself (a held row would stall it on the DB
/// thread): the worker removes them at its next outbox tick, and drops the counts of a
/// topic that no longer exists.
///
/// Asserts: (1) a topic with a metrics row is deleted through DeleteTopics and the row
/// is gone within 5 s; (2) with a second topic's row held `FOR UPDATE` and counts for
/// it still in memory, DeleteTopics is answered within 2 s, and after the holder commits
/// the row is gone within 15 s; (3) with a third topic's first counts kept in memory by
/// another session's uncommitted row, the topic is deleted, the session rolls back, and
/// no row for the topic appears within 3 s.
pub async fn test_shadow_metrics_rows_go_with_their_topic() -> TestResult {
    println!("=== Test: a deleted topic's kafka.shadow_metrics rows go with it ===\n");
    let ctx = TestContext::new().await?;
    verify_external_kafka_ready().await?;
    let db = ctx.db();
    let producer = create_producer()?;
    let send = |topic: String, n: usize| {
        let producer = producer.clone();
        async move {
            for i in 0..n {
                producer
                    .send(
                        FutureRecord::to(&topic)
                            .key(format!("k{i}").as_bytes())
                            .payload("x"),
                        Duration::from_secs(30),
                    )
                    .await
                    .map_err(|(e, _)| e)?;
            }
            Ok::<(), rdkafka::error::KafkaError>(())
        }
    };

    let plain = ctx.unique_topic("metrics-gone-plain").await;
    enable_shadow_mode(db, &plain, &config(SyncMode::Async)).await?;
    let plain_id = topic_id(db, &plain).await?;
    send(plain.clone(), 5).await?;
    wait_forwarded(db, plain_id, 5, Duration::from_secs(15), "plain").await?;
    delete_topic(&plain).await?;
    wait_no_metrics_rows(db, plain_id, Duration::from_secs(5), "plain").await?;
    println!("Step 1: the row of a deleted topic is gone");

    let held = ctx.unique_topic("metrics-gone-held").await;
    enable_shadow_mode(db, &held, &config(SyncMode::Async)).await?;
    let held_id = topic_id(db, &held).await?;
    send(held.clone(), 5).await?;
    wait_forwarded(db, held_id, 5, Duration::from_secs(15), "held").await?;
    let holder = create_db_client().await?;
    holder
        .batch_execute("SET statement_timeout = '120s'; BEGIN")
        .await?;
    holder
        .query(
            "SELECT 1 FROM kafka.shadow_metrics WHERE topic_id = $1 FOR UPDATE",
            &[&held_id],
        )
        .await?;
    send(held.clone(), 5).await?;
    wait_delivered(db, held_id, Duration::from_secs(30)).await?;
    let took = delete_topic(&held).await?;
    assert!(
        took < Duration::from_secs(2),
        "DeleteTopics must not wait for a held metrics row ({took:?})"
    );
    holder.batch_execute("COMMIT").await?;
    wait_no_metrics_rows(db, held_id, Duration::from_secs(15), "held").await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    wait_no_metrics_rows(db, held_id, Duration::ZERO, "held, 2 s later").await?;
    println!("Step 2: a held row is removed once released (DeleteTopics took {took:?})");

    let fresh = ctx.unique_topic("metrics-gone-fresh").await;
    enable_shadow_mode(db, &fresh, &config(SyncMode::Async)).await?;
    let fresh_id = topic_id(db, &fresh).await?;
    let inserter = create_db_client().await?;
    inserter
        .batch_execute("SET statement_timeout = '120s'; BEGIN")
        .await?;
    inserter
        .execute(
            "INSERT INTO kafka.shadow_metrics (topic_id, partition_id) VALUES ($1, 0)",
            &[&fresh_id],
        )
        .await?;
    send(fresh.clone(), 5).await?;
    wait_delivered(db, fresh_id, Duration::from_secs(30)).await?;
    delete_topic(&fresh).await?;
    inserter.batch_execute("ROLLBACK").await?;
    tokio::time::sleep(Duration::from_secs(3)).await;
    wait_no_metrics_rows(db, fresh_id, Duration::ZERO, "fresh").await?;
    println!("Step 3: counts of a deleted topic are dropped, not inserted");

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}
