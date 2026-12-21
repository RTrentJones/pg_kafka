//! Changes that change nothing wake no long poll.
//!
//! A transaction that added partitions but wrote no record to them changes nothing a
//! read_committed Fetch reads there when it ends (EndTxn, an InitProducerId that aborts it, or
//! its timeout), and a DeleteRecords that leaves a partition's log start where it was changes
//! nothing a Fetch of it reads. Waking the long polls of those partitions anyway costs the DB
//! thread a re-read of every waiting long poll's partitions per such request: 64 long polls of
//! 1,000 partitions, woken by an empty transaction of the same 1,000 partitions or a no-op
//! DeleteRecords of one of them in a loop, ran 64,000 partition reads per request and held
//! every other client's requests behind them.

use super::idle_cost::{
    fetches_at_rest, fetches_executed, median_produce_latency, open_long_polls, LONG_POLLS,
    PARTITIONS,
};
use crate::common::{create_producer, TestResult};
use crate::fixtures::topic_with_partitions;
use crate::setup::TestContext;
use crate::wire::Wire;
use kafka_protocol::messages::delete_records_request::{
    DeleteRecordsPartition, DeleteRecordsRequest, DeleteRecordsTopic,
};
use kafka_protocol::messages::TopicName;
use kafka_protocol::protocol::StrBytes;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// What a loop of no-op requests may cost the long polls: none per request. The long polls
/// take no safety-net re-check (1,000 partitions each, more than the shared allowance of
/// `SAFETY_NET_PARTITIONS_PER_INTERVAL`, 256, ever grants one) and reach no deadline while
/// the test runs, so the broker runs none of their attempts at all; the two allow for a
/// stray Fetch of another client (the counter is the broker's). Long polls woken by every
/// request run 64 per request.
const ALLOWED_ATTEMPTS: i64 = 2;

/// A DeleteRecords v1 of partition 0 of `topic` before offset 0: with its log start at 0 it
/// moves nothing. One partition is enough: every long poll watches it, and a wake-up makes
/// each re-read all its partitions (a DeleteRecords of many partitions costs the DB thread
/// its own statements per partition besides).
fn noop_delete_records(topic: &str) -> DeleteRecordsRequest {
    DeleteRecordsRequest::default()
        .with_topics(vec![DeleteRecordsTopic::default()
            .with_name(TopicName(StrBytes::from_string(topic.to_string())))
            .with_partitions(vec![DeleteRecordsPartition::default()
                .with_partition_index(0)
                .with_offset(0)])])
        .with_timeout_ms(10_000)
}

/// One no-op request of the kind [`spam`] loops on.
#[derive(Clone, Copy)]
enum Noop {
    /// AddPartitionsToTxn of every watched partition, then EndTxn (commit), writing nothing.
    EmptyTransaction,
    /// DeleteRecords of a watched partition before offset 0.
    DeleteRecords,
}

/// Run `noop` against `topic` in a loop until `stop`, counting the requests in `sent`.
async fn spam(
    noop: Noop,
    topic: String,
    txn_id: String,
    stop: Arc<AtomicBool>,
    sent: Arc<AtomicUsize>,
) -> Result<(), String> {
    let mut wire = Wire::connect().await.map_err(|e| e.to_string())?;
    let partitions: Vec<i32> = (0..PARTITIONS).collect();
    let (code, producer_id, epoch) = wire
        .init_producer_id(Some(&txn_id), 60_000)
        .await
        .map_err(|e| e.to_string())?;
    if code != 0 {
        return Err(format!("InitProducerId answered {code}"));
    }
    while !stop.load(Ordering::Relaxed) {
        match noop {
            Noop::EmptyTransaction => {
                let added = wire
                    .add_partitions(
                        &txn_id,
                        producer_id,
                        epoch,
                        &[(topic.as_str(), &partitions[..])],
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                if let Some(refused) = added.iter().find(|(_, _, code)| *code != 0) {
                    return Err(format!("AddPartitionsToTxn refused {refused:?}"));
                }
                let code = wire
                    .end_txn(&txn_id, producer_id, epoch, true)
                    .await
                    .map_err(|e| e.to_string())?;
                if code != 0 {
                    return Err(format!("EndTxn answered {code}"));
                }
            }
            Noop::DeleteRecords => {
                let response = wire
                    .call(1, &noop_delete_records(&topic))
                    .await
                    .map_err(|e| e.to_string())?;
                let refused = response
                    .topics
                    .iter()
                    .flat_map(|t| t.partitions.iter())
                    .find(|p| p.error_code != 0 || p.low_watermark != 0);
                if let Some(p) = refused {
                    return Err(format!("DeleteRecords answered {p:?}"));
                }
            }
        }
        sent.fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
}

/// What [`measure`] saw while a loop of no-op requests ran.
struct Measured {
    /// The median latency of another client's Produce, or why a Produce failed.
    during: Result<Duration, String>,
    /// How the loop ended.
    looped: Result<(), String>,
    /// The broker's Fetch attempts meanwhile.
    attempts: i64,
    /// No-op requests answered.
    sent: usize,
}

impl Measured {
    /// The median Produce latency and the requests sent, or the error of a Produce or of the
    /// loop: a loop that failed, or sent nothing, measured nothing.
    fn completed(self, what: &str) -> Result<(Duration, usize), Box<dyn std::error::Error>> {
        self.looped
            .map_err(|e| format!("the loop of {what}: {e}"))?;
        let during = self
            .during
            .map_err(|e| format!("Produce beside {what}: {e}"))?;
        if self.sent == 0 {
            return Err(format!("no {what} ran").into());
        }
        Ok((during, self.sent))
    }
}

/// Time another client's Produce while `noop` runs in a loop, and count the broker's Fetch
/// attempts meanwhile (from a counter at rest, so with long polls open they are theirs).
/// The attempts are counted whatever became of the Produces and the loop: long polls woken
/// by every request can hold both past their timeouts, and it is the attempts that say so.
async fn measure(
    ctx: &TestContext,
    noop: Noop,
    watched: &str,
    other: &str,
    txn_id: &str,
) -> Result<Measured, Box<dyn std::error::Error>> {
    let producer = create_producer()?;
    median_produce_latency(&producer, other).await?; // warm-up: connection and metadata
    let watch_start = fetches_at_rest(ctx, 0, "before the no-op requests").await?;
    let stop = Arc::new(AtomicBool::new(false));
    let sent = Arc::new(AtomicUsize::new(0));
    let task = tokio::spawn(spam(
        noop,
        watched.to_string(),
        txn_id.to_string(),
        stop.clone(),
        sent.clone(),
    ));
    let during = median_produce_latency(&producer, other)
        .await
        .map_err(|e| e.to_string());
    stop.store(true, Ordering::Relaxed);
    let looped = match task.await {
        Ok(result) => result,
        Err(e) => Err(format!("its task died: {e}")),
    };
    // The counter is published at most once a second.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let attempts = fetches_executed(ctx).await? - watch_start;
    Ok(Measured {
        during,
        looped,
        attempts,
        sent: sent.load(Ordering::Relaxed),
    })
}

/// InitProducerId of `txn_id` (no transaction open): its producer id and epoch.
async fn reinit(
    wire: &mut Wire,
    txn_id: &str,
    producer_id: &mut i64,
    epoch: &mut i16,
) -> TestResult {
    let (code, id, next) = wire.init_producer_id(Some(txn_id), 60_000).await?;
    assert_eq!(code, 0, "InitProducerId after the abort");
    (*producer_id, *epoch) = (id, next);
    Ok(())
}

/// Wait until the transaction of `txn_id` is CompleteAbort (the worker's timeout check runs
/// every 10 s).
async fn wait_for_timeout_abort(ctx: &TestContext, txn_id: &str) -> TestResult {
    let started = Instant::now();
    loop {
        let state: Option<String> = ctx
            .db()
            .query_opt(
                "SELECT state FROM kafka.transactions WHERE transactional_id = $1",
                &[&txn_id],
            )
            .await?
            .map(|row| row.get(0));
        if state.as_deref() == Some("CompleteAbort") {
            println!("   aborted by its timeout after {:?}", started.elapsed());
            return Ok(());
        }
        if started.elapsed() > Duration::from_secs(40) {
            return Err(format!("the transaction is still {state:?} after 40 s").into());
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// How long [`abort_empty_transactions`] may take: five aborts take well under a second and
/// the worker's timeout check, which runs every 10 s, aborts the last within 40 s.
const ABORTS_WITHIN: Duration = Duration::from_secs(90);

/// Five empty transactions of every partition of `watched`, each aborted by an InitProducerId,
/// and a sixth left open with a 1 s timeout until the worker's timeout check aborts it.
async fn abort_empty_transactions(ctx: &TestContext, watched: &str) -> TestResult {
    let partitions: Vec<i32> = (0..PARTITIONS).collect();
    let mut wire = Wire::connect().await?;
    let abort_id = ctx.unique_topic("lp-noop-cost-abort").await;
    let (code, mut producer_id, mut epoch) = wire.init_producer_id(Some(&abort_id), 60_000).await?;
    assert_eq!(code, 0, "InitProducerId");
    for round in 0..5 {
        let added = wire
            .add_partitions(&abort_id, producer_id, epoch, &[(watched, &partitions[..])])
            .await?;
        assert!(added.iter().all(|(_, _, code)| *code == 0), "{added:?}");
        // InitProducerId of an open transaction aborts it and answers CONCURRENT_TRANSACTIONS
        // (51), as Kafka 3.7 does; the retry gets the next epoch.
        let (code, _, _) = wire.init_producer_id(Some(&abort_id), 60_000).await?;
        assert_eq!(code, 51, "InitProducerId {round} aborting the transaction");
        reinit(&mut wire, &abort_id, &mut producer_id, &mut epoch).await?;
    }
    // One more left open with a 1 s timeout: the worker's timeout check aborts it.
    let timeout_id = ctx.unique_topic("lp-noop-cost-timeout").await;
    let (code, producer_id, epoch) = wire.init_producer_id(Some(&timeout_id), 1_000).await?;
    assert_eq!(code, 0, "InitProducerId of the timed-out transaction");
    let added = wire
        .add_partitions(
            &timeout_id,
            producer_id,
            epoch,
            &[(watched, &partitions[..])],
        )
        .await?;
    assert!(added.iter().all(|(_, _, code)| *code == 0), "{added:?}");
    wait_for_timeout_abort(ctx, &timeout_id).await
}

/// 64 read_committed long polls of 1,000 partitions run no Fetch attempt per empty
/// transaction of those partitions (ended by EndTxn, by an InitProducerId that aborts it, or
/// by its timeout) or per DeleteRecords of one of them that moves no log start, and beside
/// loops of those requests the long polls leave another client's Produce latency within a
/// small factor of what the same loop costs it before they open (the control: an empty
/// transaction of 1,000 partitions itself holds the Produce for tens of milliseconds). The
/// attempts are counted from a Fetch counter at rest. Sequential: it reads the broker's Fetch counter and times Produce.
pub async fn test_noop_changes_wake_no_long_poll() -> TestResult {
    println!("=== Test: No-op Changes Wake No Long Poll ===\n");

    let ctx = TestContext::new().await?;
    let watched = topic_with_partitions(&ctx, "lp-noop-cost", PARTITIONS).await?;
    let other = topic_with_partitions(&ctx, "lp-noop-cost-produce", 1).await?;
    let txn_id = ctx.unique_topic("lp-noop-cost-id").await;
    let producer = create_producer()?;
    median_produce_latency(&producer, &other).await?; // warm-up: connection and metadata
    let baseline = median_produce_latency(&producer, &other).await?;
    println!("Step 1: median Produce latency: {baseline:?}");

    // The control: what each loop itself costs another client's Produce, with no long poll
    // open. An empty transaction of 1,000 partitions is not free (the Produce waits behind
    // its AddPartitionsToTxn and EndTxn), so the long polls' cost is what they add to this.
    let loops = [
        (Noop::EmptyTransaction, "empty transactions (EndTxn)"),
        (Noop::DeleteRecords, "DeleteRecords that move nothing"),
    ];
    let mut controls = Vec::new();
    for (noop, what) in loops {
        let measured = measure(&ctx, noop, &watched, &other, &txn_id).await?;
        let (control, sent) = measured.completed(what)?;
        println!("   beside {sent} {what} and no long poll: {control:?}");
        controls.push(control);
    }

    println!("Step 2: {LONG_POLLS} read_committed long polls of {PARTITIONS} partitions...");
    let (stream, _) = open_long_polls(&ctx, &watched, 1).await?;

    for ((noop, what), control) in loops.into_iter().zip(controls) {
        println!("Step 3: {what} of the watched partitions while timing Produce...");
        let measured = measure(&ctx, noop, &watched, &other, &txn_id).await?;
        let attempts = measured.attempts;
        println!(
            "   {} requests: Produce {:?}, {attempts} Fetch attempts of the long polls",
            measured.sent, measured.during
        );
        assert!(
            attempts <= ALLOWED_ATTEMPTS,
            "{} {what} ran {attempts} Fetch attempts of read_committed long polls \
             (Produce beside them: {:?}; the loop: {:?})",
            measured.sent,
            measured.during,
            measured.looped
        );
        let (during, _) = measured.completed(what)?;
        let bound = (control * 3).max(control + Duration::from_millis(50));
        assert!(
            during <= bound,
            "the long polls slowed another client's Produce beside {what} from {control:?} \
             to {during:?} (bound {bound:?})"
        );
    }

    println!("Step 4: empty transactions aborted by InitProducerId and by their timeout...");
    let watch_start = fetches_at_rest(&ctx, 0, "before the aborts").await?;
    // The attempts are counted whatever became of the aborts: aborts that woke every long
    // poll would hold the DB thread until they time out, and it is the attempts that say why.
    let aborted =
        match tokio::time::timeout(ABORTS_WITHIN, abort_empty_transactions(&ctx, &watched)).await {
            Ok(result) => result.map_err(|e| e.to_string()),
            Err(_) => Err(format!("not done after {ABORTS_WITHIN:?}")),
        };
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let attempts = fetches_executed(&ctx).await? - watch_start;
    println!("   Fetch attempts of the long polls meanwhile: {attempts} (the aborts: {aborted:?})");
    // The timeout wait spans several safety-net intervals, but a long poll of 1,000
    // partitions never takes the safety net's re-check (see ALLOWED_ATTEMPTS).
    assert!(
        attempts <= ALLOWED_ATTEMPTS,
        "aborts of empty transactions ran {attempts} Fetch attempts of read_committed \
         long polls (the aborts: {aborted:?})"
    );
    aborted.map_err(|e| format!("the aborts: {e}"))?;
    drop(stream);

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}
