//! A transaction end wakes only the read_committed long polls of its partitions.
//!
//! InitProducerId of an idempotent producer ends no transaction, and EndTxn of a
//! one-partition transaction changes what a read_committed Fetch of that partition reads,
//! nothing else: neither may re-read the partitions of read_committed long polls watching
//! other partitions. 64 read_committed long polls of 1,000 partitions each, re-read once per
//! InitProducerId or EndTxn, cost the DB thread 64,000 partition reads each time, which holds
//! every other client's requests behind them.

use super::idle_cost::{
    fetches_executed, median_produce_latency, open_long_polls, LONG_POLLS, PARTITIONS,
};
use crate::common::{create_producer, TestResult};
use crate::fixtures::topic_with_partitions;
use crate::setup::TestContext;
use crate::wire::records::batch;
use crate::wire::Wire;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// One-partition transactions committed while the long polls wait.
const TRANSACTIONS: usize = 20;

/// How long the transactions may take. 20 one-partition transactions take well under a
/// second; a transaction end that woke every read_committed long poll re-reads their 64,000
/// partitions per EndTxn and holds the next request behind them, so the commits are cut off
/// here and the Fetch attempts they caused reported, rather than running into the runner's
/// timeout with nothing said.
const COMMITS_WITHIN: Duration = Duration::from_secs(60);

/// InitProducerIds a loop must have had answered beside the 20 timed Produces to have been
/// a load (it answers about one per Produce).
const MIN_INIT_PRODUCER_IDS: usize = 5;

/// Send idempotent InitProducerIds in a loop while timing another client's Produce to
/// `other`: `(median Produce latency, InitProducerIds answered)`.
async fn produce_beside_init_producer_ids(
    producer: &rdkafka::producer::FutureProducer,
    other: &str,
) -> Result<(Duration, usize), Box<dyn std::error::Error>> {
    let stop = Arc::new(AtomicBool::new(false));
    let sent = Arc::new(AtomicUsize::new(0));
    let spam = {
        let (stop, sent) = (stop.clone(), sent.clone());
        tokio::spawn(async move {
            let mut wire = Wire::connect().await.map_err(|e| e.to_string())?;
            while !stop.load(Ordering::Relaxed) {
                let (code, _, _) = wire
                    .init_producer_id(None, 60_000)
                    .await
                    .map_err(|e| e.to_string())?;
                if code != 0 {
                    return Err(format!("InitProducerId answered {code}"));
                }
                sent.fetch_add(1, Ordering::Relaxed);
            }
            Ok::<(), String>(())
        })
    };
    let during = median_produce_latency(producer, other)
        .await
        .map_err(|e| e.to_string());
    stop.store(true, Ordering::Relaxed);
    spam.await??;
    let sent = sent.load(Ordering::Relaxed);
    // A loop that died, or answered next to nothing, loaded nothing.
    assert!(
        sent >= MIN_INIT_PRODUCER_IDS,
        "only {sent} InitProducerIds ran beside the Produces"
    );
    Ok((during?, sent))
}

/// Commit `TRANSACTIONS` transactions of one record each to partition 0 of `topic`.
async fn commit_one_partition_transactions(topic: &str, txn_id: &str) -> TestResult {
    let mut wire = Wire::connect().await?;
    let (code, producer_id, epoch) = wire.init_producer_id(Some(txn_id), 60_000).await?;
    assert_eq!(code, 0, "InitProducerId");
    for i in 0..TRANSACTIONS {
        let added = wire
            .add_partitions(txn_id, producer_id, epoch, &[(topic, &[0])])
            .await?;
        assert!(added.iter().all(|(_, _, code)| *code == 0), "{added:?}");
        let sequence = i32::try_from(i)?;
        let records = batch(&["v"], producer_id, epoch, sequence, true, None);
        let (code, _) = wire.produce(topic, 0, records, Some(txn_id)).await?;
        assert_eq!(code, 0, "transactional Produce {i}");
        assert_eq!(wire.end_txn(txn_id, producer_id, epoch, true).await?, 0);
    }
    Ok(())
}

/// 64 read_committed long polls of 1,000 partitions run no Fetch attempt while a stream of
/// idempotent InitProducerIds runs and while 20 one-partition transactions of another topic
/// commit, and the long polls leave another client's Produce latency beside the
/// InitProducerIds within a small factor of what the same loop costs it before they open (the
/// control). The attempts are counted from a Fetch counter at rest. Sequential: it reads the broker's Fetch counter and
/// times Produce.
pub async fn test_transaction_ends_wake_only_their_partitions() -> TestResult {
    println!("=== Test: Transaction Ends Wake Only Their Partitions ===\n");

    let ctx = TestContext::new().await?;
    let watched = topic_with_partitions(&ctx, "lp-txn-cost", PARTITIONS).await?;
    let txn_topic = topic_with_partitions(&ctx, "lp-txn-cost-txn", 1).await?;
    let other = topic_with_partitions(&ctx, "lp-txn-cost-produce", 1).await?;
    let txn_id = ctx.unique_topic("lp-txn-cost-id").await;
    let producer = create_producer()?;
    median_produce_latency(&producer, &other).await?; // warm-up: connection and metadata
    let baseline = median_produce_latency(&producer, &other).await?;
    println!("Step 1: median Produce latency: {baseline:?}");

    // The control: what the InitProducerIds themselves cost the Produce, with no long poll.
    let (control, sent) = produce_beside_init_producer_ids(&producer, &other).await?;
    println!("   with {sent} InitProducerIds and no long poll: {control:?}");

    println!("Step 2: {LONG_POLLS} read_committed long polls of {PARTITIONS} partitions...");
    let (stream, watch_start) = open_long_polls(&ctx, &watched, 1).await?;

    println!("Step 3: idempotent InitProducerIds while timing Produce...");
    let (during, sent) = produce_beside_init_producer_ids(&producer, &other).await?;
    println!("   median Produce latency with {sent} InitProducerIds: {during:?}");

    println!("Step 4: {TRANSACTIONS} one-partition transactions of another topic...");
    // The attempts are counted whatever became of the transactions: transaction ends that
    // wake every long poll hold the DB thread for so long that the commits time out, and
    // it is the attempts that say why.
    let committed = match tokio::time::timeout(
        COMMITS_WITHIN,
        commit_one_partition_transactions(&txn_topic, &txn_id),
    )
    .await
    {
        Ok(result) => result.map_err(|e| e.to_string()),
        Err(_) => Err(format!("not done after {COMMITS_WITHIN:?}")),
    };
    // The counter is published at most once a second.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let attempts = fetches_executed(&ctx).await? - watch_start;
    println!(
        "   Fetch attempts of the long polls meanwhile: {attempts} (the commits: {committed:?})"
    );
    drop(stream);

    assert!(
        attempts <= 2,
        "InitProducerIds and transaction ends of other partitions ran {attempts} Fetch \
         attempts of read_committed long polls (the commits: {committed:?})"
    );
    committed.map_err(|e| format!("the transactions: {e}"))?;
    let bound = (control * 3).max(control + Duration::from_millis(50));
    assert!(
        during <= bound,
        "the long polls slowed a Produce beside idempotent InitProducerIds from {control:?} \
         to {during:?} (bound {bound:?})"
    );

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}
