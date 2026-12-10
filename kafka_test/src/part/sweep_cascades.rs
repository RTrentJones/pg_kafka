//! The rows an on-demand sweep deletes without naming them: the ON DELETE CASCADE children
//! of the terminal transactions it prunes (kafka.txn_partitions, kafka.txn_groups,
//! kafka.txn_pending_offsets) and of the sequences of the producers it prunes
//! (kafka.producer_batches), and the sequences themselves. Other transactions hold such
//! rows without holding their parent: a worker batch's DeleteTopics deletes a topic's
//! sequence, batch, txn_partitions and pending-offset rows through the topics' foreign
//! keys, and an operator's transaction can delete or lock them directly. The sweep must
//! skip a parent whose children it cannot lock at once, as it skips a held parent.

use super::sweep_races::{
    backend_pid, count_of, drop_topics, plain_topic, release, sweep_against_two_writes,
    sweeper_session, wire_err,
};
use crate::common::TestResult;
use crate::wire::requests::{conn, s};
use crate::wire::{read_response, request_frame};
use crate::worker::{boxed, into_test_result, session, unique, SendResult};
use kafka_protocol::messages::delete_topics_request::DeleteTopicsRequest;
use kafka_protocol::messages::init_producer_id_request::InitProducerIdRequest;
use kafka_protocol::messages::{ProducerId, TopicName, TransactionalId};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio_postgres::Client;

/// A producer id never issued by the sequence (negative), idle for 30 years, with a
/// sequence row and one cached batch on partition 0 of `topic`, as an idempotent
/// producer that appended there and went away leaves them.
async fn idle_producer_on(db: &Client, topic: i32) -> SendResult<i64> {
    let producer: i64 = db
        .query_one(
            "INSERT INTO kafka.producer_ids (producer_id, created_at, last_active_at)
             VALUES (-(floor(random() * 1000000)::bigint + 1) * 1000000 - 21,
                     now() - INTERVAL '30 years', now() - INTERVAL '30 years')
             RETURNING producer_id",
            &[],
        )
        .await
        .map_err(boxed)?
        .get(0);
    db.execute(
        "INSERT INTO kafka.producer_sequences (producer_id, topic_id, partition_id,
                                               last_sequence, updated_at)
         VALUES ($1, $2, 0, 3, now() - INTERVAL '30 years')",
        &[&producer, &topic],
    )
    .await
    .map_err(boxed)?;
    db.execute(
        "INSERT INTO kafka.producer_batches (producer_id, topic_id, partition_id,
                                             first_sequence, last_sequence, base_offset)
         VALUES ($1, $2, 0, 0, 3, 0)",
        &[&producer, &topic],
    )
    .await
    .map_err(boxed)?;
    Ok(producer)
}

async fn producers_left(db: &Client, ids: &[i64]) -> SendResult<Vec<i64>> {
    Ok(db
        .query(
            "SELECT producer_id FROM kafka.producer_ids WHERE producer_id = ANY ($1)
             ORDER BY 1",
            &[&ids],
        )
        .await
        .map_err(boxed)?
        .iter()
        .map(|r| r.get(0))
        .collect())
}

async fn transactions_left(db: &Client, ids: &[String]) -> SendResult<Vec<String>> {
    Ok(db
        .query(
            "SELECT transactional_id FROM kafka.transactions
             WHERE transactional_id = ANY ($1) ORDER BY 1",
            &[&ids],
        )
        .await
        .map_err(boxed)?
        .iter()
        .map(|r| r.get(0))
        .collect())
}

/// A write of producer `id`'s row that changes nothing the prune decides on, as the
/// batch's next request (an idempotent Produce refreshing the producer,
/// `read_producer_state`) writes it: it waits for a sweep that holds the row.
fn touch_producer(id: i64) -> String {
    format!("UPDATE kafka.producer_ids SET epoch = epoch WHERE producer_id = {id}")
}

/// The same for a transaction row (InitProducerId, EndTxn and AddPartitionsToTxn write it).
fn touch_transaction(id: &str) -> String {
    format!(
        "UPDATE kafka.transactions SET producer_epoch = producer_epoch
         WHERE transactional_id = '{id}'"
    )
}

/// The sweep's terminal-transaction prune and stale-producer prune lock the parent rows
/// they delete `FOR UPDATE SKIP LOCKED`, but their deletes cascade (or, for the
/// sequences, are written out) to child rows without locking them first: a child row
/// another transaction held made the sweep wait for it in the lock manager, holding the
/// parent and every other row the pass had deleted or locked (offset counters of the
/// partitions it expired among them), with the session's lock_timeout (0, unbounded, by
/// default). A worker batch whose DeleteTopics held the children and whose next request
/// wrote one of those rows closed a cycle: the deadlock detector failed the sweep or the
/// request after a second, and the DB thread served no client meanwhile. An operator
/// holding the children made every worker statement that needed a row of the pass wait
/// out the worker's lock timeout.
///
/// Asserts, with a writer playing the batch, in two rounds: (1) producer A idle for 30
/// years with a sequence and a cached batch on topic S, producer B the same on topic S2;
/// the writer deletes S (a DeleteTopics: the cascade holds A's sequence and batch); a
/// sweep runs; once it waits, or returned, the writer updates A's row (a Produce of A
/// refreshing it) and commits. (2) four terminal transactions idle for 30 years, with a
/// txn_partitions row, a txn_groups row, a txn_pending_offsets row, and (the fourth) a
/// txn_partitions row of another topic; the writer deletes the first three's children
/// and holds them; the same sweep, then the writer updates the first transaction's row.
/// In both rounds neither the sweep nor the writer fails, the sweep never waits for the
/// writer, the parents whose children were held are kept, the others pruned, and the
/// next sweep prunes the kept ones.
pub async fn test_sweep_never_waits_for_a_cascaded_child_row() -> TestResult {
    into_test_result(cascaded_children().await)
}

async fn cascaded_children() -> SendResult<()> {
    println!("=== Test: the sweep never waits for a child row its deletes cascade to ===\n");
    let sweeper = sweeper_session().await?;
    let observer = session().await?;
    let writer = session().await?;
    writer
        .batch_execute("SET statement_timeout = '30s'")
        .await
        .map_err(boxed)?;
    let mut topics = Vec::new();
    let mut producers = Vec::new();
    let prefix = unique("cascade-txn");
    let txns: Vec<String> = (1..=4).map(|i| format!("{prefix}-{i}")).collect();
    let result: SendResult<()> = async {
        let (_, s1) = plain_topic(&sweeper, "cascade-s").await?;
        let (_, s2) = plain_topic(&sweeper, "cascade-s2").await?;
        topics.extend([s1, s2]);
        let a = idle_producer_on(&sweeper, s1).await?;
        let b = idle_producer_on(&sweeper, s2).await?;
        producers.extend([a, b]);
        println!("Round 1: producers {a} (topic {s1}) and {b} (topic {s2}) idle for 30 years");
        let (swept, written, waited) = sweep_against_two_writes(
            &sweeper,
            &observer,
            &writer,
            &format!("DELETE FROM kafka.topics WHERE id = {s1}"),
            &touch_producer(a),
        )
        .await?;
        let left = producers_left(&sweeper, &[a, b]).await?;
        println!(
            "   sweep {swept:?}, writer error {written:?}, the sweep waited: {waited}; \
             producers left {left:?}"
        );
        let swept = swept.map_err(|e| format!("round 1: the sweep failed: {e}"))?;
        if let Some(e) = written {
            return Err(format!("round 1: the writer failed: {e}").into());
        }
        if waited {
            return Err("round 1: the producer prune waited for a held sequence row".into());
        }
        if left != [a] || count_of(&swept, "stale_producers") < 1 {
            return Err(format!(
                "round 1: expected only producer {a} (its children held) kept, left {left:?}"
            )
            .into());
        }
        sweeper
            .query("SELECT * FROM pg_kafka_run_retention_sweep(0, 60)", &[])
            .await
            .map_err(boxed)?;
        let left = producers_left(&sweeper, &[a]).await?;
        if !left.is_empty() {
            return Err(format!("round 1: the next sweep kept producer {a}").into());
        }

        let (_, t) = plain_topic(&sweeper, "cascade-t").await?;
        let (_, t2) = plain_topic(&sweeper, "cascade-t2").await?;
        topics.extend([t, t2]);
        let owner: i64 = sweeper
            .query_one(
                "INSERT INTO kafka.producer_ids (producer_id, created_at, last_active_at)
                 VALUES (-(floor(random() * 1000000)::bigint + 1) * 1000000 - 22,
                         now(), now())
                 RETURNING producer_id",
                &[],
            )
            .await
            .map_err(boxed)?
            .get(0);
        producers.push(owner);
        for id in &txns {
            sweeper
                .execute(
                    "INSERT INTO kafka.transactions (transactional_id, producer_id,
                                                     producer_epoch, state, last_updated_at)
                     VALUES ($1, $2, 0, 'CompleteCommit', now() - INTERVAL '30 years')",
                    &[id, &owner],
                )
                .await
                .map_err(boxed)?;
        }
        for (sql, id) in [
            (
                "INSERT INTO kafka.txn_partitions VALUES ($1, $2, 0)",
                (&txns[0], t),
            ),
            (
                "INSERT INTO kafka.txn_pending_offsets (transactional_id, group_id, topic_id,
                                                        partition_id, pending_offset)
                 VALUES ($1, 'cascade-group', $2, 0, 1)",
                (&txns[2], t),
            ),
            (
                "INSERT INTO kafka.txn_partitions VALUES ($1, $2, 0)",
                (&txns[3], t2),
            ),
        ] {
            sweeper.execute(sql, &[id.0, &id.1]).await.map_err(boxed)?;
        }
        sweeper
            .execute(
                "INSERT INTO kafka.txn_groups VALUES ($1, 'cascade-group')",
                &[&txns[1]],
            )
            .await
            .map_err(boxed)?;
        println!("Round 2: terminal transactions {txns:?} idle for 30 years");
        let (swept, written, waited) = sweep_against_two_writes(
            &sweeper,
            &observer,
            &writer,
            &format!(
                "DELETE FROM kafka.txn_partitions WHERE transactional_id = '{}';
                 DELETE FROM kafka.txn_groups WHERE transactional_id = '{}';
                 DELETE FROM kafka.txn_pending_offsets WHERE transactional_id = '{}'",
                txns[0], txns[1], txns[2]
            ),
            &touch_transaction(&txns[0]),
        )
        .await?;
        let left = transactions_left(&sweeper, &txns).await?;
        println!(
            "   sweep {swept:?}, writer error {written:?}, the sweep waited: {waited}; \
             transactions left {left:?}"
        );
        let swept = swept.map_err(|e| format!("round 2: the sweep failed: {e}"))?;
        if let Some(e) = written {
            return Err(format!("round 2: the writer failed: {e}").into());
        }
        if waited {
            return Err("round 2: the terminal-transaction prune waited for a child row".into());
        }
        if left != txns[..3] || count_of(&swept, "terminal_transactions") < 1 {
            return Err(format!(
                "round 2: expected the three with held children kept, left {left:?}"
            )
            .into());
        }
        sweeper
            .query("SELECT * FROM pg_kafka_run_retention_sweep(0, 60)", &[])
            .await
            .map_err(boxed)?;
        let left = transactions_left(&sweeper, &txns).await?;
        if !left.is_empty() {
            return Err(format!("round 2: the next sweep kept {left:?}").into());
        }
        Ok(())
    }
    .await;
    sweeper
        .execute(
            "DELETE FROM kafka.transactions WHERE transactional_id = ANY ($1)",
            &[&txns],
        )
        .await
        .map_err(boxed)?;
    for sql in [
        "DELETE FROM kafka.producer_sequences WHERE producer_id = ANY ($1)",
        "DELETE FROM kafka.producer_ids WHERE producer_id = ANY ($1)",
    ] {
        sweeper.execute(sql, &[&producers]).await.map_err(boxed)?;
    }
    drop_topics(&sweeper, &topics).await?;
    release(&sweeper).await?;
    result?;
    println!("✅ the sweep skipped the parents of held children and neither side failed");
    Ok(())
}

/// Whether backend `pid` sleeps (the producer prune's test pause).
async fn sleeping(db: &Client, pid: i32) -> SendResult<bool> {
    Ok(db
        .query_one(
            "SELECT COALESCE(wait_event_type = 'Timeout' AND wait_event = 'PgSleep', false)
             FROM pg_stat_activity WHERE pid = $1",
            &[&pid],
        )
        .await
        .map_err(boxed)?
        .get(0))
}

/// The review's reproduction against the worker itself, made deterministic: an
/// on-demand sweep deleted an idle terminal transaction X (its turn comes before the
/// producer prune's) and paused in its producer prune, after its snapshot, before an
/// idle producer's locks (`pg_kafka.test_producer_prune_pause_ms`); meanwhile one
/// connection pipelined DeleteTopics of topic D, where that producer has its sequence
/// and a cached batch, and InitProducerId of X, which the worker ran in one group-commit
/// batch. The DeleteTopics held the producer's sequence and batch rows through the
/// cascade and the InitProducerId waited for X's row, which the sweep held; the prune
/// then waited for the sequence row: deadlock, which failed the sweep or the batch after
/// a second, with the DB thread serving no other client meanwhile. (The review's run had
/// a Produce waiting for an offset counter the sweep held instead: any row of the pass
/// closes the cycle.)
///
/// Asserts: both requests answered NONE, the sweep returns, the producer is kept by it
/// (its children were held) and pruned by the next sweep.
pub async fn test_sweep_never_deadlocks_with_a_delete_topics_batch() -> TestResult {
    into_test_result(delete_topics_batch().await)
}

async fn delete_topics_batch() -> SendResult<()> {
    println!(
        "=== Test: the sweep never deadlocks with DeleteTopics + InitProducerId in one batch ===\n"
    );
    let sweeper = sweeper_session().await?;
    let observer = session().await?;
    let mut topics = Vec::new();
    let mut producers = Vec::new();
    let txn = unique("cascade-x");
    let result: SendResult<()> = async {
        let owner: i64 = sweeper
            .query_one(
                "INSERT INTO kafka.producer_ids (producer_id, transactional_id, created_at,
                                                 last_active_at)
                 VALUES (-(floor(random() * 1000000)::bigint + 1) * 1000000 - 23, $1,
                         now(), now())
                 RETURNING producer_id",
                &[&txn],
            )
            .await
            .map_err(boxed)?
            .get(0);
        producers.push(owner);
        sweeper
            .execute(
                "INSERT INTO kafka.transactions (transactional_id, producer_id, producer_epoch,
                                                 state, last_updated_at)
                 VALUES ($1, $2, 0, 'CompleteCommit', now() - INTERVAL '30 years')",
                &[&txn, &owner],
            )
            .await
            .map_err(boxed)?;
        let (d_name, d) = plain_topic(&sweeper, "cascade-d").await?;
        topics.push(d);
        let p = idle_producer_on(&sweeper, d).await?;
        producers.push(p);
        println!("Step 1: terminal transaction {txn} idle; producer {p} idle on topic {d}");
        sweeper
            .batch_execute("SET pg_kafka.test_producer_prune_pause_ms = 1500")
            .await
            .map_err(boxed)?;
        let pid = backend_pid(&sweeper).await?;
        let sweep = async {
            sweeper
                .query("SELECT * FROM pg_kafka_run_retention_sweep(0, 60)", &[])
                .await
                .map(|rows| {
                    rows.iter()
                        .map(|r| (r.get::<_, String>(0), r.get::<_, i64>(1)))
                        .collect::<Vec<_>>()
                })
                .map_err(|e| format!("{e:?}"))
        };
        let batch_of_two = async {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !sleeping(&observer, pid).await? {
                if Instant::now() > deadline {
                    return Err("the sweep never reached its producer prune pause".into());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let mut delete = DeleteTopicsRequest::default();
            delete.timeout_ms = 30_000;
            delete.topic_names = vec![TopicName(s(&d_name))];
            let mut init = InitProducerIdRequest::default();
            init.transactional_id = Some(TransactionalId(s(&txn)));
            init.transaction_timeout_ms = 60_000;
            init.producer_id = ProducerId(-1);
            init.producer_epoch = -1;
            let mut frames = request_frame(1, 1, &delete);
            frames.extend(request_frame(1, 2, &init));
            let mut c = conn().await.map_err(|e| wire_err(&*e))?;
            c.write_all(&frames).await.map_err(boxed)?;
            let started = Instant::now();
            let (cid, deleted) = read_response::<DeleteTopicsRequest>(&mut c, 1)
                .await
                .map_err(|e| wire_err(&*e))?;
            let delete_code = deleted.responses.first().map_or(-1, |r| r.error_code);
            let (cid2, initialized) = read_response::<InitProducerIdRequest>(&mut c, 1)
                .await
                .map_err(|e| wire_err(&*e))?;
            if initialized.producer_id.0 >= 0 {
                producers.push(initialized.producer_id.0);
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((
                (cid, delete_code),
                (cid2, initialized.error_code),
                started.elapsed(),
            ))
        };
        let (swept, answered) = tokio::join!(sweep, batch_of_two);
        sweeper
            .batch_execute("RESET pg_kafka.test_producer_prune_pause_ms")
            .await
            .map_err(boxed)?;
        let (delete, init, took) = answered?;
        let left = producers_left(&sweeper, &[p]).await?;
        println!(
            "Step 2: sweep {swept:?}; DeleteTopics (correlation, code) {delete:?}, \
             InitProducerId {init:?} after {took:?}; producers left {left:?}"
        );
        let swept = swept.map_err(|e| format!("the sweep failed: {e}"))?;
        if delete != (1, 0) || init != (2, 0) {
            return Err(format!(
                "the batch failed: DeleteTopics {delete:?}, InitProducerId {init:?}"
            )
            .into());
        }
        if count_of(&swept, "terminal_transactions") < 1 {
            return Err(format!("the sweep did not delete {txn} first").into());
        }
        if left != [p] {
            return Err(format!("the sweep pruned producer {p} through held rows").into());
        }
        sweeper
            .query("SELECT * FROM pg_kafka_run_retention_sweep(0, 60)", &[])
            .await
            .map_err(boxed)?;
        if !producers_left(&sweeper, &[p]).await?.is_empty() {
            return Err(format!("the next sweep kept producer {p}").into());
        }
        Ok(())
    }
    .await;
    sweeper
        .execute(
            "DELETE FROM kafka.transactions WHERE transactional_id = $1",
            &[&txn],
        )
        .await
        .map_err(boxed)?;
    for sql in [
        "DELETE FROM kafka.producer_sequences WHERE producer_id = ANY ($1)",
        "DELETE FROM kafka.producer_ids WHERE producer_id = ANY ($1)",
    ] {
        sweeper.execute(sql, &[&producers]).await.map_err(boxed)?;
    }
    drop_topics(&sweeper, &topics).await?;
    release(&sweeper).await?;
    result?;
    println!("✅ the batch and the sweep both completed");
    Ok(())
}
