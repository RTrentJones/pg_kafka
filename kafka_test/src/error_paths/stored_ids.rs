//! Group ids and transactional ids longer than the schema stores.
//!
//! Both are leading columns of btree keys, and PostgreSQL refuses an index row over 2,704
//! bytes: an id that does not compress failed its first INSERT from about 2,700 bytes
//! (from half that where a key holds a transactional id and a group id), and the client
//! got UNKNOWN_SERVER_ERROR. Ids over 1,024 bytes are now refused before any statement
//! that would store them (PROTOCOL_DEVIATIONS "Group and transactional ids over 1,024
//! bytes").

use crate::common::{DynResult, TestResult};
use crate::error_codes::{
    INVALID_GROUP_ID, INVALID_REQUEST, INVALID_TXN_STATE, NONE, UNKNOWN_SERVER_ERROR,
};
use crate::setup::TestContext;
use crate::wire::requests::{conn, join_now, join_req, s};
use crate::wire::Wire;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequest, OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::{GroupId, TopicName};

/// The longest id stored (`storage::stored_ids::MAX_STORED_ID_BYTES`).
const MAX_STORED_ID_BYTES: usize = 1024;

/// An id of `len` bytes starting with `prefix` that does not compress: the rest is drawn
/// from 62 characters by a xorshift generator seeded from the prefix.
fn incompressible(prefix: &str, len: usize) -> String {
    const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let mut state = prefix.bytes().fold(0x9E37_79B9_7F4A_7C15_u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01B3)
    }) | 1;
    let mut id = String::with_capacity(len);
    id.push_str(prefix);
    while id.len() < len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let index = usize::try_from(state % 62).unwrap_or(0);
        id.push(char::from(ALPHABET[index]));
    }
    id.truncate(len);
    id
}

/// OffsetCommit v2 of offset 7 for partition 0 of `topic` as a simple consumer
/// (generation -1): the partition's error code.
async fn simple_commit(w: &mut Wire, group: &str, topic: &str) -> DynResult<i16> {
    let mut p = OffsetCommitRequestPartition::default();
    p.partition_index = 0;
    p.committed_offset = 7;
    let mut t = OffsetCommitRequestTopic::default();
    t.name = TopicName(s(topic));
    t.partitions = vec![p];
    let mut req = OffsetCommitRequest::default();
    req.group_id = GroupId(s(group));
    req.generation_id_or_member_epoch = -1;
    req.retention_time_ms = -1;
    req.topics = vec![t];
    let resp = w.call(2, &req).await?;
    Ok(resp.topics[0].partitions[0].error_code)
}

/// Finding 3 of the round-16 review: a transactional id or group id that does not
/// compress failed in the middle of a request with UNKNOWN_SERVER_ERROR once its index
/// row passed 2,704 bytes (a 3,000-byte transactional id at InitProducerId, a 3,000-byte
/// group id at OffsetCommit, 1,500 bytes of each at AddOffsetsToTxn).
///
/// Asserts:
/// * InitProducerId with a transactional id of 1,025, 3,000 or 30,000 bytes answers
///   INVALID_REQUEST and stores no producer;
/// * ids of exactly 1,024 incompressible bytes work together through InitProducerId,
///   AddOffsetsToTxn, TxnOffsetCommit and EndTxn (the widest key, both ids in one index
///   row), and the offset is committed;
/// * AddOffsetsToTxn with a 1,025- or 3,000-byte group id answers INVALID_GROUP_ID, leaves
///   no group and no open transaction behind, and a TxnOffsetCommit for it INVALID_TXN_STATE;
/// * OffsetCommit and JoinGroup with such a group id answer INVALID_GROUP_ID, and no
///   offset is stored;
/// * AddPartitionsToTxn, EndTxn and OffsetFetch with 30,000-byte ids nothing stores answer
///   as for any unknown id, never UNKNOWN_SERVER_ERROR.
pub async fn test_ids_longer_than_stored_are_refused_before_any_write() -> TestResult {
    println!("=== Test: ids longer than the schema stores are refused cleanly ===\n");
    let ctx = TestContext::new().await?;
    let topic = ctx.unique_topic("stored-ids").await;
    ctx.db()
        .execute(
            "INSERT INTO kafka.topics (name, partitions) VALUES ($1, 1)",
            &[&topic],
        )
        .await?;
    let prefix = format!("{topic}-");
    let like = format!("{prefix}%");
    let mut w = Wire::connect().await?;

    println!("Step 1: InitProducerId with transactional ids over the limit");
    for len in [3_000, 30_000, MAX_STORED_ID_BYTES + 1] {
        let id = incompressible(&prefix, len);
        let (code, producer_id, epoch) = w.init_producer_id(Some(&id), 60_000).await?;
        println!("  {len} bytes: error {code}, producer id {producer_id}, epoch {epoch}");
        assert_eq!(
            (code, producer_id),
            (INVALID_REQUEST, -1),
            "a {len}-byte transactional id"
        );
    }
    let stored: i64 = ctx
        .db()
        .query_one(
            "SELECT (SELECT count(*) FROM kafka.producer_ids WHERE transactional_id LIKE $1)
                  + (SELECT count(*) FROM kafka.transactions WHERE transactional_id LIKE $1)",
            &[&like],
        )
        .await?
        .get(0);
    assert_eq!(stored, 0, "a refused transactional id left rows");
    println!("✅ refused with INVALID_REQUEST, nothing stored\n");

    println!("Step 2: ids of exactly {MAX_STORED_ID_BYTES} incompressible bytes, together");
    let txn = incompressible(&prefix, MAX_STORED_ID_BYTES);
    let group = incompressible(&format!("{prefix}g"), MAX_STORED_ID_BYTES);
    let (code, producer_id, epoch) = w.init_producer_id(Some(&txn), 60_000).await?;
    assert_eq!(code, NONE, "InitProducerId at the limit");
    assert_eq!(
        w.add_offsets(&txn, producer_id, epoch, &group).await?,
        NONE,
        "AddOffsetsToTxn at the limit"
    );
    assert_eq!(
        w.txn_offset_commit(&txn, producer_id, epoch, &group, &topic, 0, 41)
            .await?,
        NONE,
        "TxnOffsetCommit at the limit"
    );
    assert_eq!(
        w.end_txn(&txn, producer_id, epoch, true).await?,
        NONE,
        "EndTxn at the limit"
    );
    let committed: i64 = ctx
        .db()
        .query_one(
            "SELECT committed_offset FROM kafka.consumer_offsets WHERE group_id = $1",
            &[&group],
        )
        .await?
        .get(0);
    assert_eq!(committed, 41);
    println!("✅ the widest keys fit: offset {committed} committed in the transaction\n");

    println!("Step 3: AddOffsetsToTxn and TxnOffsetCommit with group ids over the limit");
    for len in [MAX_STORED_ID_BYTES + 1, 3_000] {
        let long_group = incompressible(&format!("{prefix}h"), len);
        let code = w.add_offsets(&txn, producer_id, epoch, &long_group).await?;
        println!("  AddOffsetsToTxn, {len}-byte group id: error {code}");
        assert_eq!(code, INVALID_GROUP_ID, "AddOffsetsToTxn, {len} bytes");
        let code = w
            .txn_offset_commit(&txn, producer_id, epoch, &long_group, &topic, 0, 5)
            .await?;
        println!("  TxnOffsetCommit, {len}-byte group id: error {code}");
        assert_eq!(code, INVALID_TXN_STATE, "TxnOffsetCommit, {len} bytes");
    }
    let row = ctx
        .db()
        .query_one(
            // The group of step 2 stays registered until the next transaction begins.
            "SELECT (SELECT count(*) FROM kafka.txn_groups
                     WHERE transactional_id = $1 AND group_id <> $2),
                    (SELECT count(*) FROM kafka.txn_pending_offsets WHERE transactional_id = $1),
                    (SELECT state FROM kafka.transactions WHERE transactional_id = $1)",
            &[&txn, &group],
        )
        .await?;
    let (groups, pending, state): (i64, i64, String) = (row.get(0), row.get(1), row.get(2));
    assert_eq!(
        (groups, pending, state.as_str()),
        (0, 0, "CompleteCommit"),
        "a refused AddOffsetsToTxn left a group, an offset or an open transaction"
    );
    println!("✅ INVALID_GROUP_ID, and the refused request began no transaction\n");

    println!("Step 4: OffsetCommit and JoinGroup with group ids over the limit");
    for len in [MAX_STORED_ID_BYTES + 1, 3_000, 30_000] {
        let long_group = incompressible(&format!("{prefix}c"), len);
        let code = simple_commit(&mut w, &long_group, &topic).await?;
        println!("  OffsetCommit, {len}-byte group id: error {code}");
        assert_eq!(code, INVALID_GROUP_ID, "OffsetCommit, {len} bytes");
        let mut stream = conn().await?;
        let (code, ..) = join_now(
            &mut stream,
            &join_req(&long_group, "", "consumer", &["range"]),
        )
        .await?;
        println!("  JoinGroup, {len}-byte group id: error {code}");
        assert_eq!(code, INVALID_GROUP_ID, "JoinGroup, {len} bytes");
    }
    let stored: i64 = ctx
        .db()
        .query_one(
            "SELECT count(*) FROM kafka.consumer_offsets
             WHERE group_id LIKE $1 AND octet_length(group_id) > $2",
            &[&like, &i32::try_from(MAX_STORED_ID_BYTES)?],
        )
        .await?
        .get(0);
    assert_eq!(stored, 0, "a refused group id left an offset");
    assert_eq!(
        simple_commit(&mut w, &group, &topic).await?,
        NONE,
        "OffsetCommit at the limit"
    );
    println!("✅ INVALID_GROUP_ID, nothing stored; a group id at the limit commits\n");

    println!("Step 5: requests that only read a 30,000-byte id");
    let unknown_txn = incompressible(&format!("{prefix}u"), 30_000);
    let unknown_group = incompressible(&format!("{prefix}v"), 30_000);
    let added = w
        .add_partitions(&unknown_txn, producer_id, epoch, &[(&topic, &[0])])
        .await?;
    let ended = w.end_txn(&unknown_txn, producer_id, epoch, true).await?;
    let (fetch_error, fetched) = w.offset_fetch(&unknown_group, &topic, &[0], false).await?;
    println!(
        "  AddPartitionsToTxn {added:?}, EndTxn {ended}, OffsetFetch {fetch_error} {fetched:?}"
    );
    for code in added.iter().map(|a| a.2).chain([ended]) {
        assert!(
            code != NONE && code != UNKNOWN_SERVER_ERROR,
            "an unknown 30,000-byte transactional id answered {code}"
        );
    }
    assert_eq!(fetch_error, NONE);
    assert_eq!(
        fetched,
        vec![(0, -1, NONE)],
        "OffsetFetch of an unknown group"
    );
    println!("✅ answered as any unknown id\n");

    ctx.db()
        .batch_execute(&format!(
            "DELETE FROM kafka.consumer_offsets WHERE group_id LIKE '{like}';
             DELETE FROM kafka.transactions WHERE transactional_id LIKE '{like}';
             DELETE FROM kafka.producer_ids WHERE transactional_id LIKE '{like}'"
        ))
        .await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}
