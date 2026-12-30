//! Strings longer than Kafka reads are refused at every version.
//!
//! Kafka's generated readers refuse any string field longer than 0x7fff bytes, compact
//! (flexible versions) or not, and the broker closes the connection. A non-flexible version
//! cannot carry a longer one (its length is an `i16`) and cannot encode one back either, so
//! a 40,000-byte group id taken at a flexible version (JoinGroup v7, OffsetCommit v8,
//! AddOffsetsToTxn v3 + TxnOffsetCommit v3 + EndTxn) was stored, after which every ListGroups
//! v0-v2 closed its connection and the Java admin client could not list groups; a
//! 40,000-byte transactional id (InitProducerId v4) was stored and logged whole.

use crate::common::{get_bootstrap_servers, DynResult, TestResult};
use crate::fixtures::topic_with_partitions;
use crate::setup::TestContext;
use crate::wire::{read_frame_within, recv, request_frame, send, Wire};
use kafka_protocol::messages::add_offsets_to_txn_request::AddOffsetsToTxnRequest;
use kafka_protocol::messages::describe_groups_request::DescribeGroupsRequest;
use kafka_protocol::messages::init_producer_id_request::InitProducerIdRequest;
use kafka_protocol::messages::join_group_request::{JoinGroupRequest, JoinGroupRequestProtocol};
use kafka_protocol::messages::list_groups_request::ListGroupsRequest;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequest, OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequest, TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::{GroupId, ProducerId, TopicName, TransactionalId};
use kafka_protocol::protocol::{Request, StrBytes};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

/// The longest string Kafka reads.
const MAX_STRING: usize = 0x7fff;
/// The length of the ids the requests carry: past Kafka's limit.
const LONG: usize = 40_000;

fn s(value: &str) -> StrBytes {
    StrBytes::from_string(value.to_string())
}

/// `prefix` padded with `x` to `len` bytes.
fn long_id(prefix: &str, len: usize) -> String {
    let mut id = prefix.to_string();
    id.push_str(&"x".repeat(len - prefix.len()));
    id
}

/// Send `request` at `version` on a fresh connection and require the broker to close it
/// without answering.
async fn refused<R: Request>(what: &str, version: i16, request: &R) -> TestResult {
    let mut stream = TcpStream::connect(get_bootstrap_servers()).await?;
    stream.set_nodelay(true)?;
    stream
        .write_all(&request_frame(version, 1, request))
        .await?;
    stream.flush().await?;
    match read_frame_within(&mut stream, Duration::from_secs(10)).await? {
        None => {
            println!("   {what}: connection closed, unanswered");
            Ok(())
        }
        Some(frame) => Err(format!(
            "{what} with a {LONG}-byte string was answered ({} bytes) instead of refused",
            frame.len()
        )
        .into()),
    }
}

/// Rows anywhere in the schema holding a group or transactional id longer than Kafka reads.
async fn stored_long_ids(ctx: &TestContext) -> DynResult<i64> {
    let limit = i32::try_from(MAX_STRING)?;
    Ok(ctx
        .db()
        .query_one(
            "SELECT (SELECT count(*) FROM kafka.consumer_offsets WHERE octet_length(group_id) > $1)
                  + (SELECT count(*) FROM kafka.txn_groups WHERE octet_length(group_id) > $1)
                  + (SELECT count(*) FROM kafka.txn_pending_offsets
                     WHERE octet_length(group_id) > $1)
                  + (SELECT count(*) FROM kafka.transactions
                     WHERE octet_length(transactional_id) > $1)
                  + (SELECT count(*) FROM kafka.producer_ids
                     WHERE octet_length(transactional_id) > $1)",
            &[&limit],
        )
        .await?
        .get(0))
}

/// ListGroups `version` on a fresh connection answers NONE.
async fn list_groups_answers(version: i16) -> TestResult {
    let mut stream = TcpStream::connect(get_bootstrap_servers()).await?;
    send(&mut stream, version, 7, &ListGroupsRequest::default()).await?;
    let response = tokio::time::timeout(
        Duration::from_secs(10),
        recv::<ListGroupsRequest>(&mut stream, version, 7),
    )
    .await??;
    assert_eq!(response.error_code, 0, "ListGroups v{version}");
    println!(
        "   ListGroups v{version} answered with {} groups",
        response.groups.len()
    );
    Ok(())
}

/// A 40,000-byte group id at JoinGroup v7, OffsetCommit v8, AddOffsetsToTxn v3 and
/// TxnOffsetCommit v3, and a 40,000-byte transactional id at InitProducerId v4, close the
/// connection unanswered and store nothing; ListGroups v2 keeps answering, and a group id of
/// exactly 32,767 bytes is still read (DescribeGroups v5).
pub async fn test_strings_longer_than_kafka_reads_close_the_connection() -> TestResult {
    println!("=== Test: Strings Longer Than Kafka Reads Close The Connection ===\n");

    let ctx = TestContext::new().await?;
    let topic = topic_with_partitions(&ctx, "long-strings", 1).await?;
    let prefix = ctx.unique_group("long-strings").await;
    let group = long_id(&prefix, LONG);
    let stored_before = stored_long_ids(&ctx).await?;

    println!("Step 1: a {LONG}-byte group id...");
    let join = JoinGroupRequest::default()
        .with_group_id(GroupId(s(&group)))
        .with_session_timeout_ms(30_000)
        .with_rebalance_timeout_ms(30_000)
        .with_member_id(s(""))
        .with_protocol_type(s("consumer"))
        .with_protocols(vec![JoinGroupRequestProtocol::default()
            .with_name(s("range"))
            .with_metadata(bytes::Bytes::from_static(&[
                0, 1, 0, 0, 0, 0, 0, 0, 0, 0,
            ]))]);
    refused("JoinGroup v7", 7, &join).await?;

    let commit = OffsetCommitRequest::default()
        .with_group_id(GroupId(s(&group)))
        .with_generation_id_or_member_epoch(-1)
        .with_member_id(s(""))
        .with_topics(vec![OffsetCommitRequestTopic::default()
            .with_name(TopicName(s(&topic)))
            .with_partitions(vec![OffsetCommitRequestPartition::default()
                .with_partition_index(0)
                .with_committed_offset(0)
                .with_committed_leader_epoch(-1)])]);
    refused("OffsetCommit v8", 8, &commit).await?;

    let txn_id = ctx.unique_topic("long-strings-txn").await;
    let mut wire = Wire::connect().await?;
    let (code, producer_id, epoch) = wire.init_producer_id(Some(&txn_id), 60_000).await?;
    assert_eq!(code, 0, "InitProducerId of the transaction");
    let add_offsets = AddOffsetsToTxnRequest::default()
        .with_transactional_id(TransactionalId(s(&txn_id)))
        .with_producer_id(ProducerId(producer_id))
        .with_producer_epoch(epoch)
        .with_group_id(GroupId(s(&group)));
    refused("AddOffsetsToTxn v3", 3, &add_offsets).await?;

    let txn_commit = TxnOffsetCommitRequest::default()
        .with_transactional_id(TransactionalId(s(&txn_id)))
        .with_group_id(GroupId(s(&group)))
        .with_producer_id(ProducerId(producer_id))
        .with_producer_epoch(epoch)
        .with_generation_id(-1)
        .with_member_id(s(""))
        .with_topics(vec![TxnOffsetCommitRequestTopic::default()
            .with_name(TopicName(s(&topic)))
            .with_partitions(vec![TxnOffsetCommitRequestPartition::default()
                .with_partition_index(0)
                .with_committed_offset(0)
                .with_committed_leader_epoch(-1)])]);
    refused("TxnOffsetCommit v3", 3, &txn_commit).await?;
    // Whatever the transaction holds ends with it (it holds nothing: it was never
    // started).
    let _ = wire.end_txn(&txn_id, producer_id, epoch, true).await?;

    println!("Step 2: a {LONG}-byte transactional id...");
    let init = InitProducerIdRequest::default()
        .with_transactional_id(Some(TransactionalId(s(&long_id(&txn_id, LONG)))))
        .with_transaction_timeout_ms(60_000)
        .with_producer_id(ProducerId(-1))
        .with_producer_epoch(-1);
    refused("InitProducerId v4", 4, &init).await?;

    println!("Step 3: nothing was stored, and the groups still list...");
    let stored = stored_long_ids(&ctx).await? - stored_before;
    assert_eq!(stored, 0, "rows holding a {LONG}-byte id were stored");
    list_groups_answers(2).await?;
    list_groups_answers(4).await?;

    println!("Step 4: a group id of exactly {MAX_STRING} bytes is read...");
    let mut stream = TcpStream::connect(get_bootstrap_servers()).await?;
    let describe = DescribeGroupsRequest::default()
        .with_groups(vec![GroupId(s(&long_id(&prefix, MAX_STRING)))]);
    send(&mut stream, 5, 9, &describe).await?;
    let response = tokio::time::timeout(
        Duration::from_secs(10),
        recv::<DescribeGroupsRequest>(&mut stream, 5, 9),
    )
    .await??;
    assert_eq!(
        response.groups.len(),
        1,
        "DescribeGroups v5 of the longest id"
    );
    assert_eq!(response.groups[0].group_id.len(), MAX_STRING);

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// Kafka answers an ApiVersions request above the versions it serves without reading its
/// body (`RequestContext.parseRequest`, KIP-511): UNSUPPORTED_VERSION in the v0 format with
/// ApiVersions' own range and no other API, whatever the body holds. pg_kafka read the body first, so a v4 request with a
/// 40,000-byte `client_software_name` closed the connection. Now it is answered as Kafka
/// answers it and the connection stays open, while a v3 request with that name still closes
/// the connection, as Kafka's reader refuses the string.
pub async fn test_unsupported_api_versions_is_answered_without_reading_its_body() -> TestResult {
    use crate::error_codes::UNSUPPORTED_VERSION;
    use kafka_protocol::messages::ApiVersionsRequest;
    println!("=== Test: Unsupported ApiVersions is answered without reading its body ===\n");
    let request = ApiVersionsRequest::default()
        .with_client_software_name(s(&"x".repeat(LONG)))
        .with_client_software_version(s("1.0"));

    let mut stream = TcpStream::connect(get_bootstrap_servers()).await?;
    stream.set_nodelay(true)?;
    stream.write_all(&request_frame(4, 7, &request)).await?;
    let frame = read_frame_within(&mut stream, Duration::from_secs(10))
        .await?
        .ok_or("ApiVersions v4 with a long client_software_name closed the connection")?;
    let (correlation_id, response) = crate::wire::decode_response::<ApiVersionsRequest>(0, &frame)?;
    println!(
        "   v4: answered {} in the v0 format, {} keys",
        response.error_code,
        response.api_keys.len()
    );
    assert_eq!(correlation_id, 7);
    assert_eq!(response.error_code, UNSUPPORTED_VERSION);
    let listed: Vec<_> = response
        .api_keys
        .iter()
        .map(|k| (k.api_key, k.min_version, k.max_version))
        .collect();
    assert_eq!(
        listed,
        [(18, 0, 3)],
        "only ApiVersions' own range is listed"
    );
    // The connection stays open: the client retries with a version it lists.
    let mut wire_request = ApiVersionsRequest::default();
    wire_request.client_software_name = s("retry");
    wire_request.client_software_version = s("1.0");
    send(&mut stream, 3, 8, &wire_request).await?;
    let retried = tokio::time::timeout(
        Duration::from_secs(10),
        recv::<ApiVersionsRequest>(&mut stream, 3, 8),
    )
    .await??;
    assert_eq!(retried.error_code, 0, "v3 after the v4 answer");

    refused("ApiVersions v3", 3, &request).await?;
    println!("✅ Test PASSED\n");
    Ok(())
}
