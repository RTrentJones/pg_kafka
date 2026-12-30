//! Metadata v8+ `include_topic_authorized_operations` and v8-v10
//! `include_cluster_authorized_operations`.

use crate::common::{DynResult, TestResult};
use crate::error_codes;
use crate::setup::TestContext;
use crate::wire::requests::{conn, s};
use crate::wire::roundtrip;
use kafka_protocol::messages::metadata_request::{MetadataRequest, MetadataRequestTopic};
use kafka_protocol::messages::TopicName;

/// What Kafka 3.7 reports when no authorizer is configured: every operation the resource
/// type supports, as a bit per `AclOperation` code. A topic: READ 3, WRITE 4, CREATE 5,
/// DELETE 6, ALTER 7, DESCRIBE 8, DESCRIBE_CONFIGS 10, ALTER_CONFIGS 11.
const TOPIC_OPERATIONS: i32 =
    (1 << 3) | (1 << 4) | (1 << 5) | (1 << 6) | (1 << 7) | (1 << 8) | (1 << 10) | (1 << 11);
/// The cluster: CREATE 5, ALTER 7, DESCRIBE 8, CLUSTER_ACTION 9, DESCRIBE_CONFIGS 10,
/// ALTER_CONFIGS 11, IDEMPOTENT_WRITE 12.
const CLUSTER_OPERATIONS: i32 =
    (1 << 5) | (1 << 7) | (1 << 8) | (1 << 9) | (1 << 10) | (1 << 11) | (1 << 12);
/// Either field's value when the operations were not asked for.
const NOT_REPORTED: i32 = i32::MIN;

/// Metadata `version` of `topics` (`None` = all, no auto-creation):
/// `(each topic's (name, error, operations), the cluster's operations)`.
async fn metadata(
    version: i16,
    topics: Option<&[&str]>,
    cluster: bool,
    topic: bool,
) -> DynResult<(Vec<(String, i16, i32)>, i32)> {
    let mut c = conn().await?;
    let mut request = MetadataRequest::default();
    request.topics = topics.map(|topics| {
        topics
            .iter()
            .map(|t| MetadataRequestTopic::default().with_name(Some(TopicName(s(t)))))
            .collect()
    });
    request.allow_auto_topic_creation = false;
    request.include_cluster_authorized_operations = cluster;
    request.include_topic_authorized_operations = topic;
    let response = roundtrip(&mut c, version, 2, &request).await?;
    Ok((
        response
            .topics
            .iter()
            .map(|t| {
                (
                    t.name.as_ref().map_or_default(|n| n.0.to_string()),
                    t.error_code,
                    t.topic_authorized_operations,
                )
            })
            .collect(),
        response.cluster_authorized_operations,
    ))
}

/// Kafka 3.7 without an authorizer answers a Metadata v8+ that sets
/// `include_topic_authorized_operations` with the operations a topic supports (3576) on
/// every topic entry, one answered with an error included, and a v8-v10 that sets
/// `include_cluster_authorized_operations` with the cluster's (8096); each field keeps its
/// default when it is not asked for. pg_kafka never reported them.
pub async fn test_metadata_reports_authorized_operations_when_asked() -> TestResult {
    println!("=== Test: Metadata reports authorized operations when asked ===\n");
    assert_eq!((TOPIC_OPERATIONS, CLUSTER_OPERATIONS), (3576, 8096));
    let ctx = TestContext::new().await?;
    let topic = crate::fixtures::topic_with_partitions(&ctx, "authorized-ops", 1).await?;
    let missing = ctx.unique_topic("authorized-ops-missing").await;
    let names = [topic.as_str(), missing.as_str(), "bad!"];
    let codes = [
        error_codes::NONE,
        error_codes::UNKNOWN_TOPIC_OR_PARTITION,
        error_codes::INVALID_TOPIC_EXCEPTION,
    ];

    for version in 8..=10 {
        for (cluster, per_topic) in [(true, true), (false, true), (true, false), (false, false)] {
            let (topics, cluster_operations) =
                metadata(version, Some(&names), cluster, per_topic).await?;
            let want_topic = if per_topic {
                TOPIC_OPERATIONS
            } else {
                NOT_REPORTED
            };
            let want: Vec<(String, i16, i32)> = names
                .iter()
                .zip(codes)
                .map(|(name, code)| ((*name).to_string(), code, want_topic))
                .collect();
            assert_eq!(
                topics, want,
                "Metadata v{version} cluster={cluster} topic={per_topic}"
            );
            assert_eq!(
                cluster_operations,
                if cluster {
                    CLUSTER_OPERATIONS
                } else {
                    NOT_REPORTED
                },
                "Metadata v{version} cluster={cluster} topic={per_topic}"
            );
        }
        // All topics, and no topics.
        let (topics, cluster_operations) = metadata(version, None, true, true).await?;
        assert!(topics.iter().any(|t| t.0 == topic));
        assert!(topics.iter().all(|t| t.2 == TOPIC_OPERATIONS), "{topics:?}");
        assert_eq!(cluster_operations, CLUSTER_OPERATIONS);
        let (topics, cluster_operations) = metadata(version, Some(&[]), true, true).await?;
        assert_eq!(topics.len(), 0);
        assert_eq!(cluster_operations, CLUSTER_OPERATIONS);
        println!(
            "   v{version}: {TOPIC_OPERATIONS} per topic, {CLUSTER_OPERATIONS} for the cluster"
        );
    }

    ctx.cleanup().await?;
    println!("\n✅ Test PASSED\n");
    Ok(())
}
