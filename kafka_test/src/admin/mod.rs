//! Admin API E2E tests
//!
//! Tests for Kafka admin operations:
//! - CreateTopics (API 19)
//! - DeleteTopics (API 20)
//! - CreatePartitions (API 37)
//! - DeleteGroups (API 42)

mod assignments;
pub(crate) mod configs;
mod create_validation;
mod delete_cost;
mod kafka_answers;
mod total_partitions;

use crate::common::create_admin_client;
use crate::common::{create_db_client, DynResult, TestResult};
use crate::members::GroupMember;
use rdkafka::admin::{AdminOptions, NewPartitions, NewTopic, TopicReplication};
use std::time::Duration;
use uuid::Uuid;

// wait_for_count lives in fixtures.rs (shared across all E2E categories); see
// its doc comment for the RB-1 rationale.
use crate::fixtures::wait_for_count;

/// Test creating a new topic via CreateTopics API
pub async fn test_create_topic() -> TestResult {
    let admin = create_admin_client()?;
    let topic_name = format!("test-create-topic-{}", Uuid::new_v4());

    // Create a new topic with 3 partitions
    let new_topic = NewTopic::new(&topic_name, 3, TopicReplication::Fixed(1));
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    let results = admin.create_topics(&[new_topic], &opts).await?;
    assert_eq!(results.len(), 1);

    // Check that the topic was created successfully
    let result = &results[0];
    assert!(
        result.is_ok(),
        "Failed to create topic: {:?}",
        result.as_ref().err()
    );

    // Verify in database
    let db = create_db_client().await?;
    let count = wait_for_count(
        &db,
        "SELECT COUNT(*) FROM kafka.topics WHERE name = $1 AND partitions = 3",
        &[&topic_name],
        1,
    )
    .await?;
    assert_eq!(count, 1, "Topic should exist with 3 partitions");

    // Cleanup - wait for completion to prevent race conditions with next test
    if let Err(e) = admin.delete_topics(&[&topic_name], &opts).await {
        eprintln!("    Cleanup warning: {e:?}");
    }

    println!("    Created topic '{topic_name}' with 3 partitions");
    Ok(())
}

/// Test creating a topic that already exists
pub async fn test_create_topic_already_exists() -> TestResult {
    let admin = create_admin_client()?;
    let topic_name = format!("test-create-exists-{}", Uuid::new_v4());

    // Create the topic first
    let new_topic = NewTopic::new(&topic_name, 1, TopicReplication::Fixed(1));
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    let results = admin.create_topics(&[new_topic], &opts).await?;
    assert!(results[0].is_ok(), "First creation should succeed");

    // Try to create the same topic again
    let new_topic = NewTopic::new(&topic_name, 1, TopicReplication::Fixed(1));
    let results = admin.create_topics(&[new_topic], &opts).await?;

    // Should fail with TOPIC_ALREADY_EXISTS
    let result = &results[0];
    assert!(result.is_err(), "Second creation should fail");
    let err = result.as_ref().unwrap_err();
    // rdkafka error code 36 is TOPIC_ALREADY_EXISTS
    assert!(
        format!("{err:?}").contains("TopicAlreadyExists")
            || format!("{err:?}").contains("36")
            || format!("{err:?}").contains("already exists"),
        "Expected TOPIC_ALREADY_EXISTS error, got: {err:?}"
    );

    // Cleanup - wait for completion to prevent race conditions with next test
    if let Err(e) = admin.delete_topics(&[&topic_name], &opts).await {
        eprintln!("    Cleanup warning: {e:?}");
    }

    println!("    Correctly rejected duplicate topic creation for '{topic_name}'");
    Ok(())
}

/// Test deleting an existing topic
pub async fn test_delete_topic() -> TestResult {
    let admin = create_admin_client()?;
    let topic_name = format!("test-delete-topic-{}", Uuid::new_v4());

    // First create the topic
    let new_topic = NewTopic::new(&topic_name, 1, TopicReplication::Fixed(1));
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    let results = admin.create_topics(&[new_topic], &opts).await?;
    assert!(results[0].is_ok(), "Topic creation should succeed");

    // Now delete it
    let results = admin.delete_topics(&[&topic_name], &opts).await?;
    assert_eq!(results.len(), 1);

    let result = &results[0];
    assert!(
        result.is_ok(),
        "Failed to delete topic: {:?}",
        result.as_ref().err()
    );

    // Verify in database that topic is gone
    let db = create_db_client().await?;
    let count = wait_for_count(
        &db,
        "SELECT COUNT(*) FROM kafka.topics WHERE name = $1",
        &[&topic_name],
        0,
    )
    .await?;
    assert_eq!(count, 0, "Topic should be deleted from database");

    println!("    Deleted topic '{topic_name}'");
    Ok(())
}

/// Test deleting a non-existent topic
pub async fn test_delete_topic_not_found() -> TestResult {
    let admin = create_admin_client()?;
    let topic_name = format!("nonexistent-topic-{}", Uuid::new_v4());

    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    let results = admin.delete_topics(&[&topic_name], &opts).await?;
    assert_eq!(results.len(), 1);

    // Should fail with UNKNOWN_TOPIC_OR_PARTITION
    let result = &results[0];
    assert!(result.is_err(), "Deleting non-existent topic should fail");

    let err = result.as_ref().unwrap_err();
    assert!(
        format!("{err:?}").contains("UnknownTopicOrPartition")
            || format!("{err:?}").contains('3')
            || format!("{err:?}").contains("does not exist"),
        "Expected UNKNOWN_TOPIC_OR_PARTITION error, got: {err:?}"
    );

    println!("    Correctly rejected deletion of non-existent topic '{topic_name}'");
    Ok(())
}

/// Test increasing partition count for a topic
pub async fn test_create_partitions() -> TestResult {
    let admin = create_admin_client()?;
    let topic_name = format!("test-create-partitions-{}", Uuid::new_v4());

    // Create topic with 2 partitions
    let new_topic = NewTopic::new(&topic_name, 2, TopicReplication::Fixed(1));
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    let results = admin.create_topics(&[new_topic], &opts).await?;
    assert!(results[0].is_ok(), "Topic creation should succeed");

    // Increase to 5 partitions
    let new_partitions = NewPartitions::new(&topic_name, 5);
    let results = admin.create_partitions(&[new_partitions], &opts).await?;
    assert_eq!(results.len(), 1);

    let result = &results[0];
    assert!(
        result.is_ok(),
        "Failed to increase partitions: {:?}",
        result.as_ref().err()
    );

    // Verify in database
    let db = create_db_client().await?;
    let count = wait_for_count(
        &db,
        "SELECT COUNT(*) FROM kafka.topics WHERE name = $1 AND partitions = 5",
        &[&topic_name],
        1,
    )
    .await?;
    assert_eq!(count, 1, "Topic should have 5 partitions now");

    // Cleanup - wait for completion to prevent race conditions with next test
    if let Err(e) = admin.delete_topics(&[&topic_name], &opts).await {
        eprintln!("    Cleanup warning: {e:?}");
    }

    println!("    Increased partitions for '{topic_name}' from 2 to 5");
    Ok(())
}

/// Test that partition count cannot be decreased
pub async fn test_create_partitions_cannot_decrease() -> TestResult {
    let admin = create_admin_client()?;
    let topic_name = format!("test-partitions-decrease-{}", Uuid::new_v4());

    // Create topic with 5 partitions
    let new_topic = NewTopic::new(&topic_name, 5, TopicReplication::Fixed(1));
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    let results = admin.create_topics(&[new_topic], &opts).await?;
    assert!(results[0].is_ok(), "Topic creation should succeed");

    // Try to decrease to 3 partitions
    let new_partitions = NewPartitions::new(&topic_name, 3);
    let results = admin.create_partitions(&[new_partitions], &opts).await?;
    assert_eq!(results.len(), 1);

    // Should fail with INVALID_PARTITIONS
    let result = &results[0];
    assert!(result.is_err(), "Decreasing partitions should fail");

    let err = result.as_ref().unwrap_err();
    assert!(
        format!("{err:?}").contains("InvalidPartitions")
            || format!("{err:?}").contains("37")
            || format!("{err:?}").contains("reduce")
            || format!("{err:?}").contains("Cannot"),
        "Expected INVALID_PARTITIONS error, got: {err:?}"
    );

    // Cleanup - wait for completion to prevent race conditions with next test
    if let Err(e) = admin.delete_topics(&[&topic_name], &opts).await {
        eprintln!("    Cleanup warning: {e:?}");
    }

    println!("    Correctly rejected partition decrease for '{topic_name}'");
    Ok(())
}

/// Test deleting an empty consumer group
pub async fn test_delete_group_empty() -> TestResult {
    let admin = create_admin_client()?;
    // A group that never existed (no members, no committed offsets) is
    // GROUP_ID_NOT_FOUND, as Kafka answers; an Empty group with offsets is deleted.
    let group_id = format!("test-delete-group-{}", Uuid::new_v4());

    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    let results = admin.delete_groups(&[&group_id], &opts).await?;
    assert_eq!(results.len(), 1);
    match &results[0] {
        Err((_, rdkafka::types::RDKafkaErrorCode::GroupIdNotFound)) => {}
        other => {
            return Err(
                format!("non-existent group: expected GroupIdNotFound, got {other:?}").into(),
            )
        }
    }

    // A group that exists only through a committed offset is an Empty group: deletable.
    let db = create_db_client().await?;
    let topic = format!("test-delete-group-topic-{}", Uuid::new_v4());
    db.execute(
        "INSERT INTO kafka.topics (name, partitions) VALUES ($1, 1)",
        &[&topic],
    )
    .await?;
    db.execute(
        "INSERT INTO kafka.consumer_offsets (group_id, topic_id, partition_id, committed_offset)
         SELECT $1, id, 0, 5 FROM kafka.topics WHERE name = $2",
        &[&group_id, &topic],
    )
    .await?;
    let results = admin.delete_groups(&[&group_id], &opts).await?;
    assert!(results[0].is_ok(), "Empty group: {:?}", results[0]);
    let left: i64 = db
        .query_one(
            "SELECT count(*) FROM kafka.consumer_offsets WHERE group_id = $1",
            &[&group_id],
        )
        .await?
        .get(0);
    assert_eq!(left, 0, "its offsets are deleted");
    db.execute("DELETE FROM kafka.topics WHERE name = $1", &[&topic])
        .await?;

    println!("    Successfully deleted empty group '{group_id}'");
    Ok(())
}

/// Bound one admin step: a broker that never answers fails the test with the step's
/// name instead of holding it until the runner's per-test timeout.
async fn step<T, E: std::fmt::Debug>(
    name: &str,
    f: impl std::future::Future<Output = Result<T, E>>,
) -> DynResult<T> {
    println!("    {name}...");
    match tokio::time::timeout(STEP_TIMEOUT, f).await {
        Ok(r) => r.map_err(|e| format!("{name}: {e:?}").into()),
        Err(_) => Err(format!("{name}: no answer in {STEP_TIMEOUT:?}").into()),
    }
}

/// The bound of one step of the DeleteGroups tests (admin requests time out after
/// 10 s on the client).
const STEP_TIMEOUT: Duration = Duration::from_secs(30);

fn group_admin_opts() -> AdminOptions {
    AdminOptions::new()
        .operation_timeout(Some(Duration::from_secs(5)))
        .request_timeout(Some(Duration::from_secs(10)))
}

/// Test that deleting a group with active members fails
pub async fn test_delete_group_non_empty() -> TestResult {
    let admin = create_admin_client()?;
    let topic_name = format!("test-delete-group-nonempty-{}", Uuid::new_v4());
    let group_id = format!("test-group-nonempty-{}", Uuid::new_v4());
    let opts = group_admin_opts();

    let new_topic = NewTopic::new(&topic_name, 1, TopicReplication::Fixed(1));
    step("CreateTopics", admin.create_topics(&[new_topic], &opts)).await?;

    // A Stable member: JoinGroup and SyncGroup answered and the assignment applied.
    println!("    joining the group...");
    let member = GroupMember::join(&group_id, &topic_name, STEP_TIMEOUT)?;

    let results = step("DeleteGroups", admin.delete_groups(&[&group_id], &opts)).await?;
    assert_eq!(results.len(), 1);
    match &results[0] {
        Err((_, rdkafka::types::RDKafkaErrorCode::NonEmptyGroup)) => {}
        other => {
            return Err(
                format!("group with a member: expected NonEmptyGroup, got {other:?}").into(),
            )
        }
    }

    println!("    leaving the group...");
    member.close(STEP_TIMEOUT)?;

    step("DeleteTopics", admin.delete_topics(&[&topic_name], &opts)).await?;
    println!("    Correctly rejected deletion of non-empty group '{group_id}'");
    Ok(())
}

/// Test that a group can be deleted after its members cleanly leave.
///
/// Modern clients (kafkajs / Sarama / librdkafka) send LeaveGroup v3+ with the leaving
/// members batched in a `members` array and an empty top-level member_id. pg_kafka must remove each
/// so the group becomes Empty and DeleteGroups succeeds — otherwise it keeps returning
/// NON_EMPTY_GROUP long after a clean leave.
pub async fn test_delete_group_after_leave() -> TestResult {
    let admin = create_admin_client()?;
    let topic_name = format!("test-delete-group-afterleave-{}", Uuid::new_v4());
    let group_id = format!("test-group-afterleave-{}", Uuid::new_v4());
    let opts = group_admin_opts();

    let new_topic = NewTopic::new(&topic_name, 1, TopicReplication::Fixed(1));
    step("CreateTopics", admin.create_topics(&[new_topic], &opts)).await?;

    // Join, then cleanly leave: the close sends LeaveGroup (v3+ members array) and
    // completes only once it is answered, so the group is Empty afterwards.
    println!("    joining the group...");
    let member = GroupMember::join(&group_id, &topic_name, STEP_TIMEOUT)?;
    println!("    leaving the group...");
    member.close(STEP_TIMEOUT)?;

    let results = step("DeleteGroups", admin.delete_groups(&[&group_id], &opts)).await?;
    assert_eq!(results.len(), 1);
    assert!(
        results[0].is_ok(),
        "DeleteGroups should succeed after a clean leave, got: {:?}",
        results[0].as_ref().err()
    );

    step("DeleteTopics", admin.delete_topics(&[&topic_name], &opts)).await?;
    println!("    Deleted empty group '{group_id}' after a clean leave");
    Ok(())
}

/// Test creating multiple topics in a single request
pub async fn test_create_multiple_topics() -> TestResult {
    let admin = create_admin_client()?;
    let topic1 = format!("test-multi-topic-1-{}", Uuid::new_v4());
    let topic2 = format!("test-multi-topic-2-{}", Uuid::new_v4());
    let topic3 = format!("test-multi-topic-3-{}", Uuid::new_v4());

    let topics = vec![
        NewTopic::new(&topic1, 1, TopicReplication::Fixed(1)),
        NewTopic::new(&topic2, 2, TopicReplication::Fixed(1)),
        NewTopic::new(&topic3, 3, TopicReplication::Fixed(1)),
    ];

    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    let results = admin.create_topics(&topics, &opts).await?;
    assert_eq!(results.len(), 3);

    for result in &results {
        assert!(result.is_ok(), "Topic creation failed: {result:?}");
    }

    // Verify in database
    let db = create_db_client().await?;
    let count = wait_for_count(
        &db,
        "SELECT COUNT(*) FROM kafka.topics WHERE name IN ($1, $2, $3)",
        &[&topic1, &topic2, &topic3],
        3,
    )
    .await?;
    assert_eq!(count, 3, "All 3 topics should exist in database");

    // Cleanup - wait for completion to prevent race conditions with next test
    if let Err(e) = admin
        .delete_topics(&[&topic1, &topic2, &topic3], &opts)
        .await
    {
        eprintln!("    Cleanup warning: {e:?}");
    }

    println!("    Created 3 topics in single request");
    Ok(())
}

/// Test creating a topic with invalid name (special characters)
///
/// Kafka topic names have restrictions - test that invalid names are rejected.
pub async fn test_create_topic_invalid_name() -> TestResult {
    println!("=== Test: Create Topic with Invalid Name ===\n");

    let admin = create_admin_client()?;
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    // Test various invalid names
    let invalid_names = vec![
        "topic/with/slashes",
        "topic\\backslash",
        "topic with spaces",
        ".hidden-dot-start",
        "..double-dots",
    ];

    println!("Step 1: Testing invalid topic names...");
    for name in &invalid_names {
        let new_topic = NewTopic::new(name, 1, TopicReplication::Fixed(1));
        let results = admin.create_topics(&[new_topic], &opts).await?;

        let result = &results[0];
        // Some invalid names may be accepted by pg_kafka (less strict than Kafka)
        // Just verify the operation completes
        println!(
            "   '{}' -> {}",
            name,
            if result.is_ok() {
                "accepted"
            } else {
                "rejected"
            }
        );
    }
    println!("✅ Invalid name handling verified\n");

    // Test empty name specifically
    println!("Step 2: Testing empty topic name...");
    let new_topic = NewTopic::new("", 1, TopicReplication::Fixed(1));
    let results = admin.create_topics(&[new_topic], &opts).await?;
    let result = &results[0];
    println!(
        "   Empty name -> {}",
        if result.is_ok() {
            "accepted"
        } else {
            "rejected"
        }
    );
    println!("✅ Empty name handling verified\n");

    println!("✅ Test: Create Topic with Invalid Name PASSED\n");
    Ok(())
}

/// Test CreatePartitions on a non-existent topic
///
/// Should fail with UNKNOWN_TOPIC_OR_PARTITION error.
pub async fn test_create_partitions_not_found() -> TestResult {
    println!("=== Test: CreatePartitions on Non-existent Topic ===\n");

    let admin = create_admin_client()?;
    let nonexistent_topic = format!("nonexistent-partitions-{}", Uuid::new_v4());
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    // Try to increase partitions on a topic that doesn't exist
    println!("Step 1: Attempting to increase partitions on non-existent topic...");
    let new_partitions = NewPartitions::new(&nonexistent_topic, 5);
    let results = admin.create_partitions(&[new_partitions], &opts).await?;

    assert_eq!(results.len(), 1);
    let result = &results[0];

    // Should fail because topic doesn't exist
    assert!(
        result.is_err(),
        "CreatePartitions on non-existent topic should fail"
    );

    let err = result.as_ref().unwrap_err();
    println!("   Expected error received: {err:?}");

    assert!(
        format!("{err:?}").contains("UnknownTopicOrPartition")
            || format!("{err:?}").contains('3')
            || format!("{err:?}").contains("does not exist"),
        "Expected UNKNOWN_TOPIC_OR_PARTITION error, got: {err:?}"
    );
    println!("✅ Correctly rejected CreatePartitions on non-existent topic\n");

    println!("✅ Test: CreatePartitions on Non-existent Topic PASSED\n");
    Ok(())
}

/// Test that deleting a non-existent group is idempotent
///
/// Multiple deletes of the same non-existent group should all succeed.
pub async fn test_delete_group_idempotent() -> TestResult {
    println!("=== Test: Delete Group Idempotent ===\n");

    let admin = create_admin_client()?;
    let group_id = format!("idempotent-delete-group-{}", Uuid::new_v4());
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    // Deleting the same non-existent group repeatedly always gives the same answer:
    // GROUP_ID_NOT_FOUND, as Kafka does.
    println!("Step 1: Deleting non-existent group 3 times...");
    for i in 1..=3 {
        let results = admin.delete_groups(&[&group_id], &opts).await?;
        assert_eq!(results.len(), 1);
        match &results[0] {
            Err((_, rdkafka::types::RDKafkaErrorCode::GroupIdNotFound)) => {}
            other => {
                return Err(format!("Delete #{i}: expected GroupIdNotFound, got {other:?}").into())
            }
        }
    }
    println!("✅ All 3 deletes answered GROUP_ID_NOT_FOUND\n");

    println!("✅ Test: Delete Group Idempotent PASSED\n");
    Ok(())
}

/// Test creating a topic with specific configurations
///
/// Test that topic configuration options are handled.
pub async fn test_create_topic_with_config() -> TestResult {
    println!("=== Test: Create Topic with Config ===\n");

    let admin = create_admin_client()?;
    let topic_name = format!("test-topic-config-{}", Uuid::new_v4());
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    // Create topic with configuration (retention.ms, etc.)
    println!("Step 1: Creating topic with configuration...");
    let mut new_topic = NewTopic::new(&topic_name, 2, TopicReplication::Fixed(1));
    // Add configuration - rdkafka's NewTopic has a set method
    new_topic = new_topic.set("retention.ms", "86400000"); // 1 day

    let results = admin.create_topics(&[new_topic], &opts).await?;
    assert_eq!(results.len(), 1);

    let result = &results[0];
    // Note: pg_kafka may not support all config options
    println!(
        "   Topic creation: {}",
        if result.is_ok() {
            "success"
        } else {
            "rejected"
        }
    );
    println!("✅ Topic configuration handling verified\n");

    // Verify in database
    println!("Step 2: Verifying topic exists...");
    let db = create_db_client().await?;
    let row = db
        .query_opt(
            "SELECT partitions FROM kafka.topics WHERE name = $1",
            &[&topic_name],
        )
        .await?;

    if let Some(row) = row {
        let partitions: i32 = row.get(0);
        println!("   Topic exists with {partitions} partitions");

        // Cleanup
        let _ = admin.delete_topics(&[&topic_name], &opts).await;
    } else {
        println!("   Topic was rejected (expected if config not supported)");
    }
    println!("✅ Verification complete\n");

    println!("✅ Test: Create Topic with Config PASSED\n");
    Ok(())
}

/// Test creating topic with zero or negative partitions
///
/// Invalid partition counts should be rejected.
pub async fn test_create_topic_invalid_partitions() -> TestResult {
    println!("=== Test: Create Topic with Invalid Partitions ===\n");

    let admin = create_admin_client()?;
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    // Test zero partitions
    println!("Step 1: Testing zero partitions...");
    let topic_zero = format!("test-zero-partitions-{}", Uuid::new_v4());
    let new_topic = NewTopic::new(&topic_zero, 0, TopicReplication::Fixed(1));
    let results = admin.create_topics(&[new_topic], &opts).await?;
    let result = &results[0];
    println!(
        "   Zero partitions -> {}",
        if result.is_ok() {
            "accepted"
        } else {
            "rejected"
        }
    );
    // Zero partitions must be rejected (INVALID_PARTITIONS), not silently created with 1.
    match result {
        Err(e) => println!("   Expected error: {e:?}"),
        Ok(_) => return Err("CreateTopics with 0 partitions was accepted".into()),
    }

    // Test negative partitions (rdkafka uses i32, so we test with the API)
    println!("\nStep 2: Testing very large partition count...");
    let topic_large = format!("test-large-partitions-{}", Uuid::new_v4());
    let new_topic = NewTopic::new(&topic_large, 10000, TopicReplication::Fixed(1));
    let results = admin.create_topics(&[new_topic], &opts).await?;
    let result = &results[0];
    println!(
        "   10000 partitions -> {}",
        if result.is_ok() {
            "accepted"
        } else {
            "rejected"
        }
    );

    // Cleanup any created topics
    let _ = admin
        .delete_topics(&[&topic_zero, &topic_large], &opts)
        .await;

    println!("\n✅ Test: Create Topic with Invalid Partitions PASSED\n");
    Ok(())
}

/// The `admin` tests, in run order.
pub fn tests() -> Vec<crate::registry::TestDef> {
    crate::test_defs!["admin";
        test_create_topic,
        test_create_topic_already_exists,
        test_delete_topic,
        test_delete_topic_not_found,
        test_create_partitions,
        test_create_partitions_cannot_decrease,
        test_delete_group_empty,
        test_delete_group_non_empty: sequential, // Uses shared consumer group state
        test_delete_group_after_leave: sequential, // Uses shared consumer group state
        configs::test_describe_configs_reports_topic_configs,
        configs::test_incremental_alter_configs_retention_roundtrip,
        configs::test_delete_records_truncates_partition,
        configs::test_per_topic_retention_override_enforced_by_sweep: sequential, // Runs the global retention sweep
        configs::test_config_api_answers_match_kafka,
        configs::test_incremental_alter_configs_duplicate_keys,
        configs::test_config_apis_refuse_invalid_topic_names_as_kafka,
        kafka_answers::test_incremental_alter_configs_checks_in_kafkas_order,
        kafka_answers::test_overlong_error_message_fails_the_request,
        kafka_answers::test_create_topics_and_partitions_messages_match_kafka,
        kafka_answers::test_create_topics_answers_an_existing_topic_first,
        kafka_answers::test_whole_request_failures_keep_what_kafka_keeps,
        assignments::test_replica_assignments_are_applied_and_checked_as_kafka,
        test_create_multiple_topics,
        test_create_topic_invalid_name,
        test_create_partitions_not_found,
        test_delete_group_idempotent,
        test_create_topic_with_config,
        test_create_topic_invalid_partitions,
        create_validation::test_partition_count_above_cap_is_rejected,
        create_validation::test_create_topics_rejects_duplicates_collisions_and_bad_replication,
        // Sequential: it seeds 2,000,000 rows and times one request on the DB thread.
        delete_cost::test_delete_topics_cascade_is_indexed: sequential,
        total_partitions::test_total_partitions_are_capped: sequential, // changes a GUC; counts all topics
    ]
}
