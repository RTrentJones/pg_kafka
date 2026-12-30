//! DescribeConfigs, IncrementalAlterConfigs and DeleteRecords handler tests.

use crate::kafka::constants::*;
use crate::kafka::error::KafkaError;
use crate::kafka::handlers::configs;
use crate::kafka::storage::DeletedRecords;
use crate::testing::mocks::MockKafkaStore;
use crate::testing::{expect_topics, TestEnv};

// ========== DescribeConfigs Handler Tests (API 32) ==========

const RESOURCE_TYPE_TOPIC: i8 = 2;
const RESOURCE_TYPE_BROKER: i8 = 4;
const RESOURCE_TYPE_BROKER_LOGGER: i8 = 8;
const RESOURCE_TYPE_CLIENT_METRICS: i8 = 16;
const OP_SET: i8 = 0;
const OP_DELETE: i8 = 1;
const OP_APPEND: i8 = 2;

/// A resource's alterations: (config name, operation, value).
type Alterations = Vec<(String, i8, Option<String>)>;

fn find_config<'a>(
    result: &'a kafka_protocol::messages::describe_configs_response::DescribeConfigsResult,
    name: &str,
) -> Option<&'a kafka_protocol::messages::describe_configs_response::DescribeConfigsResourceResult>
{
    result.configs.iter().find(|c| c.name.as_str() == name)
}

/// A topic with a retention override reports it as a DYNAMIC_TOPIC_CONFIG
/// with the override value; without one, the global GUC value is reported
/// as a DEFAULT config (-1 when the global sweep is off).
#[test]
fn test_handle_describe_configs_retention_sources() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |name| {
        Ok(Some(if name == "with-override" {
            (1, 1)
        } else {
            (2, 1)
        }))
    });
    mock.expect_get_topics_retention_ms().returning(|ids| {
        Ok(ids
            .iter()
            .map(|&id| (id, if id == 1 { Some(60_000) } else { None }))
            .collect())
    });

    let env = TestEnv::new();
    let ctx = env.ctx(&mock);

    let response = configs::handle_describe_configs(
        &ctx,
        vec![
            (RESOURCE_TYPE_TOPIC, "with-override".to_string(), None),
            (RESOURCE_TYPE_TOPIC, "no-override".to_string(), None),
        ],
        0, // global retention disabled
    )
    .unwrap();

    assert_eq!(response.results.len(), 2);
    let with_override = &response.results[0];
    assert_eq!(with_override.error_code, ERROR_NONE);
    let retention = find_config(with_override, "retention.ms").expect("retention.ms present");
    assert_eq!(retention.value.as_ref().unwrap().as_str(), "60000");
    assert_eq!(retention.config_source, 1); // DYNAMIC_TOPIC_CONFIG

    let no_override = &response.results[1];
    let retention = find_config(no_override, "retention.ms").expect("retention.ms present");
    assert_eq!(retention.value.as_ref().unwrap().as_str(), "-1"); // infinite
    assert_eq!(retention.config_source, 5); // DEFAULT_CONFIG
    assert!(find_config(no_override, "cleanup.policy").is_some());
}

/// Requesting specific configuration keys filters the result set.
#[test]
fn test_handle_describe_configs_key_filter() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(Some((1, 1))));
    mock.expect_get_topics_retention_ms()
        .returning(|ids| Ok(ids.iter().map(|&id| (id, None)).collect()));

    let env = TestEnv::new();
    let ctx = env.ctx(&mock);

    let response = configs::handle_describe_configs(
        &ctx,
        vec![(
            RESOURCE_TYPE_TOPIC,
            "t".to_string(),
            Some(vec!["cleanup.policy".to_string()]),
        )],
        0,
    )
    .unwrap();

    let result = &response.results[0];
    assert_eq!(result.configs.len(), 1);
    assert_eq!(result.configs[0].name.as_str(), "cleanup.policy");
}

/// Unknown topics and non-topic resources get per-resource errors.
#[test]
fn test_handle_describe_configs_errors() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(None));

    let env = TestEnv::new();
    let ctx = env.ctx(&mock);

    let response = configs::handle_describe_configs(
        &ctx,
        vec![
            (RESOURCE_TYPE_TOPIC, "ghost".to_string(), None),
            (RESOURCE_TYPE_BROKER, "1".to_string(), None),
        ],
        0,
    )
    .unwrap();

    assert_eq!(
        response.results[0].error_code,
        ERROR_UNKNOWN_TOPIC_OR_PARTITION
    );
    assert_eq!(response.results[1].error_code, ERROR_INVALID_REQUEST);
}

// ========== IncrementalAlterConfigs Handler Tests (API 44) ==========

/// SET persists the parsed retention.ms; DELETE clears the override.
#[test]
fn test_handle_incremental_alter_configs_set_and_delete() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(Some((7, 1))));
    mock.expect_set_topic_retention_ms()
        .with(
            mockall::predicate::eq(7),
            mockall::predicate::eq(Some(123_000i64)),
        )
        .times(1)
        .returning(|_, _| Ok(()));
    mock.expect_set_topic_retention_ms()
        .with(mockall::predicate::eq(7), mockall::predicate::eq(None))
        .times(1)
        .returning(|_, _| Ok(()));

    let env = TestEnv::new();
    let ctx = env.ctx(&mock);

    let response = configs::handle_incremental_alter_configs(
        &ctx,
        vec![
            (
                RESOURCE_TYPE_TOPIC,
                "t".to_string(),
                vec![(
                    "retention.ms".to_string(),
                    OP_SET,
                    Some("123000".to_string()),
                )],
            ),
            (
                RESOURCE_TYPE_TOPIC,
                "u".to_string(),
                vec![("retention.ms".to_string(), OP_DELETE, None)],
            ),
        ],
        false,
    )
    .unwrap();

    assert_eq!(response.responses[0].error_code, ERROR_NONE);
    assert_eq!(response.responses[1].error_code, ERROR_NONE);
}

/// validate_only runs the checks but must not write anything.
#[test]
fn test_handle_incremental_alter_configs_validate_only() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(Some((7, 1))));
    mock.expect_set_topic_retention_ms().times(0);

    let env = TestEnv::new();
    let ctx = env.ctx(&mock);

    let response = configs::handle_incremental_alter_configs(
        &ctx,
        vec![(
            RESOURCE_TYPE_TOPIC,
            "t".to_string(),
            vec![("retention.ms".to_string(), OP_SET, Some("1000".to_string()))],
        )],
        true,
    )
    .unwrap();
    assert_eq!(response.responses[0].error_code, ERROR_NONE);
}

/// Unsupported keys, bad values, and unsupported operations are rejected
/// with INVALID_CONFIG and nothing is applied (all-or-nothing).
#[test]
fn test_handle_incremental_alter_configs_rejections() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(Some((7, 1))));
    mock.expect_set_topic_retention_ms().times(0);

    let env = TestEnv::new();
    let ctx = env.ctx(&mock);

    let response = configs::handle_incremental_alter_configs(
        &ctx,
        vec![
            (
                RESOURCE_TYPE_TOPIC,
                "t".to_string(),
                vec![(
                    "max.message.bytes".to_string(),
                    OP_SET,
                    Some("1".to_string()),
                )],
            ),
            (
                RESOURCE_TYPE_TOPIC,
                "u".to_string(),
                vec![("retention.ms".to_string(), OP_SET, Some("abc".to_string()))],
            ),
            (
                RESOURCE_TYPE_TOPIC,
                "v".to_string(),
                // Valid SET followed by an unsupported key: the valid one
                // must NOT be applied (all-or-nothing per resource).
                vec![
                    ("retention.ms".to_string(), OP_SET, Some("1000".to_string())),
                    ("segment.ms".to_string(), OP_SET, Some("1".to_string())),
                ],
            ),
            (
                RESOURCE_TYPE_TOPIC,
                "w".to_string(),
                vec![("retention.ms".to_string(), OP_APPEND, Some("1".to_string()))],
            ),
        ],
        false,
    )
    .unwrap();

    for resp in &response.responses {
        assert_eq!(resp.error_code, ERROR_INVALID_CONFIG);
    }
}

// ========== DeleteRecords Handler Tests (API 21) ==========

/// A delete that moved the partition's log start to `before`.
fn moved_to(before: i64) -> DeletedRecords {
    DeletedRecords {
        low_watermark: before,
        log_start_moved: true,
    }
}

/// Only the partitions whose log start moved are returned to be woken: one deleted below
/// its start, one that failed and one that does not exist are not, and a repeated
/// partition is named once.
#[test]
fn test_handle_delete_records_names_only_moved_log_starts() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(Some((3, 4))));
    mock.expect_get_high_watermark().returning(|_, _| Ok(10));
    mock.expect_delete_records_before()
        .returning(|_, partition, before| match partition {
            1 => Ok(DeletedRecords {
                low_watermark: 7,
                log_start_moved: false,
            }),
            2 => Err(KafkaError::Internal("boom".into())),
            _ => Ok(moved_to(before)),
        });
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let (response, moved) = configs::handle_delete_records(
        &ctx,
        vec![
            ("t".to_string(), vec![(0, 5), (1, 5), (2, 5), (9, 5)]),
            ("t".to_string(), vec![(3, 5), (0, 6)]),
        ],
    )
    .unwrap();
    let codes: Vec<i16> = response.topics[0]
        .partitions
        .iter()
        .map(|p| p.error_code)
        .collect();
    assert_eq!(
        codes,
        [
            ERROR_NONE,
            ERROR_NONE,
            ERROR_UNKNOWN_SERVER_ERROR,
            ERROR_UNKNOWN_TOPIC_OR_PARTITION,
            ERROR_NONE
        ]
    );
    assert_eq!(response.topics[0].partitions[1].low_watermark, 7);
    assert_eq!(moved, [("t".to_string(), 0), ("t".to_string(), 3)]);
}

/// Happy path: rows below the offset are deleted and the new low
/// watermark reported; offset -1 truncates to the high watermark.
#[test]
fn test_handle_delete_records_success_and_minus_one() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(Some((3, 2))));
    mock.expect_get_high_watermark().returning(|_, _| Ok(10));
    mock.expect_delete_records_before()
        .with(
            mockall::predicate::eq(3),
            mockall::predicate::eq(0),
            mockall::predicate::eq(5i64),
        )
        .times(1)
        .returning(|_, _, before| Ok(moved_to(before)));
    mock.expect_delete_records_before()
        .with(
            mockall::predicate::eq(3),
            mockall::predicate::eq(1),
            mockall::predicate::eq(10i64), // -1 resolved to the HWM
        )
        .times(1)
        .returning(|_, _, before| Ok(moved_to(before)));

    let env = TestEnv::new();
    let ctx = env.ctx(&mock);

    let response =
        configs::handle_delete_records(&ctx, vec![("t".to_string(), vec![(0, 5), (1, -1)])])
            .unwrap()
            .0;

    let partitions = &response.topics[0].partitions;
    assert_eq!(partitions[0].error_code, ERROR_NONE);
    assert_eq!(partitions[0].low_watermark, 5);
    assert_eq!(partitions[1].error_code, ERROR_NONE);
    assert_eq!(partitions[1].low_watermark, 10);
}

/// Offsets past the high watermark, unknown topics, and out-of-range
/// partitions produce per-partition errors without deleting anything.
#[test]
fn test_handle_delete_records_errors() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |name| Ok((name == "known").then_some((3, 1))));
    mock.expect_get_high_watermark().returning(|_, _| Ok(10));
    mock.expect_delete_records_before().times(0);

    let env = TestEnv::new();
    let ctx = env.ctx(&mock);

    let response = configs::handle_delete_records(
        &ctx,
        vec![
            ("known".to_string(), vec![(0, 11), (9, 1)]),
            ("ghost".to_string(), vec![(0, 1)]),
        ],
    )
    .unwrap()
    .0;

    let known = &response.topics[0].partitions;
    assert_eq!(known[0].error_code, ERROR_OFFSET_OUT_OF_RANGE);
    assert_eq!(known[1].error_code, ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        response.topics[1].partitions[0].error_code,
        ERROR_UNKNOWN_TOPIC_OR_PARTITION
    );
}

/// Kafka 3.7 refuses every entry of a resource named twice in IncrementalAlterConfigs
/// (INVALID_REQUEST) and alters nothing for it; other resources are altered.
#[test]
fn test_handle_incremental_alter_configs_repeated_resource_is_refused() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(Some((7, 1))));
    mock.expect_set_topic_retention_ms()
        .with(
            mockall::predicate::eq(7),
            mockall::predicate::eq(Some(5i64)),
        )
        .times(1)
        .returning(|_, _| Ok(()));
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let set = |name: &str, ms: &str| {
        (
            RESOURCE_TYPE_TOPIC,
            name.to_string(),
            vec![("retention.ms".to_string(), OP_SET, Some(ms.to_string()))],
        )
    };
    let response = configs::handle_incremental_alter_configs(
        &ctx,
        vec![set("t", "1"), set("other", "5"), set("t", "2")],
        false,
    )
    .unwrap();
    let codes: Vec<i16> = response.responses.iter().map(|r| r.error_code).collect();
    assert_eq!(
        codes,
        [ERROR_INVALID_REQUEST, ERROR_NONE, ERROR_INVALID_REQUEST]
    );
    assert_eq!(
        response.responses[0].error_message.as_deref(),
        Some("Each resource must appear at most once.")
    );
}

/// DeleteRecords acts on a repeated partition once, with its last entry, and answers it
/// once (Kafka 3.7 collects the partitions into a map).
#[test]
fn test_handle_delete_records_repeated_partition_is_deleted_once() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(Some((3, 1))));
    mock.expect_get_high_watermark()
        .times(1)
        .returning(|_, _| Ok(10));
    mock.expect_delete_records_before()
        .with(
            mockall::predicate::eq(3),
            mockall::predicate::eq(0),
            mockall::predicate::eq(4i64),
        )
        .times(1)
        .returning(|_, _, before| Ok(moved_to(before)));
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let response = configs::handle_delete_records(
        &ctx,
        vec![
            ("t".to_string(), vec![(0, 2), (0, 7)]),
            ("t".to_string(), vec![(0, 4)]),
        ],
    )
    .unwrap()
    .0;
    assert_eq!(response.topics.len(), 1);
    assert_eq!(response.topics[0].partitions.len(), 1);
    assert_eq!(response.topics[0].partitions[0].low_watermark, 4);
}

/// DescribeConfigs answers every entry of a repeated topic but reads its configs once.
/// Distinct topics share one retention lookup: a statement per topic held the DB thread for
/// every topic the request names.
#[test]
fn test_handle_describe_configs_of_many_topics_reads_retention_once() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |name| {
        Ok(name
            .strip_prefix('t')
            .and_then(|n| n.parse().ok())
            .map(|id| (id, 1)))
    });
    mock.expect_get_topics_retention_ms()
        .times(1)
        .returning(|ids| Ok(ids.iter().map(|&id| (id, Some(i64::from(id)))).collect()));
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let resources = (0..1000)
        .map(|i| {
            (
                RESOURCE_TYPE_TOPIC,
                format!("t{i}"),
                Some(vec!["retention.ms".to_string()]),
            )
        })
        .collect();
    let response = configs::handle_describe_configs(&ctx, resources, 0).unwrap();
    assert_eq!(response.results.len(), 1000);
    for (i, result) in response.results.iter().enumerate() {
        assert_eq!(result.error_code, ERROR_NONE);
        assert_eq!(
            result.configs[0].value.as_deref(),
            Some(i.to_string().as_str())
        );
    }
}

#[test]
fn test_handle_describe_configs_repeated_topic_is_read_once() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(Some((1, 1))));
    mock.expect_get_topics_retention_ms()
        .times(1)
        .returning(|ids| Ok(ids.iter().map(|&id| (id, None)).collect()));
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let response = configs::handle_describe_configs(
        &ctx,
        vec![(RESOURCE_TYPE_TOPIC, "t".to_string(), None); 1000],
        0,
    )
    .unwrap();
    assert_eq!(response.results.len(), 1000);
    assert!(response.results.iter().all(|r| r.error_code == ERROR_NONE));
}

/// Kafka 3.7 refuses a SET (or APPEND / SUBTRACT) without a value as a malformed request,
/// INVALID_REQUEST, before it looks at the key; a DELETE needs no value.
#[test]
fn test_handle_incremental_alter_configs_null_value_is_invalid_request() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(Some((7, 1))));
    mock.expect_set_topic_retention_ms()
        .times(1)
        .returning(|_, _| Ok(()));
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let resource = |name: &str, configs: Vec<(String, i8, Option<String>)>| {
        (RESOURCE_TYPE_TOPIC, name.to_string(), configs)
    };
    let response = configs::handle_incremental_alter_configs(
        &ctx,
        vec![
            resource("a", vec![("retention.ms".to_string(), OP_SET, None)]),
            resource("b", vec![("max.message.bytes".to_string(), OP_SET, None)]),
            resource(
                "c",
                vec![
                    (
                        "max.message.bytes".to_string(),
                        OP_SET,
                        Some("1".to_string()),
                    ),
                    ("retention.ms".to_string(), OP_APPEND, None),
                ],
            ),
            resource("d", vec![("retention.ms".to_string(), OP_DELETE, None)]),
        ],
        false,
    )
    .unwrap();
    let codes: Vec<i16> = response.responses.iter().map(|r| r.error_code).collect();
    assert_eq!(
        codes,
        [
            ERROR_INVALID_REQUEST,
            ERROR_INVALID_REQUEST,
            ERROR_INVALID_REQUEST,
            ERROR_NONE
        ]
    );
}

/// Kafka 3.7 (`ConfigAdminManager.preprocess`) refuses a resource that names one config
/// key twice, INVALID_REQUEST "Error due to duplicate config keys", and applies none of
/// its alterations (a SET then a DELETE of retention.ms leaves it as it is).
#[test]
fn test_handle_incremental_alter_configs_duplicate_keys_are_invalid_request() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(Some((7, 1))));
    // Only the resource without a repeated key is applied.
    mock.expect_set_topic_retention_ms()
        .withf(|_, ms| *ms == Some(5))
        .times(1)
        .returning(|_, _| Ok(()));
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let set = |ms: &str| ("retention.ms".to_string(), OP_SET, Some(ms.to_string()));
    let delete = ("retention.ms".to_string(), OP_DELETE, None);
    let response = configs::handle_incremental_alter_configs(
        &ctx,
        vec![
            (
                RESOURCE_TYPE_TOPIC,
                "a".to_string(),
                vec![set("1000"), delete.clone()],
            ),
            (
                RESOURCE_TYPE_TOPIC,
                "b".to_string(),
                vec![set("1"), set("2")],
            ),
            (RESOURCE_TYPE_TOPIC, "c".to_string(), vec![set("5")]),
        ],
        false,
    )
    .unwrap();
    let answers: Vec<(i16, Option<&str>)> = response
        .responses
        .iter()
        .map(|r| (r.error_code, r.error_message.as_deref()))
        .collect();
    assert_eq!(
        answers[..2],
        [
            (
                ERROR_INVALID_REQUEST,
                Some("Error due to duplicate config keys")
            ),
            (
                ERROR_INVALID_REQUEST,
                Some("Error due to duplicate config keys")
            ),
        ]
    );
    assert_eq!(answers[2].0, ERROR_NONE);
}

/// Kafka 3.7 checks repeated keys and missing values before it looks the topic up, so a
/// malformed resource naming an unknown topic is INVALID_REQUEST, not
/// UNKNOWN_TOPIC_OR_PARTITION; a well-formed one is UNKNOWN_TOPIC_OR_PARTITION. The null
/// message names every key without a value.
#[test]
fn test_handle_incremental_alter_configs_malformed_before_topic_lookup() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(None));
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let set =
        |name: &str, value: Option<&str>| (name.to_string(), OP_SET, value.map(str::to_string));
    let response = configs::handle_incremental_alter_configs(
        &ctx,
        vec![
            (
                RESOURCE_TYPE_TOPIC,
                "dup".to_string(),
                vec![
                    set("retention.ms", Some("1")),
                    set("retention.ms", Some("2")),
                ],
            ),
            (
                RESOURCE_TYPE_TOPIC,
                "null".to_string(),
                vec![set("retention.ms", None), set("segment.ms", None)],
            ),
            (
                RESOURCE_TYPE_TOPIC,
                "plain".to_string(),
                vec![set("retention.ms", Some("1"))],
            ),
        ],
        false,
    )
    .unwrap();
    let answers: Vec<(i16, Option<&str>)> = response
        .responses
        .iter()
        .map(|r| (r.error_code, r.error_message.as_deref()))
        .collect();
    assert_eq!(
        answers,
        [
            (
                ERROR_INVALID_REQUEST,
                Some("Error due to duplicate config keys")
            ),
            (
                ERROR_INVALID_REQUEST,
                Some("Null value not supported for : retention.ms, segment.ms")
            ),
            (
                ERROR_UNKNOWN_TOPIC_OR_PARTITION,
                Some("The topic 'plain' does not exist.")
            ),
        ]
    );
}

/// cleanup.policy is a LIST config (Kafka 3.7's ConfigType 7), retention.ms a LONG (5).
#[test]
fn test_handle_describe_configs_reports_kafka_config_types() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |_| Ok(Some((1, 1))));
    mock.expect_get_topics_retention_ms()
        .returning(|ids| Ok(ids.iter().map(|&id| (id, None)).collect()));
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let response = configs::handle_describe_configs(
        &ctx,
        vec![(RESOURCE_TYPE_TOPIC, "t".to_string(), None)],
        0,
    )
    .unwrap();
    let types: Vec<(String, i8)> = response.results[0]
        .configs
        .iter()
        .map(|c| (c.name.to_string(), c.config_type))
        .collect();
    assert_eq!(
        types,
        [
            ("retention.ms".to_string(), 5),
            ("cleanup.policy".to_string(), 7)
        ]
    );
}

/// As Kafka 3.7 answers them: a name Kafka does not accept is INVALID_TOPIC_EXCEPTION with
/// `Topic.validate`'s message (sent whole when it is exactly 32,767 bytes), a valid name of no
/// topic UNKNOWN_TOPIC_OR_PARTITION with "" (DescribeConfigs) or "The topic '<name>' does not
/// exist." (IncrementalAlterConfigs), the empty name INVALID_TOPIC_EXCEPTION (DescribeConfigs)
/// or INVALID_REQUEST "Default topic resources are not allowed." (IncrementalAlterConfigs),
/// and a stored topic whose name Kafka would refuse is still served.
#[test]
fn test_config_apis_answer_invalid_and_unknown_names_as_kafka() {
    let max = kafka_protocol::protocol::types::MAX_STRING_LENGTH;
    // The longest name whose message fits a protocol string.
    let longest = "a".repeat(max - 81);
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |name| {
        Ok((name == "legacy topic").then_some((7, 1)))
    });
    mock.expect_get_topics_retention_ms()
        .returning(|ids| Ok(ids.iter().map(|&id| (id, None)).collect()));
    mock.expect_set_topic_retention_ms()
        .withf(|&id, &ms| id == 7 && ms == Some(1))
        .times(1)
        .returning(|_, _| Ok(()));
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let names = ["ghost", "a b", ".", longest.as_str(), "legacy topic", ""];
    let invalid = "Topic name is invalid: ";

    let described = configs::handle_describe_configs(
        &ctx,
        names
            .iter()
            .map(|n| (RESOURCE_TYPE_TOPIC, (*n).to_string(), None))
            .collect(),
        0,
    )
    .unwrap();
    let altered = configs::handle_incremental_alter_configs(
        &ctx,
        names
            .iter()
            .map(|n| {
                (
                    RESOURCE_TYPE_TOPIC,
                    (*n).to_string(),
                    vec![("retention.ms".to_string(), OP_SET, Some("1".to_string()))],
                )
            })
            .collect(),
        false,
    )
    .unwrap();
    let answer = |code: i16, message: Option<&str>| (code, message.unwrap_or("").to_string());
    let d: Vec<(i16, String)> = described
        .results
        .iter()
        .map(|r| answer(r.error_code, r.error_message.as_deref()))
        .collect();
    let a: Vec<(i16, String)> = altered
        .responses
        .iter()
        .map(|r| answer(r.error_code, r.error_message.as_deref()))
        .collect();
    assert_eq!(d[0], (ERROR_UNKNOWN_TOPIC_OR_PARTITION, String::new()));
    assert_eq!(
        a[0],
        (
            ERROR_UNKNOWN_TOPIC_OR_PARTITION,
            "The topic 'ghost' does not exist.".to_string()
        )
    );
    for answer in [&d, &a] {
        assert_eq!(
            answer[1],
            (
                ERROR_INVALID_TOPIC_EXCEPTION,
                format!(
                    "{invalid}'a b' contains one or more characters other than ASCII \
                     alphanumerics, '.', '_' and '-'"
                )
            )
        );
        assert_eq!(
            answer[2],
            (
                ERROR_INVALID_TOPIC_EXCEPTION,
                format!("{invalid}'.' is not allowed")
            )
        );
        assert_eq!(
            answer[3],
            (
                ERROR_INVALID_TOPIC_EXCEPTION,
                format!(
                    "{invalid}the length of '{longest}' is longer than the max allowed length 249"
                )
            )
        );
        assert_eq!(answer[3].1.len(), max);
        assert_eq!(answer[4].0, ERROR_NONE, "{:?}", answer[4]);
    }
    assert!(find_config(&described.results[4], "retention.ms").is_some());
    assert_eq!(
        d[5],
        (
            ERROR_INVALID_TOPIC_EXCEPTION,
            format!("{invalid}the empty string is not allowed")
        )
    );
    assert_eq!(
        a[5],
        (
            ERROR_INVALID_REQUEST,
            "Default topic resources are not allowed.".to_string()
        )
    );
}

/// A resource whose error message would be longer than a protocol string (32,767 bytes)
/// fails the request as a whole, as in Kafka 3.7, which cannot send such a response: every
/// resource is UNKNOWN_SERVER_ERROR (DescribeConfigs with that error's message and no
/// configs, IncrementalAlterConfigs with a null message) and nothing is applied.
#[test]
fn test_config_apis_fail_the_request_for_an_overlong_message() {
    let max = kafka_protocol::protocol::types::MAX_STRING_LENGTH;
    let over = "a".repeat(max - 80);
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |name| Ok((name == "t").then_some((7, 1))));
    mock.expect_get_topics_retention_ms()
        .returning(|ids| Ok(ids.iter().map(|&id| (id, None)).collect()));
    mock.expect_set_topic_retention_ms().times(0);
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);

    let described = configs::handle_describe_configs(
        &ctx,
        ["t", over.as_str(), "ghost"]
            .iter()
            .map(|n| (RESOURCE_TYPE_TOPIC, (*n).to_string(), None))
            .collect(),
        0,
    )
    .unwrap();
    assert_eq!(described.results.len(), 3);
    for r in &described.results {
        assert_eq!(r.error_code, ERROR_UNKNOWN_SERVER_ERROR);
        assert_eq!(
            r.error_message.as_deref(),
            Some("The server experienced an unexpected error when processing the request.")
        );
        assert_eq!(r.configs.len(), 0);
    }

    let set = |value: &str| vec![("retention.ms".to_string(), OP_SET, Some(value.to_string()))];
    let key = |c: char| c.to_string().repeat(max);
    let overlong: Vec<(String, Alterations)> = vec![
        // Topic.validate's message, quoting the name.
        (over.clone(), set("1")),
        // "Unknown topic config name: <key>"
        (
            "t".to_string(),
            vec![(key('k'), OP_SET, Some("1".to_string()))],
        ),
        // "Can't APPEND to key <key> because its type is not LIST."
        (
            "t".to_string(),
            vec![(key('k'), OP_APPEND, Some("1".to_string()))],
        ),
        // "Null value not supported for : <key>, <key>"
        (
            "ghost".to_string(),
            vec![(key('k'), OP_SET, None), (key('l'), OP_SET, None)],
        ),
        // "Invalid value <value> for configuration retention.ms: ..."
        ("t".to_string(), set(&key('v'))),
    ];
    for (name, configs) in overlong {
        let response = configs::handle_incremental_alter_configs(
            &ctx,
            vec![
                (RESOURCE_TYPE_TOPIC, "t".to_string(), set("5")),
                (RESOURCE_TYPE_TOPIC, format!("{name}2"), configs),
                (RESOURCE_TYPE_TOPIC, "ghost".to_string(), set("5")),
            ],
            false,
        )
        .unwrap();
        let answers: Vec<(i16, Option<&str>)> = response
            .responses
            .iter()
            .map(|r| (r.error_code, r.error_message.as_deref()))
            .collect();
        assert_eq!(
            answers,
            [(ERROR_UNKNOWN_SERVER_ERROR, None); 3],
            "{name:.20}"
        );
    }
}

/// One resource's answer to `configs` for the topic `name` ("t" exists), with the
/// `retention.ms` overrides the store was told to set (`None` removes the override).
fn alter_one(
    name: &str,
    configs: &[(&str, i8, Option<&str>)],
) -> (i16, Option<String>, Vec<Option<i64>>) {
    let stored = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |name| {
        Ok((name == "t" || name == "legacy topic").then_some((7, 1)))
    });
    let seen = stored.clone();
    mock.expect_set_topic_retention_ms()
        .returning(move |_, ms| {
            seen.lock().unwrap().push(ms);
            Ok(())
        });
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let response = configs::handle_incremental_alter_configs(
        &ctx,
        vec![(
            RESOURCE_TYPE_TOPIC,
            name.to_string(),
            configs
                .iter()
                .map(|(key, op, value)| ((*key).to_string(), *op, value.map(str::to_string)))
                .collect(),
        )],
        false,
    )
    .unwrap();
    let r = &response.responses[0];
    let change = stored.lock().unwrap().clone();
    (
        r.error_code,
        r.error_message.as_ref().map(ToString::to_string),
        change,
    )
}

/// The order Kafka 3.7 checks a TOPIC resource in (KRaft mode; each answer read from a 3.7.0
/// broker): an APPEND or SUBTRACT to a key that is not a list, then the name, then the
/// config names and values, and only then whether the topic exists.
#[test]
fn test_incremental_alter_configs_checks_in_kafkas_order() {
    const OP_SUBTRACT: i8 = 3;
    let refused = |code: i16, message: &str| (code, Some(message.to_string()), vec![]);
    let not_a_list = "Can't APPEND to key retention.ms because its type is not LIST.";
    let not_a_long = "Invalid value abc for configuration retention.ms: Not a number of type LONG";
    let bad_name = "Topic name is invalid: 'a b' contains one or more characters other than ASCII \
                    alphanumerics, '.', '_' and '-'";
    let default_resource = "Default topic resources are not allowed.";

    // The same for a topic that exists and one that does not: the configs are checked first.
    for name in ["t", "ghost"] {
        for (configs, message) in [
            (
                vec![("foo", OP_SET, Some("1"))],
                "Unknown topic config name: foo",
            ),
            (vec![("", OP_SET, Some("1"))], "Unknown topic config name: "),
            (vec![("retention.ms", OP_SET, Some("abc"))], not_a_long),
            (
                vec![("retention.ms", OP_SET, Some(""))],
                "Invalid value  for configuration retention.ms: Not a number of type LONG",
            ),
            (
                vec![("retention.ms", OP_SET, Some(" -5 "))],
                "Invalid value -5 for configuration retention.ms: Value must be at least -1",
            ),
            (vec![("retention.ms", OP_APPEND, Some("5"))], not_a_list),
            (
                vec![("foo", OP_SUBTRACT, Some("5"))],
                "Can't SUBTRACT to key foo because its type is not LIST.",
            ),
            // The APPEND before the unknown name, the unknown name before the bad value,
            // and of two unknown names the first in sort order.
            (
                vec![
                    ("foo", OP_SET, Some("1")),
                    ("retention.ms", OP_APPEND, Some("5")),
                ],
                not_a_list,
            ),
            (
                vec![
                    ("retention.ms", OP_SET, Some("abc")),
                    ("foo", OP_SET, Some("1")),
                ],
                "Unknown topic config name: foo",
            ),
            (
                vec![("zzz", OP_SET, Some("1")), ("aaa", OP_SET, Some("1"))],
                "Unknown topic config name: aaa",
            ),
        ] {
            assert_eq!(
                alter_one(name, &configs),
                refused(ERROR_INVALID_CONFIG, message),
                "{name}: {configs:?}"
            );
        }
    }

    // A missing topic whose configs are valid.
    for configs in [
        vec![("retention.ms", OP_SET, Some("5"))],
        vec![("retention.ms", OP_DELETE, None)],
        vec![("foo", OP_DELETE, None)],
        vec![("segment.bytes", OP_SET, Some("1048576"))],
        vec![],
    ] {
        assert_eq!(
            alter_one("ghost", &configs),
            refused(
                ERROR_UNKNOWN_TOPIC_OR_PARTITION,
                "The topic 'ghost' does not exist."
            ),
            "{configs:?}"
        );
    }

    // The name: after APPEND/SUBTRACT and the malformed-resource checks, before the configs.
    for (name, code, message) in [
        ("", ERROR_INVALID_REQUEST, default_resource),
        ("a b", ERROR_INVALID_TOPIC_EXCEPTION, bad_name),
    ] {
        for configs in [
            vec![("foo", OP_SET, Some("1"))],
            vec![("retention.ms", OP_SET, Some("abc"))],
            vec![("foo", OP_DELETE, None)],
            vec![],
        ] {
            assert_eq!(
                alter_one(name, &configs),
                refused(code, message),
                "'{name}': {configs:?}"
            );
        }
        assert_eq!(
            alter_one(name, &[("retention.ms", OP_APPEND, Some("5"))]),
            refused(ERROR_INVALID_CONFIG, not_a_list)
        );
        assert_eq!(
            alter_one(name, &[("retention.ms", OP_SET, None)]),
            refused(
                ERROR_INVALID_REQUEST,
                "Null value not supported for : retention.ms"
            )
        );
    }

    // An existing topic. Values are read as Java reads a long: trimmed, with an optional sign.
    for (value, stored) in [(" 5 ", 5), ("+7", 7), ("-1", -1), ("\t9\n", 9)] {
        assert_eq!(
            alter_one("t", &[("retention.ms", OP_SET, Some(value))]),
            (ERROR_NONE, None, vec![Some(stored)]),
            "'{value}'"
        );
    }
    assert_eq!(
        alter_one("t", &[("retention.ms", OP_DELETE, Some("ignored"))]),
        (ERROR_NONE, None, vec![None])
    );
    // A DELETE of a key without an override, and no alterations: accepted, nothing stored.
    for configs in [
        vec![("foo", OP_DELETE, None)],
        vec![("segment.bytes", OP_DELETE, None)],
        vec![],
    ] {
        assert_eq!(
            alter_one("t", &configs),
            (ERROR_NONE, None, vec![]),
            "{configs:?}"
        );
    }
    assert_eq!(
        alter_one(
            "t",
            &[
                ("foo", OP_DELETE, None),
                ("retention.ms", OP_SET, Some("3"))
            ]
        ),
        (ERROR_NONE, None, vec![Some(3)])
    );
    // pg_kafka's own refusal, for a config Kafka has: nothing of the resource is applied.
    for configs in [
        vec![("segment.bytes", OP_SET, Some("1048576"))],
        vec![("cleanup.policy", OP_APPEND, Some("compact"))],
        vec![
            ("retention.ms", OP_SET, Some("3")),
            ("cleanup.policy", OP_SUBTRACT, Some("delete")),
        ],
    ] {
        let key = configs.last().unwrap().0;
        assert_eq!(
            alter_one("t", &configs),
            refused(
                ERROR_INVALID_CONFIG,
                &format!("Unsupported config '{key}' (pg_kafka honors: retention.ms)")
            ),
            "{configs:?}"
        );
    }
    // A topic stored under a name Kafka refuses is still altered.
    assert_eq!(
        alter_one("legacy topic", &[("retention.ms", OP_SET, Some("3"))]),
        (ERROR_NONE, None, vec![Some(3)])
    );
}

/// An operation that is none of SET, DELETE, APPEND and SUBTRACT fails the whole request, as
/// in Kafka 3.7: every resource is UNKNOWN_SERVER_ERROR with a null message and nothing is
/// applied. A resource refused as malformed, or repeated, is not read that far.
#[test]
fn test_incremental_alter_configs_unknown_operation_fails_the_request() {
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |name| Ok((name == "t").then_some((7, 1))));
    mock.expect_set_topic_retention_ms().times(0);
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let resource = |name: &str, op: i8, value: Option<&str>| {
        (
            RESOURCE_TYPE_TOPIC,
            name.to_string(),
            vec![("retention.ms".to_string(), op, value.map(str::to_string))],
        )
    };
    let answers = |resources| {
        let response = configs::handle_incremental_alter_configs(&ctx, resources, false).unwrap();
        response
            .responses
            .iter()
            .map(|r| (r.error_code, r.error_message.is_some()))
            .collect::<Vec<_>>()
    };
    for op in [4, 7, -1, i8::MAX, i8::MIN] {
        assert_eq!(
            answers(vec![
                resource("t", OP_SET, Some("5")),
                resource("u", op, Some("1")),
                resource("ghost", OP_SET, Some("5")),
            ]),
            [(ERROR_UNKNOWN_SERVER_ERROR, false); 3],
            "operation {op}"
        );
    }
    // A CLIENT_METRICS resource reaches Kafka's controller, which fails the request for its
    // operation as for a topic's; a BROKER resource's it refuses on the resource alone
    // (checked against a 3.7.0 broker).
    let typed = |kind: i8, op: i8| (kind, "1".to_string(), resource("1", op, Some("1")).2);
    assert_eq!(
        answers(vec![typed(16, 9), resource("t", OP_SET, Some("5"))]),
        [(ERROR_UNKNOWN_SERVER_ERROR, false); 2]
    );
    assert_eq!(
        answers(vec![typed(4, 9), resource("ghost", OP_SET, Some("5"))]),
        [
            (ERROR_INVALID_REQUEST, true),
            (ERROR_UNKNOWN_TOPIC_OR_PARTITION, true)
        ]
    );
    // Without a value the resource is malformed first, and the rest of the request is served.
    assert_eq!(
        answers(vec![
            resource("u", 7, None),
            resource("ghost", OP_SET, Some("5"))
        ]),
        [
            (ERROR_INVALID_REQUEST, true),
            (ERROR_UNKNOWN_TOPIC_OR_PARTITION, true)
        ]
    );
}

/// What Kafka 3.7's broker refuses before it forwards the request to the controller
/// (`ConfigAdminManager.preprocess`: a resource named twice, a key named twice, a SET without
/// a value, an unknown resource type) keeps its INVALID_REQUEST and message when the rest of
/// the request fails as a whole (checked against a 3.7.0 broker); pg_kafka answered every
/// resource UNKNOWN_SERVER_ERROR. Kafka's broker answers a BROKER_LOGGER resource itself, so
/// pg_kafka's refusal of one is kept too; a BROKER or CLIENT_METRICS resource reaches the
/// controller in Kafka and fails with the rest. Unless one of the broker's own refusals has a
/// message longer than a protocol string: then Kafka cannot encode its response and answers
/// every resource UNKNOWN_SERVER_ERROR with a null message.
#[test]
fn test_incremental_alter_configs_failure_keeps_preprocess_refusals() {
    let max = kafka_protocol::protocol::types::MAX_STRING_LENGTH;
    let mut mock = MockKafkaStore::new();
    expect_topics(&mut mock, |name| Ok((name == "t").then_some((7, 1))));
    mock.expect_set_topic_retention_ms().times(0);
    let env = TestEnv::new();
    let ctx = env.ctx(&mock);
    let resource = |kind: i8, name: &str, configs: &[(&str, i8, Option<&str>)]| {
        (
            kind,
            name.to_string(),
            configs
                .iter()
                .map(|(key, op, value)| ((*key).to_string(), *op, value.map(str::to_string)))
                .collect::<Alterations>(),
        )
    };
    let answers = |resources| {
        let response = configs::handle_incremental_alter_configs(&ctx, resources, false).unwrap();
        response
            .responses
            .iter()
            .map(|r| {
                (
                    r.error_code,
                    r.error_message.as_ref().map(ToString::to_string),
                )
            })
            .collect::<Vec<_>>()
    };
    let refused = |m: &str| (ERROR_INVALID_REQUEST, Some(m.to_string()));
    let failed = (ERROR_UNKNOWN_SERVER_ERROR, None);
    let set = Some("1");
    let over = "x".repeat(max - 80);
    for failing in [
        resource(RESOURCE_TYPE_TOPIC, "u", &[("retention.ms", 9, set)]),
        resource(RESOURCE_TYPE_TOPIC, &over, &[("retention.ms", OP_SET, set)]),
    ] {
        let cases = [
            (
                resource(
                    RESOURCE_TYPE_TOPIC,
                    "t",
                    &[("retention.ms", OP_SET, set), ("retention.ms", OP_SET, set)],
                ),
                refused("Error due to duplicate config keys"),
            ),
            (
                resource(RESOURCE_TYPE_TOPIC, "t", &[("retention.ms", OP_SET, None)]),
                refused("Null value not supported for : retention.ms"),
            ),
            (
                resource(99, "1", &[("a", OP_SET, set)]),
                refused("Unknown resource type 99"),
            ),
            (
                resource(0, "1", &[("a", OP_SET, set)]),
                refused("Unknown resource type 0"),
            ),
            (
                resource(RESOURCE_TYPE_BROKER, "1", &[("a", OP_SET, set)]),
                failed.clone(),
            ),
            // Kafka's broker answers a BROKER_LOGGER resource itself (0, 40 or 42): it keeps
            // that answer, as pg_kafka keeps its own refusal. A CLIENT_METRICS resource
            // reaches the controller and fails with the rest.
            (
                resource(RESOURCE_TYPE_BROKER_LOGGER, "1", &[("a", OP_SET, set)]),
                refused("pg_kafka only supports TOPIC resources"),
            ),
            (
                resource(RESOURCE_TYPE_CLIENT_METRICS, "m", &[("a", OP_SET, set)]),
                failed.clone(),
            ),
        ];
        for (kept, want) in cases {
            assert_eq!(
                answers(vec![kept.clone(), failing.clone()]),
                [want, failed.clone()],
                "{kept:?}"
            );
        }
        let once = resource(RESOURCE_TYPE_TOPIC, "t", &[("retention.ms", OP_SET, set)]);
        let twice = refused("Each resource must appear at most once.");
        assert_eq!(
            answers(vec![once.clone(), once, failing.clone()]),
            [twice.clone(), twice, failed.clone()]
        );
    }
    // A refusal of the broker's own whose message is longer than a protocol string fails
    // the response as a whole in Kafka (it cannot encode it): every resource is
    // UNKNOWN_SERVER_ERROR with a null message, the other refusals of the broker's own
    // included. "Null value not supported for : " is 31 bytes; at 32,767 bytes the message
    // is kept.
    let null_key = |len: usize| {
        resource(
            RESOURCE_TYPE_TOPIC,
            "v",
            &[(&"k".repeat(len), OP_SET, None)],
        )
    };
    let overlong = null_key(max - 30);
    let dup_keys = resource(
        RESOURCE_TYPE_TOPIC,
        "t",
        &[("retention.ms", OP_SET, set), ("retention.ms", OP_SET, set)],
    );
    let once = resource(RESOURCE_TYPE_TOPIC, "t", &[("retention.ms", OP_SET, set)]);
    for resources in [
        vec![overlong.clone()],
        vec![dup_keys.clone(), overlong.clone()],
        vec![resource(7, "1", &[("a", OP_SET, set)]), overlong.clone()],
        vec![
            resource(RESOURCE_TYPE_BROKER_LOGGER, "1", &[("a", OP_SET, set)]),
            overlong.clone(),
        ],
        vec![once.clone(), once.clone(), overlong.clone()],
        vec![once.clone(), overlong.clone()],
        vec![
            overlong.clone(),
            resource(RESOURCE_TYPE_TOPIC, "u", &[("retention.ms", 9, set)]),
        ],
        vec![
            overlong.clone(),
            resource(RESOURCE_TYPE_TOPIC, &over, &[("retention.ms", OP_SET, set)]),
        ],
    ] {
        let n = resources.len();
        assert_eq!(answers(resources), vec![failed.clone(); n]);
    }
    let at_limit = format!("Null value not supported for : {}", "k".repeat(max - 31));
    assert_eq!(at_limit.len(), max);
    assert_eq!(
        answers(vec![
            null_key(max - 31),
            resource(RESOURCE_TYPE_TOPIC, "u", &[("retention.ms", 9, set)])
        ]),
        [(ERROR_INVALID_REQUEST, Some(at_limit)), failed.clone()]
    );
    // Alone, an unknown type is refused with Kafka's message; a BROKER resource with
    // pg_kafka's own.
    assert_eq!(
        answers(vec![resource(3, "1", &[("a", OP_SET, set)])]),
        [refused("Unknown resource type 3")]
    );
    assert_eq!(
        answers(vec![resource(
            RESOURCE_TYPE_BROKER,
            "1",
            &[("a", OP_SET, set)]
        )]),
        [refused("pg_kafka only supports TOPIC resources")]
    );
}
