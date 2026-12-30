//! The admin APIs' refusals as Kafka 3.7 answers them in KRaft mode (each answer below was read
//! from a 3.7.0 broker): the order IncrementalAlterConfigs checks a resource in, the messages
//! of CreateTopics and CreatePartitions, and a request whose answer would hold an error
//! message longer than a protocol string.

use super::configs::{call, db_topic_retention};
use crate::common::TestResult;
use crate::error_codes;
use crate::setup::TestContext;
use crate::wire::requests::{creatable, s};
use kafka_protocol::messages::create_partitions_request::{
    CreatePartitionsRequest, CreatePartitionsTopic,
};
use kafka_protocol::messages::create_topics_request::CreateTopicsRequest;
use kafka_protocol::messages::describe_configs_request::{
    DescribeConfigsRequest, DescribeConfigsResource,
};
use kafka_protocol::messages::incremental_alter_configs_request::{
    AlterConfigsResource, AlterableConfig, IncrementalAlterConfigsRequest,
};
use kafka_protocol::messages::TopicName;

const RESOURCE_TYPE_TOPIC: i8 = 2;
const SET: i8 = 0;
const DELETE: i8 = 1;
const APPEND: i8 = 2;
const SUBTRACT: i8 = 3;
/// The longest protocol string.
const MAX_STRING: usize = 0x7fff;
/// What `Topic.validate`'s message adds to a name that is too long:
/// "Topic name is invalid: the length of '<name>' is longer than the max allowed length 249".
const TOO_LONG_MESSAGE_OVERHEAD: usize = 81;
/// The message of a request-level UNKNOWN_SERVER_ERROR (`Errors.UNKNOWN_SERVER_ERROR.message()`).
const UNKNOWN_SERVER_ERROR_MESSAGE: &str =
    "The server experienced an unexpected error when processing the request.";

/// One alteration: (config name, operation, value).
type Alteration<'a> = (&'a str, i8, Option<&'a str>);
/// (error code, error message)
type Answer = (i16, Option<String>);

fn resource(name: &str, configs: &[Alteration<'_>]) -> AlterConfigsResource {
    AlterConfigsResource::default()
        .with_resource_type(RESOURCE_TYPE_TOPIC)
        .with_resource_name(s(name))
        .with_configs(
            configs
                .iter()
                .map(|(key, op, value)| {
                    AlterableConfig::default()
                        .with_name(s(key))
                        .with_config_operation(*op)
                        .with_value(value.map(s))
                })
                .collect(),
        )
}

/// IncrementalAlterConfigs `version` of `resources`: each resource's answer, in order.
async fn alter(
    version: i16,
    resources: Vec<AlterConfigsResource>,
    validate_only: bool,
) -> Result<Vec<Answer>, String> {
    let request = IncrementalAlterConfigsRequest::default()
        .with_validate_only(validate_only)
        .with_resources(resources);
    let response = call(version, 7101, &request).await?;
    Ok(response
        .responses
        .iter()
        .map(|r| {
            (
                r.error_code,
                r.error_message.as_ref().map(ToString::to_string),
            )
        })
        .collect())
}

/// DescribeConfigs `version` of the topics `names`: each resource's answer and its number
/// of configs, in order.
async fn describe(version: i16, names: &[&str]) -> Result<Vec<(Answer, usize)>, String> {
    let request = DescribeConfigsRequest::default().with_resources(
        names
            .iter()
            .map(|name| {
                DescribeConfigsResource::default()
                    .with_resource_type(RESOURCE_TYPE_TOPIC)
                    .with_resource_name(s(name))
                    .with_configuration_keys(None)
            })
            .collect(),
    );
    let response = call(version, 7102, &request).await?;
    Ok(response
        .results
        .iter()
        .map(|r| {
            (
                (
                    r.error_code,
                    r.error_message.as_ref().map(ToString::to_string),
                ),
                r.configs.len(),
            )
        })
        .collect())
}

/// CreateTopics `version` of one-partition topics `names`: each topic's name and answer.
async fn create(version: i16, names: &[&str]) -> Result<Vec<(String, Answer)>, String> {
    let mut request = CreateTopicsRequest::default();
    request.topics = names.iter().map(|name| creatable(name, 1, 1)).collect();
    request.timeout_ms = 10_000;
    let response = call(version, 7103, &request).await?;
    Ok(response
        .topics
        .into_iter()
        .map(|t| {
            (
                t.name.0.to_string(),
                (t.error_code, t.error_message.map(|m| m.to_string())),
            )
        })
        .collect())
}

/// CreatePartitions v1 (validate only) growing `topic` to `count`: its answer.
async fn grow(topic: &str, count: i32) -> Result<Answer, String> {
    let request = CreatePartitionsRequest::default()
        .with_timeout_ms(10_000)
        .with_validate_only(true)
        .with_topics(vec![CreatePartitionsTopic::default()
            .with_name(TopicName(s(topic)))
            .with_count(count)
            .with_assignments(None)]);
    let response = call(1, 7104, &request).await?;
    let r = response
        .results
        .first()
        .ok_or("no CreatePartitions result")?;
    Ok((
        r.error_code,
        r.error_message.as_ref().map(ToString::to_string),
    ))
}

/// Kafka 3.7 (KRaft: `ConfigAdminManager.preprocess`, then
/// `ConfigurationControlManager.incrementalAlterConfigResource`) checks a TOPIC resource in
/// this order: duplicate keys and null values (INVALID_REQUEST); an APPEND or SUBTRACT to a
/// key that is not a list (INVALID_CONFIG); the name (the empty name INVALID_REQUEST "Default
/// topic resources are not allowed.", an invalid one INVALID_TOPIC_EXCEPTION); the config
/// names and values (INVALID_CONFIG, an unknown name before a bad value); and only then
/// whether the topic exists (UNKNOWN_TOPIC_OR_PARTITION). pg_kafka looked the topic up
/// before it read the configs and answered the empty name INVALID_TOPIC_EXCEPTION, with its
/// own messages for the config errors.
pub async fn test_incremental_alter_configs_checks_in_kafkas_order() -> TestResult {
    println!("=== Test: IncrementalAlterConfigs checks a resource in Kafka's order ===\n");
    let ctx = TestContext::new().await?;
    let topic = crate::fixtures::topic_with_partitions(&ctx, "iac-order", 1).await?;
    let missing = ctx.unique_topic("iac-order-missing").await;
    let invalid_config = |message: &str| (error_codes::INVALID_CONFIG, Some(message.to_string()));
    let not_a_long = |value: &str| {
        invalid_config(&format!(
            "Invalid value {value} for configuration retention.ms: Not a number of type LONG"
        ))
    };
    let not_a_list = |op: &str, key: &str| {
        invalid_config(&format!(
            "Can't {op} to key {key} because its type is not LIST."
        ))
    };
    let unknown_config = |key: &str| invalid_config(&format!("Unknown topic config name: {key}"));
    let default_resource = (
        error_codes::INVALID_REQUEST,
        Some("Default topic resources are not allowed.".to_string()),
    );
    let bad_name = (
        error_codes::INVALID_TOPIC_EXCEPTION,
        Some(
            "Topic name is invalid: 'bad!' contains one or more characters other than ASCII \
             alphanumerics, '.', '_' and '-'"
                .to_string(),
        ),
    );
    let no_topic = (
        error_codes::UNKNOWN_TOPIC_OR_PARTITION,
        Some(format!("The topic '{missing}' does not exist.")),
    );
    let none = (error_codes::NONE, None);

    // Answered the same whether the topic exists or not: the configs are checked first.
    let config_errors: Vec<(Vec<Alteration<'_>>, Answer)> = vec![
        (vec![("foo", SET, Some("1"))], unknown_config("foo")),
        (vec![("", SET, Some("1"))], unknown_config("")),
        (vec![("retention.ms", SET, Some("abc"))], not_a_long("abc")),
        (vec![("retention.ms", SET, Some(""))], not_a_long("")),
        (vec![("retention.ms", SET, Some("5.0"))], not_a_long("5.0")),
        (
            vec![("retention.ms", SET, Some("9223372036854775808"))],
            not_a_long("9223372036854775808"),
        ),
        (
            vec![("retention.ms", SET, Some("-5"))],
            invalid_config(
                "Invalid value -5 for configuration retention.ms: Value must be at least -1",
            ),
        ),
        (
            vec![("retention.ms", APPEND, Some("5"))],
            not_a_list("APPEND", "retention.ms"),
        ),
        (
            vec![("retention.ms", SUBTRACT, Some("5"))],
            not_a_list("SUBTRACT", "retention.ms"),
        ),
        (
            vec![("foo", APPEND, Some("1"))],
            not_a_list("APPEND", "foo"),
        ),
        // The APPEND is refused before any name is validated.
        (
            vec![("foo", SET, Some("1")), ("retention.ms", APPEND, Some("5"))],
            not_a_list("APPEND", "retention.ms"),
        ),
        // An unknown name before a bad value, whichever comes first.
        (
            vec![("retention.ms", SET, Some("abc")), ("foo", SET, Some("1"))],
            unknown_config("foo"),
        ),
        // Of several unknown names, the first in sort order.
        (
            vec![("zzz", SET, Some("1")), ("aaa", SET, Some("1"))],
            unknown_config("aaa"),
        ),
    ];
    println!("Step 1: config errors, for an existing and for a missing topic...");
    for version in 0..=1 {
        for (configs, want) in &config_errors {
            for name in [&topic, &missing] {
                let got = alter(version, vec![resource(name, configs)], false).await?;
                assert_eq!(&got[0], want, "v{version} {name}: {configs:?}");
            }
        }
    }
    assert_eq!(db_topic_retention(ctx.db(), &topic).await?, None);
    println!("✅ {} cases answered as Kafka\n", config_errors.len());

    println!("Step 2: a missing topic with valid configs is UNKNOWN_TOPIC_OR_PARTITION...");
    let valid: Vec<Vec<Alteration<'_>>> = vec![
        vec![("retention.ms", SET, Some("5"))],
        vec![("retention.ms", DELETE, None)],
        vec![("foo", DELETE, None)],
        vec![("segment.bytes", SET, Some("1048576"))],
        vec![],
    ];
    for configs in &valid {
        let got = alter(0, vec![resource(&missing, configs)], false).await?;
        assert_eq!(got[0], no_topic, "{configs:?}");
    }
    println!("✅ Answered after the config checks\n");

    println!("Step 3: the empty name and an invalid name...");
    let named: Vec<(&str, Vec<Alteration<'_>>, Answer)> = vec![
        (
            "",
            vec![("retention.ms", SET, Some("1"))],
            default_resource.clone(),
        ),
        ("", vec![("foo", SET, Some("1"))], default_resource.clone()),
        ("", vec![("foo", DELETE, None)], default_resource.clone()),
        ("", vec![], default_resource.clone()),
        (
            "",
            vec![("retention.ms", APPEND, Some("5"))],
            not_a_list("APPEND", "retention.ms"),
        ),
        (
            "",
            vec![("retention.ms", SET, None)],
            (
                error_codes::INVALID_REQUEST,
                Some("Null value not supported for : retention.ms".to_string()),
            ),
        ),
        ("bad!", vec![("foo", SET, Some("1"))], bad_name.clone()),
        (
            "bad!",
            vec![("retention.ms", SET, Some("abc"))],
            bad_name.clone(),
        ),
        ("bad!", vec![("foo", DELETE, None)], bad_name.clone()),
        (
            "bad!",
            vec![("retention.ms", APPEND, Some("5"))],
            not_a_list("APPEND", "retention.ms"),
        ),
    ];
    for version in 0..=1 {
        for (name, configs, want) in &named {
            let got = alter(version, vec![resource(name, configs)], false).await?;
            assert_eq!(&got[0], want, "v{version} '{name}': {configs:?}");
        }
    }
    println!("✅ The name is checked after APPEND/SUBTRACT and before the configs\n");

    println!("Step 4: an existing topic...");
    // Kafka parses the value as Java does: surrounding whitespace and a sign are accepted.
    for (value, stored) in [(" 5 ", 5), ("+7", 7), ("-1", -1)] {
        let got = alter(
            0,
            vec![resource(&topic, &[("retention.ms", SET, Some(value))])],
            false,
        )
        .await?;
        assert_eq!(got[0], none, "retention.ms = '{value}'");
        assert_eq!(db_topic_retention(ctx.db(), &topic).await?, Some(stored));
    }
    // Deleting a key that has no override changes nothing and is accepted, known or not.
    for key in ["foo", "segment.bytes"] {
        let got = alter(0, vec![resource(&topic, &[(key, DELETE, None)])], false).await?;
        assert_eq!(got[0], none, "DELETE {key}");
    }
    assert_eq!(db_topic_retention(ctx.db(), &topic).await?, Some(-1));
    let got = alter(0, vec![resource(&topic, &[])], false).await?;
    assert_eq!(got[0], none, "no alterations");
    // pg_kafka's own refusal: a config Kafka has and pg_kafka does not enforce.
    for configs in [
        vec![("segment.bytes", SET, Some("1048576"))],
        vec![("cleanup.policy", APPEND, Some("compact"))],
    ] {
        let got = alter(0, vec![resource(&topic, &configs)], false).await?;
        let key = configs[0].0;
        assert_eq!(
            got[0],
            invalid_config(&format!(
                "Unsupported config '{key}' (pg_kafka honors: retention.ms)"
            )),
            "{configs:?}"
        );
    }
    println!("✅ Values parsed as Kafka parses them; a DELETE of an unset key accepted\n");

    println!("Step 5: an operation that is none of SET, DELETE, APPEND, SUBTRACT...");
    for op in [4, 7, -1] {
        let got = alter(
            0,
            vec![
                resource(&topic, &[("retention.ms", op, Some("1"))]),
                resource(&missing, &[("retention.ms", SET, Some("1"))]),
                resource(&topic.replace("iac", "iac2"), &[("foo", SET, Some("1"))]),
            ],
            false,
        )
        .await?;
        assert_eq!(
            got,
            vec![(error_codes::UNKNOWN_SERVER_ERROR, None); 3],
            "operation {op}: every resource of the request"
        );
    }
    // Without a value it is a malformed resource first.
    let got = alter(
        0,
        vec![resource(&topic, &[("retention.ms", 7, None)])],
        false,
    )
    .await?;
    assert_eq!(
        got[0],
        (
            error_codes::INVALID_REQUEST,
            Some("Null value not supported for : retention.ms".to_string())
        )
    );
    assert_eq!(db_topic_retention(ctx.db(), &topic).await?, Some(-1));
    println!("✅ UNKNOWN_SERVER_ERROR for the whole request\n");

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// Kafka 3.7 cannot send a response holding a string longer than 32,767 bytes, at any
/// version: the request is answered as a whole with UNKNOWN_SERVER_ERROR, every entry
/// carrying it (with a null message in IncrementalAlterConfigs and CreateTopics, the error's
/// own message in DescribeConfigs). The error messages that quote a client's strings reach
/// that length: `Topic.validate`'s for a name of 32,687 bytes or more, and the ones naming a
/// config key. pg_kafka cut such a message to 32,767 bytes ending in "..." and answered the
/// rest of the request. It now answers as Kafka does, and applies nothing of the request.
pub async fn test_overlong_error_message_fails_the_request() -> TestResult {
    println!("=== Test: An error message longer than a string fails the whole request ===\n");
    let ctx = TestContext::new().await?;
    let topic = crate::fixtures::topic_with_partitions(&ctx, "overlong-msg", 1).await?;
    let created = ctx.unique_topic("overlong-msg-created").await;
    // The longest name whose message fits, and the shortest whose message does not.
    let fits = "x".repeat(MAX_STRING - TOO_LONG_MESSAGE_OVERHEAD);
    let over = "x".repeat(MAX_STRING - TOO_LONG_MESSAGE_OVERHEAD + 1);
    let whole_message = format!(
        "Topic name is invalid: the length of '{fits}' is longer than the max allowed length 249"
    );
    assert_eq!(whole_message.len(), MAX_STRING);
    let invalid_name = (error_codes::INVALID_TOPIC_EXCEPTION, Some(whole_message));
    let failed = (error_codes::UNKNOWN_SERVER_ERROR, None);
    let set = |value: &'static str| vec![("retention.ms", SET, Some(value))];

    println!("Step 1: IncrementalAlterConfigs v0-v1...");
    let long_key = "k".repeat(MAX_STRING);
    let other_key = "l".repeat(MAX_STRING);
    for version in 0..=1 {
        let got = alter(version, vec![resource(&fits, &set("1"))], false).await?;
        assert_eq!(
            got[0], invalid_name,
            "v{version}: a message of {MAX_STRING} bytes is sent whole"
        );
        let got = alter(
            version,
            vec![resource(&over, &set("1")), resource(&topic, &set("777"))],
            false,
        )
        .await?;
        assert_eq!(
            got,
            vec![failed.clone(); 2],
            "v{version}: a name of {} bytes",
            over.len()
        );
        for configs in [
            vec![(long_key.as_str(), SET, Some("1"))],
            vec![(long_key.as_str(), APPEND, Some("1"))],
            vec![
                (long_key.as_str(), SET, None),
                (other_key.as_str(), SET, None),
            ],
            vec![("retention.ms", SET, Some(long_key.as_str()))],
        ] {
            let got = alter(
                version,
                vec![
                    resource(&topic, &set("777")),
                    resource(&topic.replace("overlong", "overlong2"), &configs),
                ],
                false,
            )
            .await?;
            assert_eq!(
                got,
                vec![failed.clone(); 2],
                "v{version}: {} alteration(s) with a {MAX_STRING}-byte string",
                configs.len()
            );
        }
    }
    assert_eq!(
        db_topic_retention(ctx.db(), &topic).await?,
        None,
        "nothing of a failed request is applied"
    );
    println!("✅ UNKNOWN_SERVER_ERROR for every resource, nothing applied\n");

    println!("Step 2: DescribeConfigs v1-v4...");
    for version in 1..=4 {
        let got = describe(version, &[&fits]).await?;
        assert_eq!(got[0], (invalid_name.clone(), 0), "v{version}");
        let got = describe(version, &[&topic, &over, &topic]).await?;
        let failed = (
            (
                error_codes::UNKNOWN_SERVER_ERROR,
                Some(UNKNOWN_SERVER_ERROR_MESSAGE.to_string()),
            ),
            0,
        );
        assert_eq!(
            got,
            vec![failed; 3],
            "v{version}: a name of {} bytes",
            over.len()
        );
    }
    println!("✅ UNKNOWN_SERVER_ERROR for every resource\n");

    println!("Step 3: CreateTopics v2 and v5...");
    for version in [2, 5] {
        let got = create(version, &[&fits]).await?;
        assert_eq!(got[0].1, invalid_name, "v{version}");
        let got = create(version, &[&created, &over]).await?;
        let answers: Vec<Answer> = got.into_iter().map(|(_, answer)| answer).collect();
        assert_eq!(
            answers,
            vec![failed.clone(); 2],
            "v{version}: a name of {} bytes",
            over.len()
        );
    }
    let stored: i64 = ctx
        .db()
        .query_one(
            "SELECT count(*) FROM kafka.topics WHERE name = $1",
            &[&created],
        )
        .await?
        .get(0);
    assert_eq!(stored, 0, "no topic of a failed request is created");
    println!("✅ UNKNOWN_SERVER_ERROR for every topic, none created\n");

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// CreateTopics refuses a name with `Topic.validate`'s message, and CreatePartitions words
/// its refusals as Kafka 3.7 does, with a null message for a topic that does not exist.
pub async fn test_create_topics_and_partitions_messages_match_kafka() -> TestResult {
    println!("=== Test: CreateTopics and CreatePartitions messages match Kafka 3.7 ===\n");
    let ctx = TestContext::new().await?;
    let topic = crate::fixtures::topic_with_partitions(&ctx, "admin-messages", 2).await?;
    let missing = ctx.unique_topic("admin-messages-missing").await;

    println!("Step 1: CreateTopics names Kafka does not accept...");
    let too_long = "a".repeat(250);
    let cases = [
        ("", "the empty string is not allowed".to_string()),
        (".", "'.' is not allowed".to_string()),
        ("..", "'..' is not allowed".to_string()),
        (
            too_long.as_str(),
            format!("the length of '{too_long}' is longer than the max allowed length 249"),
        ),
        (
            "bad name!",
            "'bad name!' contains one or more characters other than ASCII alphanumerics, '.', \
             '_' and '-'"
                .to_string(),
        ),
    ];
    for version in [2, 5] {
        for (name, detail) in &cases {
            let got = create(version, &[name]).await?;
            assert_eq!(
                got[0].1,
                (
                    error_codes::INVALID_TOPIC_EXCEPTION,
                    Some(format!("Topic name is invalid: {detail}"))
                ),
                "CreateTopics v{version} of '{name:.20}'"
            );
        }
    }
    println!("✅ Topic.validate's messages\n");

    println!("Step 2: CreatePartitions...");
    let not_an_increase = |count: i32| {
        (
            error_codes::INVALID_PARTITIONS,
            Some(format!(
                "The topic {topic} currently has 2 partition(s); {count} would not be an increase."
            )),
        )
    };
    for count in [1, 0, -5] {
        assert_eq!(grow(&topic, count).await?, not_an_increase(count));
    }
    assert_eq!(
        grow(&topic, 2).await?,
        (
            error_codes::INVALID_PARTITIONS,
            Some("Topic already has 2 partition(s).".to_string())
        )
    );
    for name in [missing.as_str(), "bad!", ""] {
        assert_eq!(
            grow(name, 3).await?,
            (error_codes::UNKNOWN_TOPIC_OR_PARTITION, None),
            "CreatePartitions of '{name}'"
        );
    }
    assert_eq!(grow(&topic, 3).await?, (error_codes::NONE, None));
    println!("✅ Kafka's wording, and a null message for an unknown topic\n");

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// CreateTopics v`version` of `(name, num_partitions, replication_factor)` topics, answered
/// per topic in response order.
async fn create_sized(
    version: i16,
    topics: &[(&str, i32, i16)],
    validate_only: bool,
) -> Result<Vec<(String, Answer)>, String> {
    let mut request = CreateTopicsRequest::default();
    request.topics = topics
        .iter()
        .map(|(name, np, rf)| creatable(name, *np, *rf))
        .collect();
    request.timeout_ms = 10_000;
    request.validate_only = validate_only;
    let response = call(version, 7105, &request).await?;
    Ok(response
        .topics
        .into_iter()
        .map(|t| {
            (
                t.name.0.to_string(),
                (t.error_code, t.error_message.map(|m| m.to_string())),
            )
        })
        .collect())
}

/// Kafka 3.7 answers a CreateTopics of an existing topic TOPIC_ALREADY_EXISTS whatever its
/// partition count and replication factor, and a name colliding with an existing topic
/// INVALID_TOPIC_EXCEPTION the same way; `kafka-topics --create --if-not-exists` and Kafka
/// Connect's topic creation take the first as success. pg_kafka checked the counts first
/// (INVALID_PARTITIONS / INVALID_REPLICATION_FACTOR). For a new topic Kafka checks a
/// replication factor of 0 or below -1 before the partition count, and one above the
/// brokers after it.
pub async fn test_create_topics_answers_an_existing_topic_first() -> TestResult {
    println!("=== Test: CreateTopics answers an existing topic before its sizes ===\n");
    let ctx = TestContext::new().await?;
    let base = ctx.unique_topic("exists-first").await.replace('-', "");
    let existing = format!("{base}.x");
    let colliding = format!("{base}_x");
    let new = format!("{base}-new");
    assert_eq!(
        create_sized(5, &[(&existing, 1, 1)], false).await?[0].1,
        (error_codes::NONE, None)
    );

    let exists = (
        error_codes::TOPIC_ALREADY_EXISTS,
        Some(format!("Topic '{existing}' already exists.")),
    );
    let collides = (
        error_codes::INVALID_TOPIC_EXCEPTION,
        Some(format!(
            "Topic '{colliding}' collides with existing topic: {existing}"
        )),
    );
    let rf_invalid = (
        error_codes::INVALID_REPLICATION_FACTOR,
        Some("Replication factor must be larger than 0, or -1 to use the default value.".into()),
    );
    let np_invalid = (
        error_codes::INVALID_PARTITIONS,
        Some("Number of partitions was set to an invalid non-positive value.".into()),
    );
    let cases: Vec<(&str, &str, i32, i16, bool, &Answer)> = vec![
        ("exists np=0", &existing, 0, 1, false, &exists),
        ("exists np=-2", &existing, -2, 1, false, &exists),
        ("exists rf=3", &existing, 1, 3, false, &exists),
        ("exists rf=0", &existing, 1, 0, false, &exists),
        (
            "exists np=3 rf=3 validate_only",
            &existing,
            3,
            3,
            true,
            &exists,
        ),
        ("exists np=2000000", &existing, 2_000_000, 1, false, &exists),
        ("collides np=0", &colliding, 0, 1, false, &collides),
        ("collides rf=3", &colliding, 1, 3, false, &collides),
        ("new np=0 rf=0", &new, 0, 0, false, &rf_invalid),
        ("new np=-2 rf=0", &new, -2, 0, false, &rf_invalid),
        ("new np=0 rf=3", &new, 0, 3, false, &np_invalid),
    ];
    for version in [2, 5] {
        for (label, name, np, rf, validate_only, want) in &cases {
            let got = create_sized(version, &[(name, *np, *rf)], *validate_only).await?;
            println!("  v{version} {label}: {:?}", got[0].1);
            assert_eq!(&got[0].1, *want, "v{version} {label}");
        }
    }
    let stored: i64 = ctx
        .db()
        .query_one(
            "SELECT count(*) FROM kafka.topics WHERE name = ANY($1)",
            &[&vec![colliding.clone(), new.clone()]],
        )
        .await?
        .get(0);
    assert_eq!(stored, 0, "no refused topic is stored");
    ctx.db()
        .execute("DELETE FROM kafka.topics WHERE name = $1", &[&existing])
        .await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// What Kafka 3.7 keeps when a request fails as a whole (checked against a 3.7.0 broker):
/// an IncrementalAlterConfigs resource its broker refused before forwarding the request
/// (a resource named twice, a key named twice, a SET without a value, a resource type it
/// does not know, "Unknown resource type <id>") or answered itself (a BROKER_LOGGER resource,
/// which pg_kafka refuses with its own message) keeps its answer while the rest are
/// UNKNOWN_SERVER_ERROR, unless one of those answers has a message longer than a protocol
/// string: then every resource is UNKNOWN_SERVER_ERROR with a null message, as Kafka cannot
/// encode its response; and a failed CreateTopics lists every entry of the
/// request, a repeated name as often as it is given. A CreateTopics that does not fail
/// answers a repeated name once, after the other topics.
pub async fn test_whole_request_failures_keep_what_kafka_keeps() -> TestResult {
    println!("=== Test: what a request failed as a whole keeps ===\n");
    let ctx = TestContext::new().await?;
    let topic = crate::fixtures::topic_with_partitions(&ctx, "whole-fail", 1).await?;
    let other = crate::fixtures::topic_with_partitions(&ctx, "whole-fail-b", 1).await?;
    let failed: Answer = (error_codes::UNKNOWN_SERVER_ERROR, None);
    let refused = |m: &str| (error_codes::INVALID_REQUEST, Some(m.to_string()));
    let bad_op = resource(&other, &[("retention.ms", 9, Some("1"))]);
    let over = "x".repeat(MAX_STRING - TOO_LONG_MESSAGE_OVERHEAD + 1);
    let too_long = resource(&over, &[("retention.ms", SET, Some("1"))]);
    let unknown_type =
        |id: i8| resource("1", &[("log.retention.ms", SET, Some("1"))]).with_resource_type(id);

    println!("Step 1: IncrementalAlterConfigs v0-v1...");
    let dup_keys = resource(
        &topic,
        &[
            ("retention.ms", SET, Some("1")),
            ("retention.ms", SET, Some("2")),
        ],
    );
    let null_value = resource(&topic, &[("retention.ms", SET, None)]);
    let once = resource(&topic, &[("retention.ms", SET, Some("1"))]);
    // "Null value not supported for : <key>": 31 bytes before the key.
    let third = ctx.unique_topic("whole-fail-c").await;
    let null_key = |len: usize| resource(&third, &[(&"k".repeat(len), SET, None)]);
    let null_overlong = null_key(MAX_STRING - 30);
    let null_at_limit = null_key(MAX_STRING - 31);
    let at_limit_message = format!(
        "Null value not supported for : {}",
        "k".repeat(MAX_STRING - 31)
    );
    assert_eq!(at_limit_message.len(), MAX_STRING);
    for version in 0..=1 {
        for failing in [&bad_op, &too_long] {
            for (label, resources, want) in [
                (
                    "duplicate keys",
                    vec![dup_keys.clone(), failing.clone()],
                    vec![
                        refused("Error due to duplicate config keys"),
                        failed.clone(),
                    ],
                ),
                (
                    "null value",
                    vec![null_value.clone(), failing.clone()],
                    vec![
                        refused("Null value not supported for : retention.ms"),
                        failed.clone(),
                    ],
                ),
                (
                    "resource type 99",
                    vec![unknown_type(99), failing.clone()],
                    vec![refused("Unknown resource type 99"), failed.clone()],
                ),
                (
                    "resource type 0",
                    vec![unknown_type(0), failing.clone()],
                    vec![refused("Unknown resource type 0"), failed.clone()],
                ),
                (
                    "resource named twice",
                    vec![once.clone(), once.clone(), failing.clone()],
                    vec![
                        refused("Each resource must appear at most once."),
                        refused("Each resource must appear at most once."),
                        failed.clone(),
                    ],
                ),
                // A BROKER resource reaches the controller in Kafka: it fails with the rest.
                (
                    "BROKER resource",
                    vec![unknown_type(4), failing.clone()],
                    vec![failed.clone(), failed.clone()],
                ),
                // Kafka's broker answers a BROKER_LOGGER resource itself and keeps that
                // answer; a CLIENT_METRICS resource reaches the controller.
                (
                    "BROKER_LOGGER resource",
                    vec![unknown_type(8), failing.clone()],
                    vec![
                        refused("pg_kafka only supports TOPIC resources"),
                        failed.clone(),
                    ],
                ),
                (
                    "CLIENT_METRICS resource",
                    vec![unknown_type(16), failing.clone()],
                    vec![failed.clone(), failed.clone()],
                ),
            ] {
                let got = alter(version, resources, false).await?;
                println!("  v{version} {label}: {got:?}");
                assert_eq!(got, want, "v{version} {label}");
            }
        }
        assert_eq!(
            alter(version, vec![unknown_type(3)], false).await?,
            vec![refused("Unknown resource type 3")],
            "v{version}: an unknown type alone"
        );
        // A refusal of the broker's own whose message is over a protocol string: Kafka
        // cannot encode its response and answers every resource UNKNOWN_SERVER_ERROR with
        // a null message, the other refusals of its own included. (When another resource
        // was forwarded to the controller, a 3.7.0 broker sends no response at all and the
        // client times out; pg_kafka answers it the same way.)
        for (label, mut resources) in [
            ("alone", vec![]),
            ("duplicate keys", vec![dup_keys.clone()]),
            ("resource type 7", vec![unknown_type(7)]),
            ("BROKER_LOGGER resource", vec![unknown_type(8)]),
            ("resource named twice", vec![once.clone(), once.clone()]),
            ("an operation 9", vec![bad_op.clone()]),
            ("a too-long topic name", vec![too_long.clone()]),
            ("a valid SET", vec![once.clone()]),
        ] {
            resources.push(null_overlong.clone());
            let n = resources.len();
            let got = alter(version, resources, false).await?;
            println!("  v{version} over-long null-value message, {label}: {got:?}");
            assert_eq!(got, vec![failed.clone(); n], "v{version} {label}");
        }
        // A CLIENT_METRICS resource's unknown operation fails the request in Kafka's
        // controller, as a topic's does; a BROKER resource's is refused on that resource.
        let mut metrics_op = unknown_type(16);
        metrics_op.configs[0].config_operation = 9;
        let got = alter(version, vec![metrics_op, once.clone()], false).await?;
        assert_eq!(
            got,
            vec![failed.clone(); 2],
            "v{version} CLIENT_METRICS operation 9"
        );
        let mut broker_op = unknown_type(4);
        broker_op.configs[0].config_operation = 9;
        let got = alter(version, vec![broker_op, null_value.clone()], false).await?;
        assert_eq!(
            got,
            vec![
                refused("pg_kafka only supports TOPIC resources"),
                refused("Null value not supported for : retention.ms")
            ],
            "v{version} BROKER operation 9"
        );
        // At 32,767 bytes the message is sent.
        let got = alter(version, vec![null_at_limit.clone(), bad_op.clone()], false).await?;
        assert_eq!(
            got,
            vec![
                (error_codes::INVALID_REQUEST, Some(at_limit_message.clone())),
                failed.clone()
            ],
            "v{version} a null-value message of 32,767 bytes"
        );
    }
    assert_eq!(db_topic_retention(ctx.db(), &topic).await?, None);
    assert_eq!(db_topic_retention(ctx.db(), &other).await?, None);
    println!("✅ INVALID_REQUEST kept, nothing applied\n");

    println!("Step 2: CreateTopics v2 and v5...");
    let dup = ctx.unique_topic("whole-fail-dup").await;
    let fine = ctx.unique_topic("whole-fail-fine").await;
    for version in [2, 5] {
        let got = create(version, &[&dup, &dup, &over]).await?;
        let names: Vec<&str> = got.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(
            names,
            [dup.as_str(), dup.as_str(), over.as_str()],
            "v{version}"
        );
        assert!(got.iter().all(|(_, a)| *a == failed), "v{version}: {got:?}");
    }
    let got = create(5, &[&dup, &dup, &fine]).await?;
    println!("  duplicate and a valid topic: {got:?}");
    assert_eq!(
        got,
        vec![
            (fine.clone(), (error_codes::NONE, None)),
            (dup.clone(), refused("Duplicate topic name.")),
        ]
    );
    let stored: i64 = ctx
        .db()
        .query_one("SELECT count(*) FROM kafka.topics WHERE name = $1", &[&dup])
        .await?
        .get(0);
    assert_eq!(stored, 0);
    println!("✅ every entry listed when the request fails, a duplicate last otherwise\n");

    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}
