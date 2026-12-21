//! CreateTopics and CreatePartitions with manual replica assignments, as Kafka 3.7 answers
//! them (checked against a 3.7.0 KRaft broker with node id 1, the id pg_kafka reports).
//!
//! pg_kafka used to drop the assignments: `kafka-topics --replica-assignment 1,1,1` made a
//! topic of `pg_kafka.default_partitions` partitions and answered NONE, and an assignment
//! naming a broker that does not exist, or sent with a partition count, was accepted.

use super::configs::call;
use crate::common::TestResult;
use crate::error_codes;
use crate::setup::TestContext;
use crate::wire::requests::{creatable, s};
use kafka_protocol::messages::create_partitions_request::{
    CreatePartitionsAssignment, CreatePartitionsRequest, CreatePartitionsTopic,
};
use kafka_protocol::messages::create_topics_request::{
    CreatableReplicaAssignment, CreateTopicsRequest,
};
use kafka_protocol::messages::{BrokerId, TopicName};

/// The broker id pg_kafka reports in Metadata.
const BROKER: i32 = 1;

type Answer = (i16, Option<String>);
/// A CreateTopics case: label, partition count, replication factor, assignment, answer.
type CreateCase<'a> = (&'a str, i32, i16, Vec<(i32, &'a [i32])>, Answer);
/// A CreatePartitions case: label, new count, assignments, answer.
type GrowCase<'a> = (&'a str, i32, Option<&'a [&'a [i32]]>, Answer);

/// One CreateTopics v5 topic with `assignments`, answered with its code, message and the
/// partition count and replication factor the response reports.
async fn create_assigned(
    name: &str,
    num_partitions: i32,
    replication_factor: i16,
    assignments: &[(i32, &[i32])],
    validate_only: bool,
) -> Result<(Answer, i32, i16), String> {
    let mut topic = creatable(name, num_partitions, replication_factor);
    topic.assignments = assignments
        .iter()
        .map(|(partition, brokers)| {
            CreatableReplicaAssignment::default()
                .with_partition_index(*partition)
                .with_broker_ids(brokers.iter().map(|b| BrokerId(*b)).collect())
        })
        .collect();
    let mut request = CreateTopicsRequest::default();
    request.topics = vec![topic];
    request.timeout_ms = 10_000;
    request.validate_only = validate_only;
    let response = call(5, 7201, &request).await?;
    let t = response.topics.first().ok_or("no CreateTopics result")?;
    Ok((
        (
            t.error_code,
            t.error_message.as_ref().map(ToString::to_string),
        ),
        t.num_partitions,
        t.replication_factor,
    ))
}

/// CreatePartitions v1 of one topic to `count`, with `assignments` (one broker list per
/// added partition, `None` for none).
async fn grow_assigned(
    name: &str,
    count: i32,
    assignments: Option<&[&[i32]]>,
    validate_only: bool,
) -> Result<Answer, String> {
    let request = CreatePartitionsRequest::default()
        .with_timeout_ms(10_000)
        .with_validate_only(validate_only)
        .with_topics(vec![CreatePartitionsTopic::default()
            .with_name(TopicName(s(name)))
            .with_count(count)
            .with_assignments(assignments.map(|lists| {
                lists
                    .iter()
                    .map(|brokers| {
                        CreatePartitionsAssignment::default()
                            .with_broker_ids(brokers.iter().map(|b| BrokerId(*b)).collect())
                    })
                    .collect()
            }))]);
    let response = call(1, 7202, &request).await?;
    let r = response
        .results
        .first()
        .ok_or("no CreatePartitions result")?;
    Ok((
        r.error_code,
        r.error_message.as_ref().map(ToString::to_string),
    ))
}

async fn stored_partitions(ctx: &TestContext, name: &str) -> Result<Option<i32>, String> {
    let row = ctx
        .db()
        .query_opt(
            "SELECT partitions FROM kafka.topics WHERE name = $1",
            &[&name],
        )
        .await
        .map_err(|e| e.to_string())?;
    Ok(row.map(|r| r.get(0)))
}

/// CreateTopics with a manual replica assignment creates one partition per entry, and
/// refuses what Kafka 3.7 refuses with its codes and messages: a partition count or
/// replication factor other than -1 (INVALID_REQUEST), and an assignment it cannot place
/// (INVALID_REPLICA_ASSIGNMENT: a repeated or non-contiguous partition index, an empty
/// replica list, a broker that does not exist or is named twice). CreatePartitions checks
/// its assignments the same way, after the count is an increase.
pub async fn test_replica_assignments_are_applied_and_checked_as_kafka() -> TestResult {
    println!("=== Test: manual replica assignments, as Kafka 3.7 ===\n");
    let ctx = TestContext::new().await?;
    let base = ctx.unique_topic("assign").await;
    let name = |tag: &str| format!("{base}-{tag}");
    let ok = name("ok");
    let checked = name("validate");

    println!("Step 1: an assignment of three partitions...");
    let got = create_assigned(
        &ok,
        -1,
        -1,
        &[(0, &[BROKER]), (1, &[BROKER]), (2, &[BROKER])],
        false,
    )
    .await?;
    println!("  {got:?}");
    assert_eq!(got, ((error_codes::NONE, None), 3, 1));
    assert_eq!(stored_partitions(&ctx, &ok).await?, Some(3));
    let got = create_assigned(&checked, -1, -1, &[(1, &[BROKER]), (0, &[BROKER])], true).await?;
    assert_eq!(got, ((error_codes::NONE, None), 2, 1), "validate_only");
    assert_eq!(stored_partitions(&ctx, &checked).await?, None);
    println!("✅ one partition per entry, the response reporting 2-3 partitions of factor 1\n");

    println!("Step 2: assignments Kafka refuses...");
    let request = |m: &str| (error_codes::INVALID_REQUEST, Some(m.to_string()));
    let placement = |m: &str| (error_codes::INVALID_REPLICA_ASSIGNMENT, Some(m.to_string()));
    let rf_set = "A manual partition assignment was specified, but replication factor was not \
                  set to -1.";
    let np_set = "A manual partition assignment was specified, but numPartitions was not set \
                  to -1.";
    let not_contiguous = "partitions should be a consecutive 0-based integer sequence";
    let empty = "The manual partition assignment includes an empty replica list.";
    let unknown = |b: i32| {
        format!("The manual partition assignment includes broker {b}, but no such broker is registered.")
    };
    let twice = "The manual partition assignment includes the broker 1 more than once.";
    let cases: Vec<CreateCase<'_>> = vec![
        ("rf1", -1, 1, vec![(0, &[BROKER])], request(rf_set)),
        ("np1", 1, -1, vec![(0, &[BROKER])], request(np_set)),
        ("np3rf3", 3, 3, vec![(0, &[BROKER])], request(rf_set)),
        ("rf0", -1, 0, vec![(0, &[BROKER])], request(rf_set)),
        (
            "dup",
            -1,
            -1,
            vec![(0, &[BROKER]), (0, &[BROKER])],
            placement("Found multiple manual partition assignments for partition 0"),
        ),
        (
            "gap",
            -1,
            -1,
            vec![(0, &[BROKER]), (2, &[BROKER])],
            placement(not_contiguous),
        ),
        (
            "from1",
            -1,
            -1,
            vec![(1, &[BROKER])],
            placement(not_contiguous),
        ),
        (
            "neg",
            -1,
            -1,
            vec![(-1, &[BROKER])],
            placement(not_contiguous),
        ),
        ("empty", -1, -1, vec![(0, &[])], placement(empty)),
        ("unknown", -1, -1, vec![(0, &[99])], placement(&unknown(99))),
        (
            "twice",
            -1,
            -1,
            vec![(0, &[BROKER, BROKER])],
            placement(twice),
        ),
        // In ascending order: broker 1 twice comes before broker 99.
        (
            "unknown-twice",
            -1,
            -1,
            vec![(0, &[99, BROKER, BROKER])],
            placement(twice),
        ),
        // Every entry is checked before the indexes are.
        (
            "empty-gap",
            -1,
            -1,
            vec![(1, &[]), (0, &[BROKER])],
            placement(empty),
        ),
        (
            "gap-empty",
            -1,
            -1,
            vec![(0, &[BROKER]), (2, &[BROKER]), (3, &[])],
            placement(empty),
        ),
        (
            "unknown-p1",
            -1,
            -1,
            vec![(0, &[BROKER]), (1, &[7])],
            placement(&unknown(7)),
        ),
    ];
    let mut refused = Vec::new();
    for (tag, np, rf, assignments, want) in &cases {
        let topic = name(tag);
        let (answer, partitions, factor) =
            create_assigned(&topic, *np, *rf, assignments, false).await?;
        println!("  {tag}: {answer:?}");
        assert_eq!(&answer, want, "{tag}");
        assert_eq!((partitions, factor), (-1, -1), "{tag}");
        refused.push(topic);
    }
    let stored: i64 = ctx
        .db()
        .query_one(
            "SELECT count(*) FROM kafka.topics WHERE name = ANY($1)",
            &[&refused],
        )
        .await?
        .get(0);
    assert_eq!(stored, 0, "no refused topic is stored");
    // An existing topic is TOPIC_ALREADY_EXISTS before its assignment is looked at.
    let (answer, _, _) = create_assigned(&ok, 2, 2, &[(0, &[99])], false).await?;
    assert_eq!(
        answer,
        (
            error_codes::TOPIC_ALREADY_EXISTS,
            Some(format!("Topic '{ok}' already exists."))
        )
    );
    println!("✅ Kafka's codes and messages, nothing stored\n");

    println!("Step 3: CreatePartitions with assignments...");
    assert_eq!(
        grow_assigned(&ok, 5, Some(&[&[BROKER], &[BROKER]]), true).await?,
        (error_codes::NONE, None),
        "validate_only"
    );
    assert_eq!(stored_partitions(&ctx, &ok).await?, Some(3));
    let added = |adding: i32, given: usize| {
        placement(&format!(
            "Attempted to add {adding} additional partition(s), but only {given} assignment(s) \
             were specified."
        ))
    };
    let grows: Vec<GrowCase<'_>> = vec![
        ("too few", 5, Some(&[&[BROKER]]), added(2, 1)),
        ("too many", 4, Some(&[&[BROKER], &[BROKER]]), added(1, 2)),
        ("none", 4, Some(&[]), added(1, 0)),
        ("unknown", 4, Some(&[&[99]]), placement(&unknown(99))),
        ("twice", 4, Some(&[&[BROKER, BROKER]]), placement(twice)),
        ("empty", 4, Some(&[&[]]), placement(empty)),
        (
            "not an increase",
            3,
            Some(&[&[BROKER]]),
            (
                error_codes::INVALID_PARTITIONS,
                Some("Topic already has 3 partition(s).".to_string()),
            ),
        ),
    ];
    for (tag, count, assignments, want) in grows {
        let got = grow_assigned(&ok, count, assignments, false).await?;
        println!("  {tag}: {got:?}");
        assert_eq!(got, want, "CreatePartitions {tag}");
    }
    assert_eq!(
        stored_partitions(&ctx, &ok).await?,
        Some(3),
        "nothing grown"
    );
    assert_eq!(
        grow_assigned(&ok, 5, Some(&[&[BROKER], &[BROKER]]), false).await?,
        (error_codes::NONE, None)
    );
    assert_eq!(stored_partitions(&ctx, &ok).await?, Some(5));
    println!("✅ the same checks, and an assignment that fits grows the topic\n");

    ctx.db()
        .execute("DELETE FROM kafka.topics WHERE name = $1", &[&ok])
        .await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}
