//! One small request must not hold the DB thread for long, however many entries it lists:
//! the DB thread serves every client, so a request whose topic, partition, resource or group
//! entries each cost a database round trip stalls the whole broker for as long as it runs.
//! Each test sends a ~100-200 KB request of repeated (or many distinct) entries on its own
//! connection while another connection reads the log end of a partition every few
//! milliseconds, and bounds how long the request can have held the DB thread (see
//! [`measure_each`]) as well as checking the answer, which follows Kafka 3.7's.

use crate::common::{DynResult, TestResult};
use crate::setup::TestContext;
use crate::wire::records::plain_batch;
use crate::wire::requests::{creatable, create_topics_raw};
use crate::wire::{decode_response, read_frame_within, request_frame, Wire};
use bytes::Bytes;
use kafka_protocol::messages::{
    add_partitions_to_txn_request::{AddPartitionsToTxnRequest, AddPartitionsToTxnTopic},
    create_partitions_request::{CreatePartitionsRequest, CreatePartitionsTopic},
    create_topics_request::CreateTopicsRequest,
    delete_groups_request::DeleteGroupsRequest,
    delete_records_request::{DeleteRecordsPartition, DeleteRecordsRequest, DeleteRecordsTopic},
    delete_topics_request::DeleteTopicsRequest,
    describe_configs_request::{DescribeConfigsRequest, DescribeConfigsResource},
    describe_groups_request::DescribeGroupsRequest,
    fetch_request::{FetchPartition, FetchRequest, FetchTopic},
    incremental_alter_configs_request::{
        AlterConfigsResource, AlterableConfig, IncrementalAlterConfigsRequest,
    },
    list_offsets_request::{ListOffsetsPartition, ListOffsetsRequest, ListOffsetsTopic},
    metadata_request::{MetadataRequest, MetadataRequestTopic},
    offset_commit_request::{
        OffsetCommitRequest, OffsetCommitRequestPartition, OffsetCommitRequestTopic,
    },
    offset_fetch_request::{OffsetFetchRequest, OffsetFetchRequestTopic},
    txn_offset_commit_request::{
        TxnOffsetCommitRequest, TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
    },
    BrokerId, GroupId, ProducerId, TopicName, TransactionalId,
};
use kafka_protocol::protocol::{Request, StrBytes};
use kafka_protocol::records::Compression;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

/// The longest a hostile request may hold the DB thread on a machine where an ordinary
/// request costs it little: each request below costs it a few milliseconds once its entries
/// share their lookups and a repeated entry is acted on once; one database round trip per
/// entry costs it 65 ms to 11 s. A slower or busier machine gets the bound of
/// [`STALL_REQUESTS`] instead, whichever is longer.
const STALL_FLOOR: Duration = Duration::from_millis(50);

/// The longest a hostile request may hold the DB thread, in ordinary requests: what this many
/// reads of one partition's log end cost the DB thread, measured right before the request
/// ([`ordinary_request_cost`]). The time a request takes depends on the machine and on what
/// else runs on it, and so does this control, by the same factor.
const STALL_REQUESTS: u32 = 150;

/// Ordinary requests timed to learn what one costs the DB thread.
const CALIBRATION_REQUESTS: usize = 512;

/// The connections [`ordinary_request_cost`] spreads them over: with at most 8 unanswered
/// on each, 128 wait at once, twice what one group-commit batch takes.
const CALIBRATION_CONNECTIONS: usize = 16;

/// The pause between two probes on the probe connection.
const PROBE_GAP: Duration = Duration::from_millis(10);

/// How often a request whose measurement exceeds its bound is measured.
const ATTEMPTS: usize = 3;

fn s(v: &str) -> StrBytes {
    StrBytes::from_string(v.to_string())
}

fn topic_name(v: &str) -> TopicName {
    TopicName(s(v))
}

/// A short name, `tag` and five hex digits: short names make the most entries per byte.
fn short_name(tag: &str) -> String {
    format!("{tag}{}", &uuid::Uuid::new_v4().simple().to_string()[..5])
}

/// `n` distinct names, `prefix` and a five-digit counter.
fn numbered(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i:05}")).collect()
}

/// A hostile request's answer and how long it can have held the DB thread.
struct Measured<T> {
    response: T,
    /// The attempt (from 0) the answer is from.
    attempt: usize,
    took: Duration,
    worst: Duration,
    probes: usize,
    /// The most the request can have held the DB thread: see [`measure_each`].
    held: Duration,
    /// What it may hold it for: see [`stall_bound`].
    bound: Duration,
}

impl<T> Measured<T> {
    /// How much of its bound the request used.
    fn used(&self) -> f64 {
        self.held.as_secs_f64() / self.bound.as_secs_f64()
    }
}

/// What a hostile request sent now may hold the DB thread for: [`STALL_REQUESTS`] ordinary
/// requests as measured now, at least [`STALL_FLOOR`], and at least `control`, a test's own
/// measurement of work its request cannot avoid (zero for a request that has none).
async fn stall_bound(probe_topic: &str, control: Duration) -> DynResult<Duration> {
    let ordinary = ordinary_request_cost(probe_topic).await?;
    let bound = STALL_FLOOR.max(ordinary * STALL_REQUESTS).max(control);
    println!(
        "  an ordinary request costs the DB thread {ordinary:?} now: bound {bound:?} \
         ({STALL_REQUESTS} of them, at least {STALL_FLOOR:?} and the test's control {control:?})"
    );
    Ok(bound)
}

/// Keep the attempt that used the least of its bound in `best`; whether `m` is within its.
fn keep_best<T>(best: &mut Option<Measured<T>>, m: Measured<T>) -> bool {
    let within = m.held < m.bound;
    if best.as_ref().is_none_or(|b| m.used() < b.used()) {
        *best = Some(m);
    }
    within
}

/// [`measure_each`] of `request` itself on every attempt, for a request that costs the same
/// each time it is sent.
async fn measure<R: Request + Clone>(
    probe_topic: &str,
    version: i16,
    request: &R,
) -> DynResult<Measured<R::Response>> {
    measure_each(probe_topic, version, |_| request.clone()).await
}

/// Send `make(attempt)` at `version` on its own connection while another connection reads
/// the log end of partition 0 of `probe_topic` (ListOffsets, which writes nothing, so the
/// probe never waits for a WAL flush of its own) and pauses [`PROBE_GAP`] between reads.
///
/// The request can have held the DB thread for at most `min(took, worst + PROBE_GAP)`: no
/// longer than it took to be answered, and no longer than the slowest probe plus the pause
/// before the next one, since a probe sent while the DB thread is held waits until it is
/// free and probes are sent until the answer arrives. A request answered before the first
/// probe is bounded by its own time. One attempt can still measure a stall that is not the
/// request's (a checkpoint, the test machine), so a measurement over its bound
/// ([`stall_bound`], measured anew before each attempt) is repeated, up to [`ATTEMPTS`]
/// times, and the attempt that used the least of its bound is returned: a request that holds
/// the DB thread does so on every attempt.
async fn measure_each<R: Request>(
    probe_topic: &str,
    version: i16,
    mut make: impl FnMut(usize) -> R,
) -> DynResult<Measured<R::Response>> {
    let mut probe = Wire::connect().await?;
    let (code, _, _) = probe.list_offsets(probe_topic, 0, -1, 0).await?;
    assert_eq!(code, 0, "the probe works before the request");
    let mut best: Option<Measured<R::Response>> = None;
    for attempt in 0..ATTEMPTS {
        let bound = stall_bound(probe_topic, Duration::ZERO).await?;
        let request = make(attempt);
        let m = measure_once(&mut probe, probe_topic, version, &request, attempt, bound).await?;
        if keep_best(&mut best, m) {
            break;
        }
    }
    Ok(best.expect("at least one attempt"))
}

/// What one ordinary request costs the DB thread right now: [`CALIBRATION_REQUESTS`] reads
/// of the log end of partition 0 of `probe_topic` (ListOffsets v1, one partition), pipelined
/// on [`CALIBRATION_CONNECTIONS`] connections at once, timed from the first byte sent to the
/// last answer read, divided by their number.
///
/// One connection would not measure that: its reader holds at most 8 requests other than
/// Fetch unanswered (`MAX_UNANSWERED` in `listener/response_budget.rs`), so each group of 8
/// waits a round trip between the network thread and the DB thread, and the figure is half
/// round trips (0.7 ms a request sequentially, 0.3 ms pipelined on one connection, on a
/// four-core machine). Spread over enough connections that more requests wait than one
/// group-commit batch takes (64), the DB thread always has the next batch queued, so the
/// time is what it spends on them; each request's share of its batch's commit included.
async fn ordinary_request_cost(probe_topic: &str) -> DynResult<Duration> {
    let mut p = ListOffsetsPartition::default();
    p.partition_index = 0;
    p.timestamp = -1;
    let mut t = ListOffsetsTopic::default();
    t.name = topic_name(probe_topic);
    t.partitions = vec![p];
    let mut req = ListOffsetsRequest::default();
    req.replica_id = BrokerId(-1);
    req.topics = vec![t];
    let per_connection = CALIBRATION_REQUESTS / CALIBRATION_CONNECTIONS;
    let mut frames = Vec::new();
    for corr in 0..per_connection {
        frames.extend(request_frame(1, i32::try_from(corr)?, &req));
    }
    let mut streams = Vec::with_capacity(CALIBRATION_CONNECTIONS);
    for _ in 0..CALIBRATION_CONNECTIONS {
        let stream = TcpStream::connect(crate::common::broker_addr()).await?;
        stream.set_nodelay(true)?;
        streams.push(stream);
    }
    let started = Instant::now();
    let mut connections = tokio::task::JoinSet::new();
    for mut stream in streams {
        let frames = frames.clone();
        connections.spawn(async move {
            // Some 1.3 KB of requests and 1.6 KB of answers a connection: both fit the
            // socket buffers.
            stream.write_all(&frames).await.map_err(|e| e.to_string())?;
            for corr in 0..per_connection {
                let frame = read_frame_within(&mut stream, Duration::from_secs(60))
                    .await
                    .map_err(|e| e.to_string())?
                    .ok_or("connection closed during the calibration")?;
                let (got, response) =
                    decode_response::<ListOffsetsRequest>(1, &frame).map_err(|e| e.to_string())?;
                if i32::try_from(corr).ok() != Some(got)
                    || response.topics[0].partitions[0].error_code != 0
                {
                    return Err(format!("calibration request {corr} answered {response:?}"));
                }
            }
            Ok::<(), String>(())
        });
    }
    while let Some(done) = connections.join_next().await {
        done??;
    }
    Ok(started.elapsed() / u32::try_from(per_connection * CALIBRATION_CONNECTIONS)?)
}

/// One attempt of [`measure_each`].
async fn measure_once<R: Request>(
    probe: &mut Wire,
    probe_topic: &str,
    version: i16,
    request: &R,
    attempt: usize,
    bound: Duration,
) -> DynResult<Measured<R::Response>> {
    let frame = request_frame(version, 1, request);
    let size = frame.len();
    let hostile = tokio::spawn(async move {
        let started = Instant::now();
        let mut stream = TcpStream::connect(crate::common::broker_addr())
            .await
            .map_err(|e| e.to_string())?;
        stream.write_all(&frame).await.map_err(|e| e.to_string())?;
        let answer = read_frame_within(&mut stream, Duration::from_secs(120))
            .await
            .map_err(|e| e.to_string())?
            .ok_or("connection closed instead of an answer")?;
        Ok::<_, String>((answer, started.elapsed()))
    });
    let mut worst = Duration::ZERO;
    let mut probes = 0;
    while !hostile.is_finished() {
        let started = Instant::now();
        let (code, _, _) = probe.list_offsets(probe_topic, 0, -1, 0).await?;
        assert_eq!(code, 0, "a probe alongside the request failed");
        worst = worst.max(started.elapsed());
        probes += 1;
        tokio::time::sleep(PROBE_GAP).await;
    }
    let (answer, took) = hostile.await??;
    let (correlation, response) = decode_response::<R>(version, &answer)?;
    assert_eq!(correlation, 1);
    let held = if probes == 0 {
        took
    } else {
        took.min(worst + PROBE_GAP)
    };
    println!(
        "  attempt {attempt}: {size}-byte request answered after {took:?}; {probes} probes \
         alongside, the slowest {worst:?}; held the DB thread at most {held:?}"
    );
    Ok(Measured {
        response,
        attempt,
        took,
        worst,
        probes,
        held,
        bound,
    })
}

/// The request cannot have held the DB thread for long.
fn assert_not_stalled<T>(m: &Measured<T>) {
    assert!(
        m.held < m.bound,
        "the request may have held the DB thread for {:?} on its best of {ATTEMPTS} attempts, \
         for a bound of {:?} (answered after {:?}, {} probes alongside, the slowest {:?})",
        m.held,
        m.bound,
        m.took,
        m.probes,
        m.worst
    );
}

/// How many entries carry each error code.
fn tally(codes: impl IntoIterator<Item = i16>) -> BTreeMap<i16, usize> {
    let mut t = BTreeMap::new();
    for c in codes {
        *t.entry(c).or_default() += 1;
    }
    t
}

/// A test context and a one-partition probe topic.
async fn setup(tag: &str) -> DynResult<(TestContext, String)> {
    let ctx = TestContext::new().await?;
    let probe = ctx.unique_topic(&format!("net-fan-{tag}")).await;
    let created = create_topics_raw(vec![creatable(&probe, 1, 1)]).await?;
    assert_eq!(created[0].error_code, 0, "{created:?}");
    writable(&probe).await?;
    Ok((ctx, probe))
}

/// Wait until partition 0 of `topic` takes a produce (at once here; a reference Kafka
/// broker elects the leader of a new topic shortly after creating it).
async fn writable(topic: &str) -> DynResult<()> {
    let mut w = Wire::connect().await?;
    let value = plain_batch(&[Bytes::from_static(b"w")], Compression::None);
    for _ in 0..50 {
        if w.produce(topic, 0, value.clone(), None).await?.0 == 0 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(format!("{topic} never took a produce").into())
}

/// A topic with a short name and `partitions` partitions, created for one test.
async fn short_topic(tag: &str, partitions: i32) -> DynResult<String> {
    let name = short_name(tag);
    let created = create_topics_raw(vec![creatable(&name, partitions, 1)]).await?;
    assert_eq!(created[0].error_code, 0, "{created:?}");
    writable(&name).await?;
    Ok(name)
}

/// Drop every topic whose name starts with `prefix` (topics the context does not know).
async fn drop_topics(ctx: &TestContext, prefix: &str) -> DynResult<()> {
    ctx.db()
        .execute(
            "DELETE FROM kafka.topics WHERE starts_with(name, $1)",
            &[&prefix],
        )
        .await?;
    Ok(())
}

/// How many topics' names start with `prefix`.
async fn topics_named(ctx: &TestContext, prefix: &str) -> DynResult<i64> {
    Ok(ctx
        .db()
        .query_one(
            "SELECT count(*) FROM kafka.topics WHERE starts_with(name, $1)",
            &[&prefix],
        )
        .await?
        .get(0))
}

fn metadata_request(names: &[String], auto_create: bool) -> MetadataRequest {
    let mut req = MetadataRequest::default();
    req.topics = Some(
        names
            .iter()
            .map(|n| {
                let mut t = MetadataRequestTopic::default();
                t.name = Some(topic_name(n));
                t
            })
            .collect(),
    );
    req.allow_auto_topic_creation = auto_create;
    req
}

/// Metadata v1 naming one short topic 18,000 times (144 KB): Kafka answers each distinct
/// name once, and the missing topic is auto-created once. Each attempt of the missing
/// round names a topic of its own, so every attempt auto-creates one.
pub async fn test_metadata_of_a_repeated_name_is_answered_once() -> TestResult {
    println!("=== Test: Metadata of one name repeated 18,000 times ===\n");
    let (ctx, probe) = setup("md").await?;
    let base = short_name("fm");
    let name_of = |attempt: usize| format!("{base}{attempt}");
    for round in ["missing (auto-created)", "existing"] {
        println!("Step: the topic {round}");
        let existing = round == "existing";
        let m = measure_each(&probe, 1, |attempt| {
            // The existing round names the topic the missing round created first.
            let name = name_of(if existing { 0 } else { attempt });
            metadata_request(&vec![name; 18_000], true)
        })
        .await?;
        let name = name_of(if existing { 0 } else { m.attempt });
        let names: Vec<String> = m
            .response
            .topics
            .iter()
            .map(|t| {
                t.name
                    .as_ref()
                    .map_or_else(String::new, |n| n.0.to_string())
            })
            .collect();
        println!(
            "  {} topic entries, codes {:?}",
            names.len(),
            tally(m.response.topics.iter().map(|t| t.error_code))
        );
        assert_not_stalled(&m);
        assert_eq!(names.len(), 1, "one entry for the one name");
        assert_eq!(names[0], name);
        assert_eq!(m.response.topics[0].error_code, 0);
        assert_eq!(topics_named(&ctx, &name).await?, 1);
    }
    drop_topics(&ctx, &base).await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// Metadata v4 without auto-creation naming 13,000 distinct missing topics (182 KB): each
/// is UNKNOWN_TOPIC_OR_PARTITION, looked up together.
pub async fn test_metadata_of_many_missing_names_is_answered_quickly() -> TestResult {
    println!("=== Test: Metadata of 13,000 distinct missing names ===\n");
    let (ctx, probe) = setup("mdm").await?;
    let prefix = short_name("mm");
    let req = metadata_request(&numbered(&prefix, 13_000), false);
    let m = measure(&probe, 4, &req).await?;
    let codes = tally(m.response.topics.iter().map(|t| t.error_code));
    println!("  codes {codes:?}");
    assert_eq!(codes, BTreeMap::from([(3, 13_000)]));
    assert_not_stalled(&m);
    assert_eq!(topics_named(&ctx, &prefix).await?, 0);
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// What the creation of `rows` topics costs the database when one statement inserts them
/// all: the statement run from the test's own session on names of its own and rolled back.
/// This is work a request that creates as many topics cannot avoid, on this machine and
/// under its present load.
async fn one_statement_create_cost(ctx: &TestContext, rows: i32) -> DynResult<Duration> {
    let prefix = short_name("ctl");
    ctx.db().batch_execute("BEGIN").await?;
    let started = Instant::now();
    let inserted = ctx
        .db()
        .execute(
            "INSERT INTO kafka.topics (name, partitions)
             SELECT $1 || g, 1 FROM generate_series(1, $2::int4) AS g
             ON CONFLICT (name) DO NOTHING",
            &[&prefix, &rows],
        )
        .await;
    let took = started.elapsed();
    ctx.db().batch_execute("ROLLBACK").await?;
    assert_eq!(
        inserted?,
        u64::try_from(rows)?,
        "the control created its rows"
    );
    Ok(took)
}

/// What a request creating `rows` topics may hold the DB thread for, as a multiple of
/// [`one_statement_create_cost`]: creating them one statement per name costs 3,000 names
/// several times the one statement.
const CREATE_ALLOWANCE: u32 = 2;

/// Metadata v1 with auto-creation naming 3,000 distinct missing topics (42 KB): each is
/// created, all in one statement. Creating 3,000 topics is work the request cannot avoid
/// (55 to 80 ms on a four-core machine), so its bound is at least [`CREATE_ALLOWANCE`] times
/// what one statement creating 3,000 topics costs when run directly, measured before each
/// attempt. Each attempt names topics of its own.
pub async fn test_metadata_auto_creates_many_names_together() -> TestResult {
    const NAMES: i32 = 3_000;
    println!("=== Test: Metadata auto-creating 3,000 distinct names ===\n");
    let (ctx, probe) = setup("mda").await?;
    let base = short_name("ma");
    let prefix_of = |attempt: usize| format!("{base}{attempt}-");
    let mut wire = Wire::connect().await?;
    let mut best = None;
    for attempt in 0..ATTEMPTS {
        let control = one_statement_create_cost(&ctx, NAMES).await?;
        println!("  one statement creating {NAMES} topics takes {control:?}");
        let bound = stall_bound(&probe, control * CREATE_ALLOWANCE).await?;
        let request = metadata_request(
            &numbered(&prefix_of(attempt), usize::try_from(NAMES)?),
            true,
        );
        if keep_best(
            &mut best,
            measure_once(&mut wire, &probe, 1, &request, attempt, bound).await?,
        ) {
            break;
        }
    }
    let m = best.expect("at least one attempt");
    let codes = tally(m.response.topics.iter().map(|t| t.error_code));
    let with_partitions = m
        .response
        .topics
        .iter()
        .filter(|t| !t.partitions.is_empty())
        .count();
    println!("  codes {codes:?}, {with_partitions} with partitions");
    let created = topics_named(&ctx, &prefix_of(m.attempt)).await?;
    drop_topics(&ctx, &base).await?;
    assert_not_stalled(&m);
    assert_eq!(codes, BTreeMap::from([(0, 3_000)]));
    assert_eq!(with_partitions, 3_000);
    assert_eq!(created, 3_000);
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// ListOffsets v1 listing partition 0 of one topic 15,000 times (180 KB): Kafka answers
/// every entry of a repeated partition INVALID_REQUEST and reads nothing for it.
pub async fn test_list_offsets_of_a_repeated_partition_is_refused_quickly() -> TestResult {
    println!("=== Test: ListOffsets of one partition repeated 15,000 times ===\n");
    let (ctx, probe) = setup("lo").await?;
    let mut t = ListOffsetsTopic::default();
    t.name = topic_name(&probe);
    t.partitions = (0..15_000)
        .map(|_| {
            let mut p = ListOffsetsPartition::default();
            p.partition_index = 0;
            p.timestamp = -1;
            p
        })
        .collect();
    let mut req = ListOffsetsRequest::default();
    req.replica_id = BrokerId(-1);
    req.topics = vec![t];
    let m = measure(&probe, 1, &req).await?;
    let codes = tally(
        m.response
            .topics
            .iter()
            .flat_map(|t| t.partitions.iter().map(|p| p.error_code)),
    );
    println!(
        "  {} topic entries, codes {codes:?}",
        m.response.topics.len()
    );
    assert_eq!(codes, BTreeMap::from([(42, 15_000)]));
    assert_not_stalled(&m);
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// ListOffsets v1 of 7,000 distinct missing topics (210 KB): each UNKNOWN_TOPIC_OR_PARTITION.
pub async fn test_list_offsets_of_many_missing_topics_is_answered_quickly() -> TestResult {
    println!("=== Test: ListOffsets of 7,000 distinct missing topics ===\n");
    let (ctx, probe) = setup("lom").await?;
    let prefix = short_name("lm");
    let mut req = ListOffsetsRequest::default();
    req.replica_id = BrokerId(-1);
    req.topics = numbered(&prefix, 7_000)
        .iter()
        .map(|n| {
            let mut p = ListOffsetsPartition::default();
            p.timestamp = -1;
            let mut t = ListOffsetsTopic::default();
            t.name = topic_name(n);
            t.partitions = vec![p];
            t
        })
        .collect();
    let m = measure(&probe, 1, &req).await?;
    let codes = tally(
        m.response
            .topics
            .iter()
            .flat_map(|t| t.partitions.iter().map(|p| p.error_code)),
    );
    println!("  codes {codes:?}");
    assert_eq!(codes, BTreeMap::from([(3, 7_000)]));
    assert_not_stalled(&m);
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// OffsetCommit v2 (simple-consumer style) of partition 0 of one topic 12,000 times
/// (168 KB): Kafka stores the request's last offset for the partition and answers it once.
pub async fn test_offset_commit_of_a_repeated_partition_is_answered_quickly() -> TestResult {
    println!("=== Test: OffsetCommit of one partition repeated 12,000 times ===\n");
    let (ctx, probe) = setup("oc").await?;
    let group = ctx.unique_group("net-fan-oc").await;
    let mut t = OffsetCommitRequestTopic::default();
    t.name = topic_name(&probe);
    t.partitions = (0..12_000)
        .map(|i| {
            let mut p = OffsetCommitRequestPartition::default();
            p.partition_index = 0;
            p.committed_offset = i;
            p
        })
        .collect();
    let mut req = OffsetCommitRequest::default();
    req.group_id = GroupId(s(&group));
    req.generation_id_or_member_epoch = -1;
    req.retention_time_ms = -1;
    req.topics = vec![t];
    let m = measure(&probe, 2, &req).await?;
    let entries: usize = m.response.topics.iter().map(|t| t.partitions.len()).sum();
    let codes = tally(
        m.response
            .topics
            .iter()
            .flat_map(|t| t.partitions.iter().map(|p| p.error_code)),
    );
    println!("  {entries} partition entries, codes {codes:?}");
    assert_not_stalled(&m);
    assert_eq!(entries, 1, "Kafka answers the repeated partition once");
    assert_eq!(codes, BTreeMap::from([(0, 1)]));
    let stored: i64 = ctx
        .db()
        .query_one(
            "SELECT committed_offset FROM kafka.consumer_offsets WHERE group_id = $1",
            &[&group],
        )
        .await?
        .get(0);
    println!("  stored offset {stored}");
    assert_eq!(stored, 11_999, "the last entry for the partition is stored");
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// OffsetFetch v1 of partition 0 of one topic 40,000 times (160 KB): Kafka answers the
/// partition once.
pub async fn test_offset_fetch_of_a_repeated_partition_is_answered_quickly() -> TestResult {
    println!("=== Test: OffsetFetch of one partition repeated 40,000 times ===\n");
    let (ctx, probe) = setup("of").await?;
    let group = ctx.unique_group("net-fan-of").await;
    let mut t = OffsetFetchRequestTopic::default();
    t.name = topic_name(&probe);
    t.partition_indexes = vec![0; 40_000];
    let mut req = OffsetFetchRequest::default();
    req.group_id = GroupId(s(&group));
    req.topics = Some(vec![t]);
    let m = measure(&probe, 1, &req).await?;
    let entries: usize = m.response.topics.iter().map(|t| t.partitions.len()).sum();
    let codes = tally(
        m.response
            .topics
            .iter()
            .flat_map(|t| t.partitions.iter().map(|p| p.error_code)),
    );
    println!("  {entries} partition entries, codes {codes:?}");
    assert_not_stalled(&m);
    assert_eq!(entries, 1, "Kafka answers the repeated partition once");
    assert_eq!(codes, BTreeMap::from([(0, 1)]));
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// An OffsetFetch partition's answer: partition, offset, metadata and error code.
type FetchedOffset = (i32, i64, Option<String>, i16);

/// OffsetFetch v1 of three partitions for a group with 200,000 committed offsets: only the
/// requested partitions are read. Reading all the group's offsets (joined with the topics
/// and sorted) for any named partition held the DB thread some 200 ms per request.
pub async fn test_offset_fetch_reads_only_the_requested_partitions() -> TestResult {
    println!("=== Test: OffsetFetch of 3 partitions of a group with 200,000 offsets ===\n");
    let (ctx, probe) = setup("ofg").await?;
    let group = ctx.unique_group("net-fan-ofg").await;
    let other = short_topic("og", 1).await?;
    ctx.db()
        .execute(
            "INSERT INTO kafka.consumer_offsets
                 (group_id, topic_id, partition_id, committed_offset, metadata)
             SELECT $1, t.id, p, p * 10, 'm' || p
             FROM kafka.topics t, generate_series(0, 199999) AS p
             WHERE t.name = $2",
            &[&group, &probe],
        )
        .await?;
    ctx.db()
        .execute("ANALYZE kafka.consumer_offsets", &[])
        .await?;
    let topic = |name: &str, partitions: Vec<i32>| {
        let mut t = OffsetFetchRequestTopic::default();
        t.name = topic_name(name);
        t.partition_indexes = partitions;
        t
    };
    let mut req = OffsetFetchRequest::default();
    req.group_id = GroupId(s(&group));
    req.topics = Some(vec![
        topic(&probe, vec![123_456, 0, 300_000]),
        topic(&other, vec![0]),
    ]);
    let m = measure(&probe, 1, &req).await?;
    let answers: Vec<(String, Vec<FetchedOffset>)> = m
        .response
        .topics
        .iter()
        .map(|t| {
            let parts = t
                .partitions
                .iter()
                .map(|p| {
                    let metadata = p.metadata.as_ref().map(ToString::to_string);
                    (
                        p.partition_index,
                        p.committed_offset,
                        metadata,
                        p.error_code,
                    )
                })
                .collect();
            (t.name.0.to_string(), parts)
        })
        .collect();
    println!("  answered {answers:?}");
    assert_not_stalled(&m);
    assert_eq!(
        answers,
        vec![
            (
                probe.clone(),
                vec![
                    (123_456, 1_234_560, Some("m123456".to_string()), 0),
                    (0, 0, Some("m0".to_string()), 0),
                    (300_000, -1, Some(String::new()), 0),
                ]
            ),
            (other.clone(), vec![(0, -1, Some(String::new()), 0)]),
        ]
    );
    drop_topics(&ctx, &other).await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// OffsetFetch v7 with require_stable (what the Java consumer sends under read_committed)
/// of two partitions, while an open transaction holds 300,000 pending offsets of another
/// group and 200,000 of this group's other partitions: only the requested partitions'
/// pending offsets are read. Reading the group's pending partitions (with no index that
/// leads with the group, a scan of every group's) held the DB thread for every such fetch.
pub async fn test_require_stable_offset_fetch_reads_only_the_requested_pending_partitions(
) -> TestResult {
    println!("=== Test: require_stable OffsetFetch beside 500,000 pending offsets ===\n");
    let (ctx, probe) = setup("ofs").await?;
    let group = ctx.unique_group("net-fan-ofs").await;
    let other_group = ctx.unique_group("net-fan-ofs-other").await;
    let (txn, pid, epoch) = transactional_producer(&ctx).await?;
    let mut w = Wire::connect().await?;
    assert_eq!(w.add_offsets(&txn, pid, epoch, &group).await?, 0);
    ctx.db()
        .execute(
            "INSERT INTO kafka.txn_pending_offsets
                 (transactional_id, group_id, topic_id, partition_id, pending_offset)
             SELECT $1, g.group_id, t.id, p, p
             FROM kafka.topics t,
                  (VALUES ($2, 300000), ($3, 200000)) AS g(group_id, n),
                  generate_series(0, g.n - 1) AS p
             WHERE t.name = $4 AND (g.group_id = $2 OR p <> 8)",
            &[&txn, &other_group, &group, &probe],
        )
        .await?;
    ctx.db()
        .execute("ANALYZE kafka.txn_pending_offsets", &[])
        .await?;
    let mut t = OffsetFetchRequestTopic::default();
    t.name = topic_name(&probe);
    t.partition_indexes = vec![7, 8];
    let mut req = OffsetFetchRequest::default();
    req.group_id = GroupId(s(&group));
    req.topics = Some(vec![t]);
    req.require_stable = true;
    let m = measure(&probe, 7, &req).await?;
    let answers: Vec<(i32, i64, i16)> = m
        .response
        .topics
        .iter()
        .flat_map(|t| {
            t.partitions
                .iter()
                .map(|p| (p.partition_index, p.committed_offset, p.error_code))
        })
        .collect();
    println!(
        "  answered {answers:?} (top-level {})",
        m.response.error_code
    );
    assert_not_stalled(&m);
    assert_eq!(m.response.error_code, 0);
    assert_eq!(
        answers,
        vec![
            (7, -1, crate::error_codes::UNSTABLE_OFFSET_COMMIT),
            (8, -1, 0)
        ],
        "the pending partition is unstable, the other has no offset"
    );
    assert_eq!(w.end_txn(&txn, pid, epoch, false).await?, 0);
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// DeleteRecords v0 of partition 0 of one topic 15,000 times (180 KB): Kafka truncates the
/// partition once, to its last entry's offset, and answers it once.
pub async fn test_delete_records_of_a_repeated_partition_is_answered_quickly() -> TestResult {
    println!("=== Test: DeleteRecords of one partition repeated 15,000 times ===\n");
    let (ctx, probe) = setup("dr").await?;
    let target = short_topic("dr", 1).await?;
    let mut t = DeleteRecordsTopic::default();
    t.name = topic_name(&target);
    t.partitions = (0..15_000)
        .map(|_| {
            let mut p = DeleteRecordsPartition::default();
            p.offset = -1;
            p
        })
        .collect();
    let mut req = DeleteRecordsRequest::default();
    req.timeout_ms = 30_000;
    req.topics = vec![t];
    let m = measure(&probe, 0, &req).await?;
    let entries: usize = m.response.topics.iter().map(|t| t.partitions.len()).sum();
    let codes = tally(
        m.response
            .topics
            .iter()
            .flat_map(|t| t.partitions.iter().map(|p| p.error_code)),
    );
    println!("  {entries} partition entries, codes {codes:?}");
    assert_not_stalled(&m);
    assert_eq!(entries, 1, "Kafka answers the repeated partition once");
    assert_eq!(codes, BTreeMap::from([(0, 1)]));
    drop_topics(&ctx, &target).await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// CreateTopics v2 (validate_only) of 4,000 distinct new topics (112 KB): each would be
/// created; nothing is.
pub async fn test_create_topics_of_many_names_is_answered_quickly() -> TestResult {
    println!("=== Test: CreateTopics (validate_only) of 4,000 distinct names ===\n");
    let (ctx, probe) = setup("ct").await?;
    let prefix = short_name("ct");
    let mut req = CreateTopicsRequest::default();
    req.timeout_ms = 30_000;
    req.validate_only = true;
    req.topics = numbered(&prefix, 4_000)
        .iter()
        .map(|n| creatable(n, 1, 1))
        .collect();
    let m = measure(&probe, 2, &req).await?;
    let codes = tally(m.response.topics.iter().map(|t| t.error_code));
    println!("  codes {codes:?}");
    assert_eq!(codes, BTreeMap::from([(0, 4_000)]));
    assert_not_stalled(&m);
    assert_eq!(topics_named(&ctx, &prefix).await?, 0);
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// DeleteTopics v1 of 13,000 distinct missing topics (182 KB): each UNKNOWN_TOPIC_OR_PARTITION.
pub async fn test_delete_topics_of_many_missing_names_is_answered_quickly() -> TestResult {
    println!("=== Test: DeleteTopics of 13,000 distinct missing names ===\n");
    let (ctx, probe) = setup("dt").await?;
    let prefix = short_name("dt");
    let mut req = DeleteTopicsRequest::default();
    req.timeout_ms = 30_000;
    req.topic_names = numbered(&prefix, 13_000)
        .iter()
        .map(|n| topic_name(n))
        .collect();
    let m = measure(&probe, 1, &req).await?;
    let codes = tally(m.response.responses.iter().map(|t| t.error_code));
    println!("  codes {codes:?}");
    assert_eq!(codes, BTreeMap::from([(3, 13_000)]));
    assert_not_stalled(&m);
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// CreatePartitions v0 (validate_only) of 9,000 distinct missing topics (198 KB): each
/// UNKNOWN_TOPIC_OR_PARTITION.
pub async fn test_create_partitions_of_many_missing_names_is_answered_quickly() -> TestResult {
    println!("=== Test: CreatePartitions of 9,000 distinct missing names ===\n");
    let (ctx, probe) = setup("cp").await?;
    let prefix = short_name("cp");
    let mut req = CreatePartitionsRequest::default();
    req.timeout_ms = 30_000;
    req.validate_only = true;
    req.topics = numbered(&prefix, 9_000)
        .iter()
        .map(|n| {
            let mut t = CreatePartitionsTopic::default();
            t.name = topic_name(n);
            t.count = 2;
            t
        })
        .collect();
    let m = measure(&probe, 0, &req).await?;
    let codes = tally(m.response.results.iter().map(|t| t.error_code));
    println!("  codes {codes:?}");
    assert_eq!(codes, BTreeMap::from([(3, 9_000)]));
    assert_not_stalled(&m);
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// DescribeConfigs v1 of 6,000 distinct existing topics (about 100 KB): every topic's
/// retention is read in one statement; one statement per topic held the DB thread for each.
pub async fn test_describe_configs_of_many_topics_is_answered_quickly() -> TestResult {
    println!("=== Test: DescribeConfigs of 6,000 distinct existing topics ===\n");
    let (ctx, probe) = setup("dcm").await?;
    let prefix = short_name("dm");
    let names = numbered(&prefix, 6_000);
    let created = create_topics_raw(names.iter().map(|n| creatable(n, 1, 1)).collect()).await?;
    assert_eq!(
        tally(created.iter().map(|t| t.error_code)),
        BTreeMap::from([(0, 6_000)])
    );
    let mut req = DescribeConfigsRequest::default();
    req.resources = names
        .iter()
        .map(|name| {
            let mut r = DescribeConfigsResource::default();
            r.resource_type = 2;
            r.resource_name = s(name);
            r.configuration_keys = Some(vec![s("retention.ms")]);
            r
        })
        .collect();
    let m = measure(&probe, 1, &req).await?;
    let codes = tally(m.response.results.iter().map(|r| r.error_code));
    println!("  {} results, codes {codes:?}", m.response.results.len());
    drop_topics(&ctx, &prefix).await?;
    assert_not_stalled(&m);
    assert_eq!(codes, BTreeMap::from([(0, 6_000)]));
    assert!(m.response.results.iter().all(|r| r.configs.len() == 1));
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// DescribeConfigs v1 of one existing topic 7,000 times (196 KB): Kafka answers every
/// entry.
pub async fn test_describe_configs_of_a_repeated_topic_is_answered_quickly() -> TestResult {
    println!("=== Test: DescribeConfigs of one topic repeated 7,000 times ===\n");
    let (ctx, probe) = setup("dc").await?;
    let target = short_topic("dc", 1).await?;
    let mut req = DescribeConfigsRequest::default();
    req.resources = (0..7_000)
        .map(|_| {
            let mut r = DescribeConfigsResource::default();
            r.resource_type = 2;
            r.resource_name = s(&target);
            r.configuration_keys = Some(vec![s("retention.ms")]);
            r
        })
        .collect();
    let m = measure(&probe, 1, &req).await?;
    let codes = tally(m.response.results.iter().map(|r| r.error_code));
    println!("  {} results, codes {codes:?}", m.response.results.len());
    assert_not_stalled(&m);
    assert_eq!(codes, BTreeMap::from([(0, 7_000)]));
    drop_topics(&ctx, &target).await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// IncrementalAlterConfigs v0 of one existing topic 5,000 times (190 KB): Kafka refuses
/// every entry of a repeated resource INVALID_REQUEST and alters nothing.
pub async fn test_incremental_alter_configs_of_a_repeated_topic_is_answered_quickly() -> TestResult
{
    println!("=== Test: IncrementalAlterConfigs of one topic repeated 5,000 times ===\n");
    let (ctx, probe) = setup("ia").await?;
    let target = short_topic("ia", 1).await?;
    let mut req = IncrementalAlterConfigsRequest::default();
    req.resources = (0..5_000)
        .map(|i| {
            let mut c = AlterableConfig::default();
            c.name = s("retention.ms");
            c.config_operation = 0;
            c.value = Some(s(&format!("{}", 3_600_000 + i)));
            let mut r = AlterConfigsResource::default();
            r.resource_type = 2;
            r.resource_name = s(&target);
            r.configs = vec![c];
            r
        })
        .collect();
    let m = measure(&probe, 0, &req).await?;
    let codes = tally(m.response.responses.iter().map(|r| r.error_code));
    println!("  {} results, codes {codes:?}", m.response.responses.len());
    assert_not_stalled(&m);
    assert_eq!(codes, BTreeMap::from([(42, 5_000)]));
    let retention: Option<i64> = ctx
        .db()
        .query_one(
            "SELECT retention_ms FROM kafka.topics WHERE name = $1",
            &[&target],
        )
        .await?
        .get(0);
    assert_eq!(retention, None, "nothing is altered");
    drop_topics(&ctx, &target).await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// A transactional producer's id and epoch for a fresh transactional id. Its transaction
/// timeout (300 s) outlasts every test that uses it: a test that runs past it would see its
/// own transaction aborted and its final EndTxn answered INVALID_PRODUCER_EPOCH.
async fn transactional_producer(ctx: &TestContext) -> DynResult<(String, i64, i16)> {
    let txn = format!("{}-txn", ctx.unique_group("net-fan").await);
    let mut w = Wire::connect().await?;
    let (code, pid, epoch) = w.init_producer_id(Some(&txn), 300_000).await?;
    assert_eq!(code, 0);
    Ok((txn, pid, epoch))
}

/// AddPartitionsToTxn v1 naming partition 0 of one short-named topic in 10,000 topic
/// entries (150 KB): Kafka answers every entry; the partition joins the transaction once.
pub async fn test_add_partitions_to_txn_of_a_repeated_topic_is_answered_quickly() -> TestResult {
    println!("=== Test: AddPartitionsToTxn of one topic repeated 10,000 times ===\n");
    let (ctx, probe) = setup("ap").await?;
    let (txn, pid, epoch) = transactional_producer(&ctx).await?;
    let name = short_topic("fa", 1).await?;
    let mut req = AddPartitionsToTxnRequest::default();
    req.v3_and_below_transactional_id = TransactionalId(s(&txn));
    req.v3_and_below_producer_id = ProducerId(pid);
    req.v3_and_below_producer_epoch = epoch;
    req.v3_and_below_topics = (0..10_000)
        .map(|_| {
            let mut t = AddPartitionsToTxnTopic::default();
            t.name = topic_name(&name);
            t.partitions = vec![0];
            t
        })
        .collect();
    let m = measure(&probe, 1, &req).await?;
    let topics = m.response.results_by_topic_v3_and_below.len();
    let codes = tally(
        m.response
            .results_by_topic_v3_and_below
            .iter()
            .flat_map(|t| {
                t.results_by_partition
                    .iter()
                    .map(|p| p.partition_error_code)
            }),
    );
    println!("  {topics} topic entries, codes {codes:?}");
    assert_not_stalled(&m);
    assert_eq!(topics, 10_000, "Kafka answers every entry");
    assert_eq!(codes, BTreeMap::from([(0, 10_000)]));
    let added: i64 = ctx
        .db()
        .query_one(
            "SELECT count(*) FROM kafka.txn_partitions WHERE transactional_id = $1",
            &[&txn],
        )
        .await?
        .get(0);
    assert_eq!(added, 1);
    let mut w = Wire::connect().await?;
    assert_eq!(w.end_txn(&txn, pid, epoch, false).await?, 0);
    drop_topics(&ctx, &name).await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// TxnOffsetCommit v1 of partition 0 of one topic 12,000 times (168 KB): Kafka stores the
/// last entry's offset for the partition and answers it once.
pub async fn test_txn_offset_commit_of_a_repeated_partition_is_answered_quickly() -> TestResult {
    println!("=== Test: TxnOffsetCommit of one partition repeated 12,000 times ===\n");
    let (ctx, probe) = setup("to").await?;
    let group = ctx.unique_group("net-fan-to").await;
    let (txn, pid, epoch) = transactional_producer(&ctx).await?;
    let mut w = Wire::connect().await?;
    assert_eq!(w.add_offsets(&txn, pid, epoch, &group).await?, 0);
    let mut t = TxnOffsetCommitRequestTopic::default();
    t.name = topic_name(&probe);
    t.partitions = (0..12_000)
        .map(|i| {
            let mut p = TxnOffsetCommitRequestPartition::default();
            p.committed_offset = i;
            p
        })
        .collect();
    let mut req = TxnOffsetCommitRequest::default();
    req.transactional_id = TransactionalId(s(&txn));
    req.group_id = GroupId(s(&group));
    req.producer_id = ProducerId(pid);
    req.producer_epoch = epoch;
    req.generation_id = -1;
    req.topics = vec![t];
    let m = measure(&probe, 1, &req).await?;
    let entries: usize = m.response.topics.iter().map(|t| t.partitions.len()).sum();
    let codes = tally(
        m.response
            .topics
            .iter()
            .flat_map(|t| t.partitions.iter().map(|p| p.error_code)),
    );
    println!("  {entries} partition entries, codes {codes:?}");
    assert_not_stalled(&m);
    assert_eq!(entries, 1, "Kafka answers the repeated partition once");
    assert_eq!(codes, BTreeMap::from([(0, 1)]));
    let pending: i64 = ctx
        .db()
        .query_one(
            "SELECT pending_offset FROM kafka.txn_pending_offsets WHERE group_id = $1",
            &[&group],
        )
        .await?
        .get(0);
    assert_eq!(
        pending, 11_999,
        "the last entry for the partition is stored"
    );
    assert_eq!(w.end_txn(&txn, pid, epoch, false).await?, 0);
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}
/// Offsets left behind by a few groups that hold many rows (as failed runs leave them):
/// 3 groups of 200,000 committed offsets each on a topic of their own, with the table
/// ANALYZEd so the planner knows. A semi-join of the asked groups against such a table was
/// planned from the average rows per group and hashed every row (115 ms for 13,000 unknown
/// groups); each asked group must be an index probe whatever the table holds. Returns the
/// topic, whose deletion removes the rows.
async fn seed_offset_heavy_groups(ctx: &TestContext, tag: &str) -> DynResult<String> {
    let topic = ctx.unique_topic(&format!("net-fan-heavy-{tag}")).await;
    let group = ctx.unique_group(&format!("heavy-{tag}")).await;
    let db = ctx.db();
    db.execute(
        "INSERT INTO kafka.topics (name, partitions) VALUES ($1, 1)",
        &[&topic],
    )
    .await?;
    db.execute(
        "INSERT INTO kafka.consumer_offsets (group_id, topic_id, partition_id, committed_offset)
         SELECT $1 || '-' || g, t.id, p, 0
         FROM kafka.topics t, generate_series(1, 3) g, generate_series(0, 199999) p
         WHERE t.name = $2",
        &[&group, &topic],
    )
    .await?;
    db.execute("ANALYZE kafka.consumer_offsets", &[]).await?;
    Ok(topic)
}

/// Remove what [`seed_offset_heavy_groups`] stored (its offsets go with the topic).
async fn unseed_offset_heavy_groups(ctx: &TestContext, topic: &str) -> DynResult<()> {
    ctx.db()
        .execute("DELETE FROM kafka.topics WHERE name = $1", &[&topic])
        .await?;
    ctx.db()
        .execute("ANALYZE kafka.consumer_offsets", &[])
        .await?;
    Ok(())
}

/// What the lookup a group request of `groups` cannot avoid costs the database: the
/// statement `groups_with_offsets` (`storage/postgres/offsets.rs`) runs, one index probe
/// per distinct group and table with sequential scans off, run from the test's own session
/// and timed. Work on this machine under its present load, measured in the same run as the
/// request.
async fn group_lookup_cost(ctx: &TestContext, groups: &[String]) -> DynResult<Duration> {
    let groups = groups.to_vec();
    ctx.db()
        .batch_execute("BEGIN; SET LOCAL enable_seqscan = off")
        .await?;
    let started = Instant::now();
    let found = ctx
        .db()
        .query(
            "SELECT g.group_id
             FROM (SELECT DISTINCT u.group_id FROM unnest($1::text[]) AS u(group_id)) g
             WHERE EXISTS (SELECT 1 FROM kafka.consumer_offsets c
                           WHERE c.group_id = g.group_id OFFSET 0)
                OR EXISTS (SELECT 1 FROM kafka.txn_pending_offsets p
                           WHERE p.group_id = g.group_id OFFSET 0)",
            &[&groups],
        )
        .await;
    let took = started.elapsed();
    ctx.db().batch_execute("ROLLBACK").await?;
    assert!(found?.is_empty(), "the control's groups are unknown");
    Ok(took)
}

/// What a request naming many groups may hold the DB thread for, as a multiple of
/// [`group_lookup_cost`]: the lookup itself, the request's other statements and its
/// answer. A semi-join that hashed every offset row took 115 ms where the probes take
/// 35 ms, and one round trip per group far longer.
const GROUP_LOOKUP_ALLOWANCE: u32 = 2;

/// Send `request` (naming `groups`) at `version`, up to [`ATTEMPTS`] times, each time
/// bounded by [`stall_bound`] with [`GROUP_LOOKUP_ALLOWANCE`] times the
/// [`group_lookup_cost`] of its groups, measured right before: a bound relative to a
/// control of the same run rather than [`STALL_FLOOR`] alone, which the request's
/// unavoidable lookup comes close to on a four-core machine (43 to 52 ms).
async fn measure_group_request<R: Request>(
    ctx: &TestContext,
    probe: &str,
    version: i16,
    groups: &[String],
    request: &R,
) -> DynResult<Measured<R::Response>> {
    let mut wire = Wire::connect().await?;
    let mut best = None;
    for attempt in 0..ATTEMPTS {
        let control = group_lookup_cost(ctx, groups).await?;
        println!("  the lookup of {} groups takes {control:?}", groups.len());
        let bound = stall_bound(probe, control * GROUP_LOOKUP_ALLOWANCE).await?;
        if keep_best(
            &mut best,
            measure_once(&mut wire, probe, version, request, attempt, bound).await?,
        ) {
            break;
        }
    }
    Ok(best.expect("at least one attempt"))
}

/// DeleteGroups v0 of 13,000 distinct unknown groups (182 KB): each GROUP_ID_NOT_FOUND.
pub async fn test_delete_groups_of_many_groups_is_answered_quickly() -> TestResult {
    println!("=== Test: DeleteGroups of 13,000 distinct unknown groups ===\n");
    let (ctx, probe) = setup("dg").await?;
    let prefix = short_name("dg");
    let groups = numbered(&prefix, 13_000);
    let mut req = DeleteGroupsRequest::default();
    req.groups_names = groups.iter().map(|g| GroupId(s(g))).collect();
    let heavy = seed_offset_heavy_groups(&ctx, "dg").await?;
    let m = measure_group_request(&ctx, &probe, 0, &groups, &req)
        .await
        .map_err(|e| e.to_string());
    // Remove the 600,000 rows before any assertion can leave them behind.
    unseed_offset_heavy_groups(&ctx, &heavy).await?;
    let m = m?;
    let codes = tally(m.response.results.iter().map(|r| r.error_code));
    println!("  codes {codes:?}");
    assert_not_stalled(&m);
    assert_eq!(codes, BTreeMap::from([(69, 13_000)]));
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// DescribeGroups v0 of 13,000 distinct unknown groups (182 KB): each Dead, no error.
pub async fn test_describe_groups_of_many_groups_is_answered_quickly() -> TestResult {
    println!("=== Test: DescribeGroups of 13,000 distinct unknown groups ===\n");
    let (ctx, probe) = setup("dsg").await?;
    let prefix = short_name("ds");
    let groups = numbered(&prefix, 13_000);
    let mut req = DescribeGroupsRequest::default();
    req.groups = groups.iter().map(|g| GroupId(s(g))).collect();
    let heavy = seed_offset_heavy_groups(&ctx, "dsg").await?;
    let m = measure_group_request(&ctx, &probe, 0, &groups, &req)
        .await
        .map_err(|e| e.to_string());
    // Remove the 600,000 rows before any assertion can leave them behind.
    unseed_offset_heavy_groups(&ctx, &heavy).await?;
    let m = m?;
    let codes = tally(m.response.groups.iter().map(|g| g.error_code));
    let states = m
        .response
        .groups
        .iter()
        .map(|g| g.group_state.to_string())
        .collect::<std::collections::BTreeSet<_>>();
    println!("  codes {codes:?}, states {states:?}");
    assert_not_stalled(&m);
    assert_eq!(codes, BTreeMap::from([(0, 13_000)]));
    assert_eq!(
        states,
        std::collections::BTreeSet::from(["Dead".to_string()])
    );
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// Fetch v4 of partition 0 of one topic 10,000 times (160 KB), the partition holding one
/// record: Kafka reads the partition once and answers it once.
pub async fn test_fetch_of_a_repeated_partition_is_answered_quickly() -> TestResult {
    println!("=== Test: Fetch of one partition repeated 10,000 times ===\n");
    let (ctx, probe) = setup("fe").await?;
    let target = short_topic("fe", 1).await?;
    let mut w = Wire::connect().await?;
    let value = plain_batch(&[Bytes::from_static(b"r")], Compression::None);
    assert_eq!(w.produce(&target, 0, value, None).await?.0, 0);
    let mut t = FetchTopic::default();
    t.topic = topic_name(&target);
    t.partitions = (0..10_000)
        .map(|_| {
            let mut p = FetchPartition::default();
            p.partition_max_bytes = 1_048_576;
            p
        })
        .collect();
    let mut req = FetchRequest::default();
    req.replica_id = BrokerId(-1);
    req.max_wait_ms = 0;
    req.min_bytes = 1;
    req.max_bytes = 52_428_800;
    req.topics = vec![t];
    let m = measure(&probe, 4, &req).await?;
    let entries: usize = m
        .response
        .responses
        .iter()
        .map(|t| t.partitions.len())
        .sum();
    let with_records = m
        .response
        .responses
        .iter()
        .flat_map(|t| t.partitions.iter())
        .filter(|p| p.records.as_ref().is_some_and(|r| !r.is_empty()))
        .count();
    let codes = tally(
        m.response
            .responses
            .iter()
            .flat_map(|t| t.partitions.iter().map(|p| p.error_code)),
    );
    println!("  {entries} partition entries ({with_records} with records), codes {codes:?}");
    assert_not_stalled(&m);
    assert_eq!(
        (entries, with_records),
        (1, 1),
        "Kafka answers the partition once"
    );
    assert_eq!(codes, BTreeMap::from([(0, 1)]));
    drop_topics(&ctx, &target).await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// A Fetch v4 of partition 0 of `topic` named `entries` times from `fetch_offset`.
fn repeated_fetch(
    topic: &str,
    entries: usize,
    fetch_offset: i64,
    max_wait_ms: i32,
) -> FetchRequest {
    let mut t = FetchTopic::default();
    t.topic = topic_name(topic);
    t.partitions = (0..entries)
        .map(|_| {
            let mut p = FetchPartition::default();
            p.fetch_offset = fetch_offset;
            p.partition_max_bytes = 1_048_576;
            p
        })
        .collect();
    let mut req = FetchRequest::default();
    req.replica_id = BrokerId(-1);
    req.max_wait_ms = max_wait_ms;
    req.min_bytes = 1;
    req.max_bytes = 52_428_800;
    req.topics = vec![t];
    req
}

/// Long polls are registered on the network thread. One long poll naming a partition 60,000
/// times (a 960 KB request, decoded inline) waits on it while a second such long poll, with a
/// 1 ms wait, registers and unregisters: Kafka watches each partition of a Fetch once, and so
/// does the registry, so the second is answered in milliseconds. Unregistering each of its
/// 60,000 entries by scanning a list holding the first's 60,000 takes seconds on a network I/O
/// thread, under the registry's write lock every long poll and Produce notification waits
/// for. The first long poll is then woken by a produce and answers the partition once.
pub async fn test_long_poll_of_a_repeated_partition_is_answered_quickly() -> TestResult {
    const ENTRIES: usize = 60_000;
    const BOUND: Duration = Duration::from_millis(500);
    println!("=== Test: Long polls of one partition repeated {ENTRIES} times ===\n");
    let (ctx, probe) = setup("lp").await?;
    let target = short_topic("lp", 1).await?;
    let mut w = Wire::connect().await?;
    let (code, end, _) = w.list_offsets(&target, 0, -1, 0).await?;
    assert_eq!((code, end), (0, 1), "the partition holds one record");

    println!("Step 1: a long poll of the partition {ENTRIES} times, waiting 60 s...");
    let waiting = repeated_fetch(&target, ENTRIES, end, 60_000);
    let mut held = TcpStream::connect(crate::common::broker_addr()).await?;
    held.write_all(&request_frame(4, 7, &waiting)).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;

    println!("Step 2: a second such long poll, waiting 1 ms...");
    let quick = repeated_fetch(&target, ENTRIES, end, 1);
    let m = measure(&probe, 4, &quick).await?;
    let entries: Vec<(i32, i16)> = m
        .response
        .responses
        .iter()
        .flat_map(|t| {
            t.partitions
                .iter()
                .map(|p| (p.partition_index, p.error_code))
        })
        .collect();
    println!("  answered after {:?} with {entries:?}", m.took);
    assert_eq!(entries, vec![(0, 0)], "Kafka answers the partition once");
    assert!(
        m.took < BOUND,
        "a 1 ms long poll took {:?} (best of {} attempts)",
        m.took,
        m.attempt + 1
    );
    assert_not_stalled(&m);

    println!("Step 3: a produce wakes the first long poll...");
    let value = plain_batch(&[Bytes::from_static(b"wake")], Compression::None);
    assert_eq!(w.produce(&target, 0, value, None).await?.0, 0);
    let answer = read_frame_within(&mut held, Duration::from_secs(10))
        .await?
        .ok_or("connection closed instead of an answer")?;
    let (correlation, response) = decode_response::<FetchRequest>(4, &answer)?;
    assert_eq!(correlation, 7);
    let partitions: Vec<_> = response
        .responses
        .iter()
        .flat_map(|t| t.partitions.iter())
        .collect();
    assert_eq!(partitions.len(), 1, "Kafka answers the partition once");
    assert!(partitions[0]
        .records
        .as_ref()
        .is_some_and(|r| !r.is_empty()));
    println!("✅ the first long poll returned the record\n");

    drop_topics(&ctx, &target).await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// Partitions of the topic [`test_fetch_of_many_partitions_is_answered_quickly`] and
/// [`test_list_offsets_of_many_partitions_is_answered_quickly`] read.
const DISTINCT_PARTITIONS: i32 = 1_000;

/// A topic of [`DISTINCT_PARTITIONS`] partitions whose bounds differ: partition 0 holds one
/// record; partition 7 three, the first two deleted (log start 2); partition 9 two records
/// and a third left pending by an open transaction (last stable offset 2). Every other
/// partition is empty. Returns the topic and the open transaction, which the caller aborts.
async fn many_partition_topic(
    ctx: &TestContext,
    tag: &str,
) -> DynResult<(String, (String, i64, i16))> {
    use crate::wire::records::batch;
    let topic = short_topic(tag, DISTINCT_PARTITIONS).await?;
    let mut w = Wire::connect().await?;
    let value = |v: &str| plain_batch(&[Bytes::from(v.to_string())], Compression::None);
    for (partition, v) in [(7, "a"), (7, "b"), (7, "c"), (9, "a"), (9, "b")] {
        assert_eq!(w.produce(&topic, partition, value(v), None).await?.0, 0);
    }
    assert_eq!(w.delete_records(&topic, 7, 2).await?, (0, 2));
    let (txn, pid, epoch) = transactional_producer(ctx).await?;
    assert_eq!(
        w.add_partitions(&txn, pid, epoch, &[(&topic, &[9])])
            .await?,
        vec![(topic.clone(), 9, 0)]
    );
    let pending = batch(&["p"], pid, epoch, 0, true, None);
    assert_eq!(w.produce(&topic, 9, pending, Some(&txn)).await?, (0, 2));
    Ok((topic, (txn, pid, epoch)))
}

/// `(high watermark, last stable offset, earliest offset)` of partition `p` of
/// [`many_partition_topic`].
fn many_partition_bounds(p: i32) -> (i64, i64, i64) {
    match p {
        0 => (1, 1, 0),
        7 => (3, 3, 2),
        9 => (3, 2, 0),
        _ => (0, 0, 0),
    }
}

/// A fetched partition: index, error code, `(high watermark, last stable offset, log start)`
/// and the number of records returned.
type FetchedPartition = (i32, i16, (i64, i64, i64), usize);

/// Fetch v11 (no wait) of every partition of [`many_partition_topic`], from its earliest
/// offset, at `isolation_level` (34 KB).
fn many_partition_fetch(topic: &str, isolation_level: i8) -> FetchRequest {
    let mut t = FetchTopic::default();
    t.topic = topic_name(topic);
    t.partitions = (0..DISTINCT_PARTITIONS)
        .map(|partition| {
            let mut p = FetchPartition::default();
            p.partition = partition;
            p.fetch_offset = many_partition_bounds(partition).2;
            p.partition_max_bytes = 1_048_576;
            p.log_start_offset = -1;
            p.current_leader_epoch = -1;
            p.last_fetched_epoch = -1;
            p
        })
        .collect();
    let mut req = FetchRequest::default();
    req.replica_id = BrokerId(-1);
    req.max_wait_ms = 0;
    req.min_bytes = 1;
    req.max_bytes = 52_428_800;
    req.isolation_level = isolation_level;
    req.session_epoch = -1;
    req.topics = vec![t];
    req
}

/// A Fetch of 1,000 distinct partitions of one topic, at both isolation levels: their offset
/// bounds are read together. Reading each partition's bounds in a statement of its own (one
/// index descent per partition of `kafka.messages` for each of the lowest, highest and lowest
/// pending offsets, and a plan started for each) held the DB thread some 0.7 ms per partition
/// (an unauthenticated client can create a topic of 10,000 partitions: 9 s), and one default
/// Java consumer of such a topic raised every other client's latency to its Fetch's.
pub async fn test_fetch_of_many_partitions_is_answered_quickly() -> TestResult {
    println!("=== Test: Fetch of {DISTINCT_PARTITIONS} distinct partitions ===\n");
    let (ctx, probe) = setup("fd").await?;
    let (target, (txn, pid, epoch)) = many_partition_topic(&ctx, "fd").await?;
    for isolation_level in [0, 1] {
        println!("Fetch at isolation level {isolation_level}...");
        let req = many_partition_fetch(&target, isolation_level);
        let m = measure(&probe, 11, &req).await?;
        let answers: Vec<FetchedPartition> = m
            .response
            .responses
            .iter()
            .flat_map(|t| t.partitions.iter())
            .map(|p| {
                let records = p.records.as_ref().map_or(0, |r| {
                    crate::wire::records::batch_headers(r)
                        .iter()
                        .map(|&(_, _, count)| usize::try_from(count).unwrap_or(0))
                        .sum()
                });
                (
                    p.partition_index,
                    p.error_code,
                    (p.high_watermark, p.last_stable_offset, p.log_start_offset),
                    records,
                )
            })
            .collect();
        let expected: Vec<FetchedPartition> = (0..DISTINCT_PARTITIONS)
            .map(|p| {
                let records = match (p, isolation_level) {
                    (0 | 7, _) => 1,
                    (9, 0) => 3,
                    (9, _) => 2,
                    _ => 0,
                };
                (p, 0, many_partition_bounds(p), records)
            })
            .collect();
        println!(
            "  {} entries; partitions 0, 7, 9: {:?} {:?} {:?}",
            answers.len(),
            answers.first(),
            answers.get(7),
            answers.get(9)
        );
        assert_not_stalled(&m);
        assert_eq!(answers, expected, "isolation level {isolation_level}");
    }
    let mut w = Wire::connect().await?;
    assert_eq!(w.end_txn(&txn, pid, epoch, false).await?, 0);
    drop_topics(&ctx, &target).await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}

/// ListOffsets v7 of 1,000 distinct partitions of one topic: the latest offset at both
/// isolation levels and the earliest. As for [`test_fetch_of_many_partitions_is_answered_quickly`]:
/// one statement per partition (and, for read_committed, one planned anew each time) held the
/// DB thread 0.3-1.9 ms per partition.
pub async fn test_list_offsets_of_many_partitions_is_answered_quickly() -> TestResult {
    println!("=== Test: ListOffsets of {DISTINCT_PARTITIONS} distinct partitions ===\n");
    let (ctx, probe) = setup("lod").await?;
    let (target, (txn, pid, epoch)) = many_partition_topic(&ctx, "ld").await?;
    for (timestamp, isolation_level) in [(-1, 0), (-1, 1), (-2, 0)] {
        println!("ListOffsets of timestamp {timestamp} at isolation level {isolation_level}...");
        let mut t = ListOffsetsTopic::default();
        t.name = topic_name(&target);
        t.partitions = (0..DISTINCT_PARTITIONS)
            .map(|partition| {
                let mut p = ListOffsetsPartition::default();
                p.partition_index = partition;
                p.timestamp = timestamp;
                p.current_leader_epoch = -1;
                p
            })
            .collect();
        let mut req = ListOffsetsRequest::default();
        req.replica_id = BrokerId(-1);
        req.isolation_level = isolation_level;
        req.topics = vec![t];
        let m = measure(&probe, 7, &req).await?;
        let answers: Vec<(i32, i16, i64)> = m
            .response
            .topics
            .iter()
            .flat_map(|t| t.partitions.iter())
            .map(|p| (p.partition_index, p.error_code, p.offset))
            .collect();
        let expected: Vec<(i32, i16, i64)> = (0..DISTINCT_PARTITIONS)
            .map(|p| {
                let (hwm, lso, earliest) = many_partition_bounds(p);
                let offset = match (timestamp, isolation_level) {
                    (-2, _) => earliest,
                    (_, 0) => hwm,
                    _ => lso,
                };
                (p, 0, offset)
            })
            .collect();
        println!(
            "  {} entries; partitions 0, 7, 9: {:?} {:?} {:?}",
            answers.len(),
            answers.first(),
            answers.get(7),
            answers.get(9)
        );
        assert_not_stalled(&m);
        assert_eq!(
            answers, expected,
            "timestamp {timestamp}, isolation {isolation_level}"
        );
    }
    let mut w = Wire::connect().await?;
    assert_eq!(w.end_txn(&txn, pid, epoch, false).await?, 0);
    drop_topics(&ctx, &target).await?;
    ctx.cleanup().await?;
    println!("✅ Test PASSED\n");
    Ok(())
}
