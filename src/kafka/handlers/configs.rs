//! Configuration management handlers (DescribeConfigs 32, IncrementalAlterConfigs 44)
//! and log management (DeleteRecords 21).
//!
//! DescribeConfigs reports the configs pg_kafka
//! actually honors (with real values and correct sources); IncrementalAlterConfigs
//! alters only the key it can enforce (`retention.ms`) and rejects a change to any
//! other with INVALID_CONFIG rather than silently accepting; DeleteRecords
//! truncates partitions below an offset and reports the new low watermark.
//!
//! None of the three handlers returns `Err`: their responses have no top-level
//! error code, and the request-level error builders used on `Err`
//! (`build_*_error_response`) can only produce an empty, error-free response. Every
//! failure, storage failures included, is reported on the resource or partition it
//! affects, and the other items in the request are still processed.

use kafka_protocol::messages::delete_records_response::{
    DeleteRecordsPartitionResult, DeleteRecordsResponse, DeleteRecordsTopicResult,
};
use kafka_protocol::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResponse, DescribeConfigsResult,
};
use kafka_protocol::messages::incremental_alter_configs_response::{
    AlterConfigsResourceResponse, IncrementalAlterConfigsResponse,
};
use kafka_protocol::messages::TopicName;
use kafka_protocol::protocol::StrBytes;

use super::helpers::{
    bounded_message, fits_protocol_string, invalid_topic_message, merge_by_partition,
    resolve_topics,
};
use crate::kafka::constants::{
    ERROR_INVALID_CONFIG, ERROR_INVALID_REQUEST, ERROR_INVALID_TOPIC_EXCEPTION, ERROR_NONE,
    ERROR_OFFSET_OUT_OF_RANGE, ERROR_UNKNOWN_SERVER_ERROR, ERROR_UNKNOWN_TOPIC_OR_PARTITION,
};
use crate::kafka::error::{KafkaError, Result};
use crate::kafka::handler_context::HandlerContext;
use crate::kafka::storage::DeletedRecords;
use std::collections::{HashMap, HashSet};

/// Kafka resource type for topics (DescribeConfigs/IncrementalAlterConfigs).
const RESOURCE_TYPE_TOPIC: i8 = 2;
/// The other config resource types Kafka 3.7 knows (`ConfigResource.Type`): BROKER,
/// BROKER_LOGGER and CLIENT_METRICS. Any other id is an unknown type.
const KNOWN_NON_TOPIC_RESOURCE_TYPES: [i8; 3] =
    [4, RESOURCE_TYPE_BROKER_LOGGER, RESOURCE_TYPE_CLIENT_METRICS];
/// BROKER_LOGGER, the resource type Kafka 3.7's broker alters itself (its log levels)
/// without forwarding it to the controller.
const RESOURCE_TYPE_BROKER_LOGGER: i8 = 8;
/// CLIENT_METRICS, whose resources Kafka 3.7's controller validates as it does topics'.
const RESOURCE_TYPE_CLIENT_METRICS: i8 = 16;

/// Kafka `ConfigSource`: dynamic per-topic override.
const CONFIG_SOURCE_DYNAMIC_TOPIC: i8 = 1;
/// Kafka `ConfigSource`: static default.
const CONFIG_SOURCE_DEFAULT: i8 = 5;

/// The message of a request Kafka answers UNKNOWN_SERVER_ERROR as a whole
/// (`Errors.UNKNOWN_SERVER_ERROR.message()`).
const UNKNOWN_SERVER_ERROR_MESSAGE: &str =
    "The server experienced an unexpected error when processing the request.";

/// Kafka `ConfigType` ordinals (subset used here).
const CONFIG_TYPE_LONG: i8 = 5;
const CONFIG_TYPE_LIST: i8 = 7;

/// `AlterConfigOpType` wire values.
const OP_SET: i8 = 0;
const OP_DELETE: i8 = 1;
const OP_APPEND: i8 = 2;
const OP_SUBTRACT: i8 = 3;

/// One reportable topic config: (name, value, source, type).
#[derive(Clone)]
struct TopicConfigEntry {
    name: &'static str,
    value: String,
    source: i8,
    config_type: i8,
}

/// The topic configs pg_kafka genuinely honors, with their effective values.
///
/// `retention.ms` reflects the per-topic override when set (DYNAMIC source),
/// else the global `pg_kafka.message_retention_hours` GUC (DEFAULT source;
/// -1 = infinite, matching Kafka's convention). `cleanup.policy` is always
/// "delete" — pg_kafka has no compaction.
fn effective_topic_configs(
    override_ms: Option<i64>,
    global_retention_hours: i32,
) -> Vec<TopicConfigEntry> {
    let (retention_value, retention_source) = match override_ms {
        Some(ms) if ms >= 0 => (ms.to_string(), CONFIG_SOURCE_DYNAMIC_TOPIC),
        Some(_) => ("-1".to_string(), CONFIG_SOURCE_DYNAMIC_TOPIC),
        None => {
            let value = if global_retention_hours > 0 {
                (i64::from(global_retention_hours) * 60 * 60 * 1000).to_string()
            } else {
                "-1".to_string()
            };
            (value, CONFIG_SOURCE_DEFAULT)
        }
    };

    vec![
        TopicConfigEntry {
            name: "retention.ms",
            value: retention_value,
            source: retention_source,
            config_type: CONFIG_TYPE_LONG,
        },
        TopicConfigEntry {
            name: "cleanup.policy",
            value: "delete".to_string(),
            source: CONFIG_SOURCE_DEFAULT,
            // A list-valued config (Kafka 3.7 reports LIST).
            config_type: CONFIG_TYPE_LIST,
        },
    ]
}

/// Handle DescribeConfigs (API 32).
///
/// TOPIC resources report the configs above (filtered to `configuration_keys`
/// when the request names specific keys); as in Kafka 3.7 (`ConfigHelper`), a name Kafka does
/// not accept gets INVALID_TOPIC_EXCEPTION with `Topic.validate`'s message
/// ([`invalid_topic_message`]) and a valid name of no topic UNKNOWN_TOPIC_OR_PARTITION with the
/// message ""; non-topic resource types get INVALID_REQUEST
/// (pg_kafka has no broker/broker-logger config store). A topic stored under a name Kafka does
/// not accept (created before the name rules were enforced) is still described, as Metadata
/// and Produce still serve it.
///
/// `Topic.validate`'s message quotes the name: for a name of 32,687 bytes or more it is
/// longer than a protocol string (32,767 bytes), which Kafka 3.7 cannot send at any version.
/// It then answers the request as a whole, every resource UNKNOWN_SERVER_ERROR with that
/// error's own message and no configs, and so does pg_kafka.
pub fn handle_describe_configs(
    ctx: &HandlerContext,
    resources: Vec<(i8, String, Option<Vec<String>>)>,
    global_retention_hours: i32,
) -> Result<DescribeConfigsResponse> {
    let mut results = Vec::with_capacity(resources.len());
    // The topics in one lookup, and each topic's configs read once however often the
    // request names it (Kafka answers every entry).
    let topics = resolve_topics(
        ctx.store,
        resources
            .iter()
            .filter(|(resource_type, _, _)| *resource_type == RESOURCE_TYPE_TOPIC)
            .map(|(_, name, _)| name.as_str()),
    );
    // Every named topic's retention override in one statement, so the cost is one lookup
    // however many topics the request names (each named topic costs O(1) after it).
    let retention = match &topics {
        Ok(found) if !found.is_empty() => {
            let ids: Vec<i32> = found.values().map(|&(id, _)| id).collect();
            ctx.store.get_topics_retention_ms(&ids).map_err(|e| {
                warn_if_server_error("describe configs for", "the requested topics", &e);
                (e.to_kafka_error_code(), e.to_string())
            })
        }
        _ => Ok(HashMap::new()),
    };

    // Whether a resource's error message is longer than a protocol string.
    let mut request_failed = false;
    for (resource_type, resource_name, requested_keys) in resources {
        let mut result = DescribeConfigsResult::default()
            .with_resource_type(resource_type)
            .with_resource_name(StrBytes::from_string(resource_name.clone()));

        if resource_type != RESOURCE_TYPE_TOPIC {
            result.error_code = ERROR_INVALID_REQUEST;
            result.error_message = Some(StrBytes::from_static_str(
                "pg_kafka only supports TOPIC resources",
            ));
            results.push(result);
            continue;
        }

        // A storage failure is reported on this resource only (error_code + message);
        // a handler `Err` would reach the client as an empty, error-free response. A topic
        // deleted between the two lookups is unknown.
        let lookup = match &topics {
            Ok(found) => match (found.get(&resource_name), &retention) {
                (Some((topic_id, _)), Ok(retention)) => {
                    Ok(retention.get(topic_id).map(|&override_ms| {
                        effective_topic_configs(override_ms, global_retention_hours)
                    }))
                }
                (Some(_), Err(e)) => Err(e.clone()),
                (None, _) => Ok(None),
            },
            Err(code) => Err((*code, format!("Failed to look up topic '{resource_name}'"))),
        };
        // A name of no topic: refused for the name first, as Kafka validates it before the
        // lookup.
        let lookup = match lookup {
            Ok(None) => match invalid_topic_message(&resource_name) {
                Some(message) => {
                    request_failed |= !fits_protocol_string(&message);
                    Err((ERROR_INVALID_TOPIC_EXCEPTION, message))
                }
                None => Ok(None),
            },
            other => other,
        };
        match lookup {
            Ok(Some(configs)) => {
                let wanted = |name: &str| match &requested_keys {
                    Some(keys) if !keys.is_empty() => keys.iter().any(|k| k == name),
                    _ => true,
                };
                result.configs = configs
                    .into_iter()
                    .filter(|c| wanted(c.name))
                    .map(|c| {
                        DescribeConfigsResourceResult::default()
                            .with_name(StrBytes::from_static_str(c.name))
                            .with_value(Some(StrBytes::from_string(c.value)))
                            .with_read_only(false)
                            .with_config_source(c.source)
                            .with_is_sensitive(false)
                            .with_config_type(c.config_type)
                    })
                    .collect();
                result.error_code = ERROR_NONE;
            }
            Ok(None) => {
                // Kafka 3.7 sets no message: the field's default, "".
                result.error_code = ERROR_UNKNOWN_TOPIC_OR_PARTITION;
                result.error_message = Some(StrBytes::default());
            }
            Err((error_code, message)) => {
                result.error_code = error_code;
                result.error_message = Some(bounded_message(message));
            }
        }
        results.push(result);
    }

    if request_failed {
        for result in &mut results {
            result.error_code = ERROR_UNKNOWN_SERVER_ERROR;
            result.error_message = Some(StrBytes::from_static_str(UNKNOWN_SERVER_ERROR_MESSAGE));
            result.configs.clear();
        }
    }

    Ok(DescribeConfigsResponse::default().with_results(results))
}

/// Kafka 3.7's topic config names (`TopicConfig`), sorted. A SET, APPEND or SUBTRACT of any
/// other name is "Unknown topic config name"; pg_kafka enforces only `retention.ms` of these
/// and refuses to alter the others.
const KAFKA_TOPIC_CONFIGS: [&str; 31] = [
    "cleanup.policy",
    "compression.type",
    "delete.retention.ms",
    "file.delete.delay.ms",
    "flush.messages",
    "flush.ms",
    "follower.replication.throttled.replicas",
    "index.interval.bytes",
    "leader.replication.throttled.replicas",
    "local.retention.bytes",
    "local.retention.ms",
    "max.compaction.lag.ms",
    "max.message.bytes",
    "message.downconversion.enable",
    "message.format.version",
    "message.timestamp.after.max.ms",
    "message.timestamp.before.max.ms",
    "message.timestamp.difference.max.ms",
    "message.timestamp.type",
    "min.cleanable.dirty.ratio",
    "min.compaction.lag.ms",
    "min.insync.replicas",
    "preallocate",
    "remote.storage.enable",
    "retention.bytes",
    "retention.ms",
    "segment.bytes",
    "segment.index.bytes",
    "segment.jitter.ms",
    "segment.ms",
    "unclean.leader.election.enable",
];

/// The topic configs of Kafka 3.7 whose type is LIST: the only ones an APPEND or SUBTRACT
/// may name.
const KAFKA_LIST_TOPIC_CONFIGS: [&str; 3] = [
    "cleanup.policy",
    "follower.replication.throttled.replicas",
    "leader.replication.throttled.replicas",
];

/// The one topic config pg_kafka stores and enforces.
const RETENTION_MS: &str = "retention.ms";

/// Parse and validate a `retention.ms` SET value as Kafka 3.7 does (`ConfigDef.parseType`
/// for a LONG, then the config's `atLeast(-1)` validator), with its messages: the value is
/// trimmed as Java's `String.trim` trims it and read by `Long.parseLong` (an optional sign
/// and digits).
fn parse_retention_ms(raw: &str) -> std::result::Result<i64, String> {
    let ms: i64 = raw.trim_matches(|c: char| c <= ' ').parse().map_err(|_| {
        format!("Invalid value {raw} for configuration {RETENTION_MS}: Not a number of type LONG")
    })?;
    if ms < -1 {
        return Err(format!(
            "Invalid value {ms} for configuration {RETENTION_MS}: Value must be at least -1"
        ));
    }
    Ok(ms)
}

/// Why IncrementalAlterConfigs does not act on a resource.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Refusal {
    /// The resource is answered with this error code and message.
    Resource(i16, String),
    /// Refused INVALID_REQUEST with this message by Kafka 3.7's broker before the request
    /// reaches the controller (`ConfigAdminManager.preprocess`): a resource named twice, a
    /// key named twice, a SET, APPEND or SUBTRACT without a value, an unknown resource type;
    /// and a BROKER_LOGGER resource, which Kafka's broker answers itself and pg_kafka refuses.
    /// Such a resource keeps its answer when the controller's part of the request fails as
    /// a whole. A message longer than a protocol string fails the broker's response itself:
    /// every resource is answered UNKNOWN_SERVER_ERROR with a null message.
    Preprocess(String),
    /// Kafka 3.7 fails the request as a whole: every resource is answered
    /// UNKNOWN_SERVER_ERROR with a null message and nothing is applied.
    Request,
}

impl Refusal {
    fn invalid_config(message: String) -> Self {
        Self::Resource(ERROR_INVALID_CONFIG, message)
    }

    fn invalid_request(message: impl Into<String>) -> Self {
        Self::Resource(ERROR_INVALID_REQUEST, message.into())
    }
}

/// Handle IncrementalAlterConfigs (API 44).
///
/// Supports SET/DELETE of `retention.ms` on TOPIC resources (persisted to
/// `kafka.topics.retention_ms`, enforced by the retention sweep). A SET, APPEND or SUBTRACT
/// of any other config Kafka has is rejected per-resource with INVALID_CONFIG — accepting a
/// config we do not enforce would be a silent lie to admin tooling; a DELETE of one is
/// accepted, since it has no override to remove. Every resource is validated
/// ([`plan_alterations`]) before any is applied, so a resource is applied all-or-nothing;
/// `validate_only` runs the same checks without applying.
///
/// As Kafka 3.7 does, the request fails as a whole, every resource answered
/// UNKNOWN_SERVER_ERROR with a null message, when a resource names an operation that is
/// none of SET, DELETE, APPEND and SUBTRACT, or when a resource's error message would be
/// longer than a protocol string (32,767 bytes; the messages quote the client's topic name,
/// config names and values). Kafka cannot encode such a response at any version. Kafka has
/// two such failures. When the message is one its broker answers before forwarding the rest
/// to the controller ([`Refusal::Preprocess`]), the broker's response cannot be encoded and
/// every resource is failed. Otherwise the controller's part fails: the resources the broker
/// answered itself ([`Refusal::Preprocess`]) keep their answers and the rest are failed.
/// Nothing of a failed request is applied (Kafka applies the resources it accepted and
/// still reports them failed).
pub fn handle_incremental_alter_configs(
    ctx: &HandlerContext,
    resources: crate::kafka::messages::AlterConfigsResources,
    validate_only: bool,
) -> Result<IncrementalAlterConfigsResponse> {
    // Kafka 3.7 refuses every entry of a resource named more than once, without acting
    // on any of them.
    let mut named: HashMap<(i8, &str), usize> = HashMap::new();
    for (resource_type, resource_name, _) in &resources {
        *named.entry((*resource_type, resource_name)).or_default() += 1;
    }
    let repeated: HashSet<(i8, String)> = named
        .into_iter()
        .filter(|&(_, n)| n > 1)
        .map(|((resource_type, name), _)| (resource_type, name.to_string()))
        .collect();
    let topics = resolve_topics(
        ctx.store,
        resources
            .iter()
            .filter(|(resource_type, _, _)| *resource_type == RESOURCE_TYPE_TOPIC)
            .map(|(_, name, _)| name.as_str()),
    );
    // Validate every resource before any is applied: a request that fails as a whole
    // applies nothing.
    let planned: Vec<std::result::Result<Option<PlannedChange>, Refusal>> = resources
        .iter()
        .map(|(resource_type, resource_name, configs)| {
            if repeated.contains(&(*resource_type, resource_name.clone())) {
                return Err(Refusal::Preprocess(
                    "Each resource must appear at most once.".to_string(),
                ));
            }
            let resource = Resource {
                kind: *resource_type,
                name: resource_name,
                topic: topics
                    .as_ref()
                    .map(|found| found.get(resource_name).map(|&(id, _)| id))
                    .map_err(|&code| code),
            };
            plan_alterations(resource, configs)
        })
        .collect();
    // The broker's own response cannot be encoded: every resource fails.
    let broker_failed = planned.iter().any(
        |plan| matches!(plan, Err(Refusal::Preprocess(message)) if !fits_protocol_string(message)),
    );
    // The controller's part fails: the broker's own answers are kept.
    let request_failed = broker_failed
        || planned.iter().any(|plan| match plan {
            Err(Refusal::Request) => true,
            Err(Refusal::Resource(_, message)) => !fits_protocol_string(message),
            Err(Refusal::Preprocess(_)) | Ok(_) => false,
        });

    let responses = resources
        .into_iter()
        .zip(planned)
        .map(|((resource_type, resource_name, _), plan)| {
            let mut resp = AlterConfigsResourceResponse::default()
                .with_resource_type(resource_type)
                .with_resource_name(StrBytes::from_string(resource_name.clone()));
            if request_failed {
                // A resource the broker answered itself keeps its answer, unless the
                // broker's response is what failed.
                match plan {
                    Err(Refusal::Preprocess(message)) if !broker_failed => {
                        resp.error_code = ERROR_INVALID_REQUEST;
                        resp.error_message = Some(StrBytes::from_string(message));
                    }
                    _ => {
                        resp.error_code = ERROR_UNKNOWN_SERVER_ERROR;
                        resp.error_message = None;
                    }
                }
                return resp;
            }
            let outcome = plan.and_then(|change| match (validate_only, change) {
                (false, Some(change)) => ctx
                    .store
                    .set_topic_retention_ms(change.topic_id, change.retention_ms)
                    .map_err(|e| {
                        warn_if_server_error("alter configs for", &resource_name, &e);
                        Refusal::Resource(e.to_kafka_error_code(), e.to_string())
                    }),
                _ => Ok(()),
            });
            match outcome {
                Ok(()) => {
                    // Kafka 3.7 sends a null message (the generated default is "").
                    resp.error_code = ERROR_NONE;
                    resp.error_message = None;
                }
                Err(Refusal::Resource(error_code, message)) => {
                    resp.error_code = error_code;
                    resp.error_message = Some(bounded_message(message));
                }
                Err(Refusal::Preprocess(message)) => {
                    resp.error_code = ERROR_INVALID_REQUEST;
                    resp.error_message = Some(bounded_message(message));
                }
                // Unreachable: a request failure was answered above.
                Err(Refusal::Request) => resp.error_code = ERROR_UNKNOWN_SERVER_ERROR,
            }
            resp
        })
        .collect();

    Ok(IncrementalAlterConfigsResponse::default().with_responses(responses))
}

/// What an accepted resource changes: its topic's `retention.ms` override (`None` removes
/// it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PlannedChange {
    topic_id: i32,
    retention_ms: Option<i64>,
}

/// Validate one resource's alterations, without applying them: the change to apply (`None`
/// when the resource is accepted and changes nothing), or why it is refused.
///
/// The checks run in the order Kafka 3.7 runs them in KRaft mode (checked against a 3.7.0
/// broker; `ConfigAdminManager.preprocess`, then the controller's
/// `ConfigurationControlManager.incrementalAlterConfigResource` and
/// `ControllerConfigurationValidator`), with its messages:
///
/// 1. a key named twice, then a SET, APPEND or SUBTRACT without a value: INVALID_REQUEST
///    ([`malformed_alterations`]);
/// 2. a resource type Kafka does not know (not TOPIC, BROKER, BROKER_LOGGER or
///    CLIENT_METRICS): INVALID_REQUEST "Unknown resource type <id>"; then a resource that is
///    not a TOPIC: INVALID_REQUEST (pg_kafka has no other config store; a BROKER_LOGGER
///    resource as Kafka's broker answers it, [`Refusal::Preprocess`]), except that a
///    CLIENT_METRICS resource with an operation that is none of the four fails the whole
///    request, as a topic's does;
/// 3. an operation that is none of the four: the whole request fails ([`Refusal::Request`]);
/// 4. an APPEND or SUBTRACT to a key that is not a LIST config: INVALID_CONFIG;
/// 5. the topic name: the empty name INVALID_REQUEST "Default topic resources are not
///    allowed.", a name `Topic.validate` refuses INVALID_TOPIC_EXCEPTION. A topic stored
///    under such a name (created before the name rules were enforced) can still be altered;
/// 6. a SET, APPEND or SUBTRACT of a name that is not a topic config (the first in sort
///    order, as the broker reported it), then a `retention.ms` value that is not a number
///    of at least -1: INVALID_CONFIG;
/// 7. a topic that does not exist: UNKNOWN_TOPIC_OR_PARTITION;
/// 8. pg_kafka's own refusal: a SET, APPEND or SUBTRACT of a config Kafka has and pg_kafka
///    does not enforce, INVALID_CONFIG (Kafka validates the value and stores it).
///
/// A DELETE of any key but `retention.ms` changes nothing and is accepted, as Kafka accepts
/// the DELETE of a key that has no override.
fn plan_alterations(
    resource: Resource<'_>,
    configs: &[(String, i8, Option<String>)],
) -> std::result::Result<Option<PlannedChange>, Refusal> {
    let Resource { kind, name, topic } = resource;
    if let Some(message) = malformed_alterations(configs) {
        return Err(Refusal::Preprocess(message));
    }
    if kind != RESOURCE_TYPE_TOPIC && !KNOWN_NON_TOPIC_RESOURCE_TYPES.contains(&kind) {
        return Err(Refusal::Preprocess(format!("Unknown resource type {kind}")));
    }
    let unknown_operation = || {
        configs
            .iter()
            .any(|(_, op, _)| !(OP_SET..=OP_SUBTRACT).contains(op))
    };
    // Kafka's controller fails the request for a CLIENT_METRICS resource's operation as for
    // a topic's (a BROKER resource's it refuses on that resource alone).
    if kind == RESOURCE_TYPE_CLIENT_METRICS && unknown_operation() {
        return Err(Refusal::Request);
    }
    if kind != RESOURCE_TYPE_TOPIC {
        let message = "pg_kafka only supports TOPIC resources".to_string();
        // Kafka's broker answers a BROKER_LOGGER resource itself; the others reach the
        // controller.
        return Err(if kind == RESOURCE_TYPE_BROKER_LOGGER {
            Refusal::Preprocess(message)
        } else {
            Refusal::invalid_request(message)
        });
    }
    if unknown_operation() {
        return Err(Refusal::Request);
    }
    if let Some((key, op, _)) = configs.iter().find(|(key, op, _)| {
        matches!(*op, OP_APPEND | OP_SUBTRACT) && !KAFKA_LIST_TOPIC_CONFIGS.contains(&key.as_str())
    }) {
        let op = if *op == OP_APPEND {
            "APPEND"
        } else {
            "SUBTRACT"
        };
        return Err(Refusal::invalid_config(format!(
            "Can't {op} to key {key} because its type is not LIST."
        )));
    }
    if matches!(topic, Ok(None)) {
        if name.is_empty() {
            return Err(Refusal::invalid_request(
                "Default topic resources are not allowed.",
            ));
        }
        if let Some(message) = invalid_topic_message(name) {
            return Err(Refusal::Resource(ERROR_INVALID_TOPIC_EXCEPTION, message));
        }
    }
    // A DELETE takes the key out of the configs Kafka validates, whatever its name.
    let altered = || configs.iter().filter(|(_, op, _)| *op != OP_DELETE);
    if let Some(unknown) = altered()
        .map(|(key, _, _)| key.as_str())
        .filter(|key| !KAFKA_TOPIC_CONFIGS.contains(key))
        .min()
    {
        return Err(Refusal::invalid_config(format!(
            "Unknown topic config name: {unknown}"
        )));
    }
    // A resource names each key at most once, so it has at most one `retention.ms` change.
    let mut retention_ms = None;
    for (key, op, value) in configs {
        if key != RETENTION_MS {
            continue;
        }
        retention_ms = Some(match (*op, value) {
            (OP_SET, Some(value)) => {
                Some(parse_retention_ms(value).map_err(Refusal::invalid_config)?)
            }
            _ => None,
        });
    }
    let topic_id = topic
        .map_err(|code| Refusal::Resource(code, "Failed to look up the topic".to_string()))?
        .ok_or_else(|| {
            Refusal::Resource(
                ERROR_UNKNOWN_TOPIC_OR_PARTITION,
                format!("The topic '{name}' does not exist."),
            )
        })?;
    if let Some((key, _, _)) = altered().find(|(key, _, _)| key != RETENTION_MS) {
        return Err(Refusal::invalid_config(format!(
            "Unsupported config '{key}' (pg_kafka honors: {RETENTION_MS})"
        )));
    }
    Ok(retention_ms.map(|retention_ms| PlannedChange {
        topic_id,
        retention_ms,
    }))
}

/// Why a resource's alterations are a malformed request, if they are. Kafka 3.7
/// (`ConfigAdminManager.preprocess`) refuses, before it looks at the resource type or the
/// topic and before it validates any config, a resource that names one key twice and then
/// a SET, APPEND or SUBTRACT without a value, whatever the key, each INVALID_REQUEST.
fn malformed_alterations(configs: &[(String, i8, Option<String>)]) -> Option<String> {
    let mut names = HashSet::with_capacity(configs.len());
    if !configs
        .iter()
        .all(|(name, _, _)| names.insert(name.as_str()))
    {
        return Some("Error due to duplicate config keys".to_string());
    }
    let null_updates: Vec<&str> = configs
        .iter()
        .filter(|(_, op, value)| *op != OP_DELETE && value.is_none())
        .map(|(name, _, _)| name.as_str())
        .collect();
    (!null_updates.is_empty())
        .then(|| format!("Null value not supported for : {}", null_updates.join(", ")))
}

/// An IncrementalAlterConfigs resource: its type, its name and, for a topic, the topic's
/// id (`None` for a topic that does not exist) or the error code of a failed lookup.
#[derive(Clone, Copy)]
struct Resource<'a> {
    kind: i8,
    name: &'a str,
    topic: std::result::Result<Option<i32>, i16>,
}

/// The partitions whose durable log start a DeleteRecords moved, by topic name and partition:
/// the long polls to wake ([`handle_delete_records`]).
pub type LogStartsMoved = Vec<(String, i32)>;

/// Handle DeleteRecords (API 21).
///
/// Per partition: `offset == -1` truncates to the high watermark; an offset
/// past the high watermark is OFFSET_OUT_OF_RANGE; otherwise rows below the
/// offset are deleted and the new low watermark reported. Unknown topics get
/// per-partition UNKNOWN_TOPIC_OR_PARTITION. Also returns the partitions whose log start
/// moved, at most one entry per distinct partition of the request: one whose start stayed
/// (an offset at or below it) changes nothing a Fetch reads, so its long polls are not woken.
pub fn handle_delete_records(
    ctx: &HandlerContext,
    topics: Vec<(String, Vec<(i32, i64)>)>,
) -> Result<(DeleteRecordsResponse, LogStartsMoved)> {
    // Kafka 3.7 collects the partitions into a map: a repeated partition is truncated
    // once, to its last entry's offset, and answered once.
    let topics = merge_by_partition(topics, |&(partition, _)| partition);
    // The topics in one lookup. Unknown topic and a storage failure are both reported on
    // every requested partition of the topic (`Err` holds the error code).
    let found = resolve_topics(ctx.store, topics.iter().map(|(name, _)| name.as_str()));
    let mut topic_results = Vec::with_capacity(topics.len());
    let mut moved = LogStartsMoved::new();

    for (topic_name, partitions) in topics {
        let resolved: std::result::Result<(i32, i32), i16> = match &found {
            Ok(found) => found
                .get(&topic_name)
                .copied()
                .ok_or(ERROR_UNKNOWN_TOPIC_OR_PARTITION),
            Err(code) => Err(*code),
        };
        let mut partition_results = Vec::with_capacity(partitions.len());

        for (partition_id, requested_offset) in partitions {
            let mut pr = DeleteRecordsPartitionResult::default()
                .with_partition_index(partition_id)
                .with_low_watermark(-1);
            pr.error_code = match resolved {
                Ok((topic_id, partition_count)) => {
                    match delete_partition_records(
                        ctx,
                        topic_id,
                        partition_count,
                        partition_id,
                        requested_offset,
                    ) {
                        Ok(deleted) => {
                            pr.low_watermark = deleted.low_watermark;
                            if deleted.log_start_moved {
                                moved.push((topic_name.clone(), partition_id));
                            }
                            ERROR_NONE
                        }
                        Err(code) => code,
                    }
                }
                Err(code) => code,
            };
            partition_results.push(pr);
        }

        topic_results.push(
            DeleteRecordsTopicResult::default()
                .with_name(TopicName(StrBytes::from_string(topic_name)))
                .with_partitions(partition_results),
        );
    }

    Ok((
        DeleteRecordsResponse::default().with_topics(topic_results),
        moved,
    ))
}

/// DeleteRecords for one partition of a resolved topic: the new low watermark, or
/// the partition's error code. Storage failures are per-partition, like the rest.
fn delete_partition_records(
    ctx: &HandlerContext,
    topic_id: i32,
    partition_count: i32,
    partition_id: i32,
    requested_offset: i64,
) -> std::result::Result<DeletedRecords, i16> {
    if partition_id < 0 || partition_id >= partition_count {
        return Err(ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    }
    let on_err = |e: KafkaError| {
        warn_if_server_error(
            "delete records from",
            &format!("topic_id={topic_id} partition={partition_id}"),
            &e,
        );
        e.to_kafka_error_code()
    };
    let high_watermark = ctx
        .store
        .get_high_watermark(topic_id, partition_id)
        .map_err(on_err)?;
    // -1 = "truncate everything" (to the HWM), per Kafka semantics.
    let before_offset = if requested_offset == -1 {
        high_watermark
    } else {
        requested_offset
    };
    if before_offset < 0 || before_offset > high_watermark {
        return Err(ERROR_OFFSET_OUT_OF_RANGE);
    }
    ctx.store
        .delete_records_before(topic_id, partition_id, before_offset)
        .map_err(on_err)
}

/// Log a storage failure that is being reported to the client per item.
fn warn_if_server_error(action: &str, target: &str, e: &KafkaError) {
    if e.is_server_error() {
        crate::pg_warning!("Failed to {} '{}': {}", action, target, e);
    }
}
