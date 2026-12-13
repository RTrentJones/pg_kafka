//! A member id the client id would make longer than a protocol string may be.
//!
//! The coordinator names a new member `{client_id}-{uuid}`, 37 bytes more than the client id,
//! which a request header carries up to 32,767 bytes. A client id over 32,730 bytes made a
//! member id no response could carry: the member was admitted, JoinGroup v0-v5 could not
//! encode its answer (the connection closed), v6-v7 sent an id the Java client cannot read,
//! and DescribeGroups of the group failed the same way while the member lived. Kafka 3.7
//! answers such a JoinGroup UNKNOWN_SERVER_ERROR with no member id and admits no one.

use crate::common::{get_bootstrap_servers, DynResult, TestResult};
use crate::error_codes;
use crate::setup::TestContext;
use crate::wire::requests::{join_req, leave, s};
use crate::wire::{decode_response, read_frame_within, request_frame_as, roundtrip};
use kafka_protocol::messages::describe_groups_request::DescribeGroupsRequest;
use kafka_protocol::messages::join_group_request::JoinGroupRequest;
use kafka_protocol::messages::join_group_response::JoinGroupResponse;
use kafka_protocol::messages::GroupId;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

/// The longest string a request or response may carry.
const MAX_STRING: usize = 0x7fff;
/// What the coordinator adds to the client id: '-' and a 36-character UUID.
const MEMBER_ID_SUFFIX: usize = 37;

/// A JoinGroup of a new member to `group` at `version`.
fn join(group: &str, version: i16) -> JoinGroupRequest {
    let mut r = join_req(group, "", "consumer", &["range"]);
    if version < 1 {
        // v0 has no rebalance timeout; the field must keep its default to encode.
        r.rebalance_timeout_ms = JoinGroupRequest::default().rebalance_timeout_ms;
    }
    r
}

/// Send JoinGroup `version` for a new member of `group` with client id `client_id` on a fresh
/// connection; its answer, or an error naming the version if the broker closed the connection.
async fn join_as(client_id: &str, group: &str, version: i16) -> DynResult<JoinGroupResponse> {
    send_join_as(client_id, version, &join(group, version)).await
}

/// Send `request` as JoinGroup `version` with client id `client_id` on a fresh connection.
async fn send_join_as(
    client_id: &str,
    version: i16,
    request: &JoinGroupRequest,
) -> DynResult<JoinGroupResponse> {
    let mut stream = TcpStream::connect(get_bootstrap_servers()).await?;
    stream.set_nodelay(true)?;
    stream
        .write_all(&request_frame_as(client_id, version, 3, request))
        .await?;
    stream.flush().await?;
    let frame = read_frame_within(&mut stream, Duration::from_secs(15))
        .await?
        .ok_or_else(|| {
            format!(
                "JoinGroup v{version} with a {}-byte client id: the connection closed unanswered",
                client_id.len()
            )
        })?;
    let (correlation_id, response) = decode_response::<JoinGroupRequest>(version, &frame)?;
    assert_eq!(correlation_id, 3, "JoinGroup v{version} correlation id");
    Ok(response)
}

/// DescribeGroups `version` of `group`: `(error, state, member id lengths)`.
async fn described(group: &str, version: i16) -> DynResult<(i16, String, Vec<usize>)> {
    let mut c = TcpStream::connect(get_bootstrap_servers()).await?;
    let r = DescribeGroupsRequest::default().with_groups(vec![GroupId(s(group))]);
    let resp = tokio::time::timeout(Duration::from_secs(15), roundtrip(&mut c, version, 7, &r))
        .await
        .map_err(|_| format!("DescribeGroups v{version} unanswered"))??;
    let g = &resp.groups[0];
    Ok((
        g.error_code,
        g.group_state.to_string(),
        g.members.iter().map(|m| m.member_id.len()).collect(),
    ))
}

/// JoinGroup v0-v7 of a new member whose client id would make its member id longer than
/// 32,767 bytes is answered UNKNOWN_SERVER_ERROR with no member id, as Kafka 3.7 answers it,
/// and creates no group (DescribeGroups v0 and v5 report it Dead). A client id that makes a
/// member id of exactly 32,767 bytes is still admitted, and the group still describes.
pub async fn test_member_id_longer_than_a_string_is_refused() -> TestResult {
    println!("=== Test: A Member Id Longer Than A Protocol String Is Refused ===\n");
    let ctx = TestContext::new().await?;

    println!("Step 1: a {MAX_STRING}-byte client id at JoinGroup v0-v7...");
    let too_long = "c".repeat(MAX_STRING);
    for version in 0..=7 {
        let group = ctx.unique_group(&format!("long-member-v{version}")).await;
        let r = join_as(&too_long, &group, version).await?;
        assert_eq!(
            r.error_code,
            error_codes::UNKNOWN_SERVER_ERROR,
            "JoinGroup v{version} error code"
        );
        assert_eq!(r.member_id.as_str(), "", "JoinGroup v{version} member id");
        assert_eq!(r.leader.as_str(), "", "JoinGroup v{version} leader");
        assert!(r.members.is_empty(), "JoinGroup v{version} members");
        for describe_version in [0, 5] {
            let (error, state, members) = described(&group, describe_version).await?;
            assert_eq!(
                (error, state.as_str(), members.len()),
                (error_codes::NONE, "Dead", 0),
                "DescribeGroups v{describe_version} after the refused JoinGroup v{version}"
            );
        }
        println!("   JoinGroup v{version}: UNKNOWN_SERVER_ERROR, no member, no group");
    }

    println!("Step 2: the longest client id that fits, at JoinGroup v0 and v7...");
    let longest = "c".repeat(MAX_STRING - MEMBER_ID_SUFFIX);
    for version in [0, 7] {
        let group = ctx
            .unique_group(&format!("longest-member-v{version}"))
            .await;
        let r = join_as(&longest, &group, version).await?;
        assert_eq!(r.error_code, error_codes::NONE, "JoinGroup v{version}");
        let member = r.member_id.to_string();
        assert_eq!(member.len(), MAX_STRING, "JoinGroup v{version} member id");
        assert!(member.starts_with(&longest));
        for describe_version in [0, 5] {
            let (error, _, members) = described(&group, describe_version).await?;
            assert_eq!(
                (error, members),
                (error_codes::NONE, vec![MAX_STRING]),
                "DescribeGroups v{describe_version}"
            );
        }
        let mut c = TcpStream::connect(get_bootstrap_servers()).await?;
        assert_eq!(leave(&mut c, &group, &member).await?, error_codes::NONE);
        println!("   JoinGroup v{version}: admitted with a {MAX_STRING}-byte member id");
    }

    ctx.cleanup().await?;
    println!("\n✅ Test PASSED\n");
    Ok(())
}

/// Kafka 3.7 names a new member only after it has checked the JoinGroup: one that the
/// protocol rules refuse (no protocols, an empty protocol type, a protocol type or protocols
/// the group does not share) is INCONSISTENT_GROUP_PROTOCOL whatever its client id, and an
/// invalid session timeout INVALID_SESSION_TIMEOUT. pg_kafka named the member first, so a
/// client id too long for a member id got UNKNOWN_SERVER_ERROR for those too.
pub async fn test_overlong_client_id_is_checked_after_the_protocol_rules() -> TestResult {
    println!("=== Test: An Over-Long Client Id Is Checked After The Protocol Rules ===\n");
    let ctx = TestContext::new().await?;
    let too_long = "c".repeat(MAX_STRING - MEMBER_ID_SUFFIX + 1);

    println!("Step 1: a new group, at JoinGroup v0, v5 and v7...");
    for version in [0, 5, 7] {
        let versioned = |mut r: JoinGroupRequest| {
            if version < 1 {
                r.rebalance_timeout_ms = JoinGroupRequest::default().rebalance_timeout_ms;
            }
            r
        };
        let group = ctx
            .unique_group(&format!("long-client-rules-v{version}"))
            .await;
        let no_protocols = versioned(join_req(&group, "", "consumer", &[]));
        let no_protocol_type = versioned(join_req(&group, "", "", &["range"]));
        let mut bad_session = versioned(join_req(&group, "", "consumer", &["range"]));
        bad_session.session_timeout_ms = 1;
        for (what, request, want) in [
            (
                "no protocols",
                &no_protocols,
                error_codes::INCONSISTENT_GROUP_PROTOCOL,
            ),
            (
                "an empty protocol type",
                &no_protocol_type,
                error_codes::INCONSISTENT_GROUP_PROTOCOL,
            ),
            (
                "a 1 ms session timeout",
                &bad_session,
                error_codes::INVALID_SESSION_TIMEOUT,
            ),
        ] {
            let r = send_join_as(&too_long, version, request).await?;
            assert_eq!(r.error_code, want, "JoinGroup v{version} with {what}");
            assert_eq!(r.member_id.as_str(), "", "JoinGroup v{version} with {what}");
        }
        // The same request with valid protocols is still refused for the id it would get.
        let r = join_as(&too_long, &group, version).await?;
        assert_eq!(
            r.error_code,
            error_codes::UNKNOWN_SERVER_ERROR,
            "JoinGroup v{version}"
        );
        let (error, state, members) = described(&group, 5).await?;
        assert_eq!(
            (error, state.as_str(), members.len()),
            (error_codes::NONE, "Dead", 0)
        );
        println!("   JoinGroup v{version}: the protocol rules answer first");
    }

    println!("Step 2: a group that has a member of another protocol type...");
    let group = ctx.unique_group("long-client-rules-existing").await;
    let first = join_as("short", &group, 5).await?;
    assert_eq!(first.error_code, error_codes::NONE);
    for (what, request) in [
        (
            "another protocol type",
            join_req(&group, "", "other", &["range"]),
        ),
        (
            "no common protocol",
            join_req(&group, "", "consumer", &["roundrobin"]),
        ),
    ] {
        let r = send_join_as(&too_long, 5, &request).await?;
        assert_eq!(
            r.error_code,
            error_codes::INCONSISTENT_GROUP_PROTOCOL,
            "JoinGroup with {what}"
        );
    }
    let (error, _, members) = described(&group, 5).await?;
    assert_eq!(
        (error, members.len()),
        (error_codes::NONE, 1),
        "the member is kept"
    );
    let mut c = TcpStream::connect(get_bootstrap_servers()).await?;
    assert_eq!(
        leave(&mut c, &group, first.member_id.as_str()).await?,
        error_codes::NONE
    );
    println!("   INCONSISTENT_GROUP_PROTOCOL, the group unchanged");

    ctx.cleanup().await?;
    println!("\n✅ Test PASSED\n");
    Ok(())
}
