//! DescribeGroups v3+ `include_authorized_operations`.

use crate::common::{DynResult, TestResult};
use crate::error_codes;
use crate::setup::TestContext;
use crate::wire::requests::{conn, join_now, join_req, leave, s};
use crate::wire::roundtrip;
use kafka_protocol::messages::describe_groups_request::DescribeGroupsRequest;
use kafka_protocol::messages::GroupId;

/// What Kafka 3.7 reports for a group when no authorizer is configured: every operation a
/// GROUP resource supports, as a bit per `AclOperation` code (READ 3, DELETE 6, DESCRIBE 8).
const GROUP_OPERATIONS: i32 = (1 << 3) | (1 << 6) | (1 << 8);
/// The field's value when the operations were not asked for.
const NOT_REPORTED: i32 = i32::MIN;

/// DescribeGroups `version` of `groups`: each entry's `(error, state, authorized operations)`.
async fn describe(
    version: i16,
    groups: &[&str],
    include: bool,
) -> DynResult<Vec<(i16, String, i32)>> {
    let mut c = conn().await?;
    let request = DescribeGroupsRequest::default()
        .with_groups(groups.iter().map(|g| GroupId(s(g))).collect())
        .with_include_authorized_operations(include);
    let response = roundtrip(&mut c, version, 7, &request).await?;
    Ok(response
        .groups
        .iter()
        .map(|g| {
            (
                g.error_code,
                g.group_state.to_string(),
                g.authorized_operations,
            )
        })
        .collect())
}

/// Kafka 3.7 without an authorizer answers a DescribeGroups v3+ that sets
/// `include_authorized_operations` with the operations a group supports (328: READ, DELETE,
/// DESCRIBE) on every group it describes without an error, a group that does not exist
/// (Dead) included, and with the field's default when they are not asked for. pg_kafka
/// never reported them.
pub async fn test_describe_groups_reports_authorized_operations_when_asked() -> TestResult {
    println!("=== Test: DescribeGroups reports authorized operations when asked ===\n");
    assert_eq!(GROUP_OPERATIONS, 328);
    let ctx = TestContext::new().await?;
    let group = ctx.unique_group("authorized-ops").await;
    let absent = ctx.unique_group("authorized-ops-absent").await;
    let mut c = conn().await?;
    let (error, _, member, _) =
        join_now(&mut c, &join_req(&group, "", "consumer", &["range"])).await?;
    assert_eq!(error, error_codes::NONE);

    for version in 3..=5 {
        let got = describe(version, &[&group, &absent], true).await?;
        assert_eq!(
            got,
            vec![
                (
                    error_codes::NONE,
                    "CompletingRebalance".to_string(),
                    GROUP_OPERATIONS
                ),
                (error_codes::NONE, "Dead".to_string(), GROUP_OPERATIONS),
            ],
            "DescribeGroups v{version}, operations asked for"
        );
        let got = describe(version, &[&group, &absent], false).await?;
        let reported: Vec<i32> = got.iter().map(|g| g.2).collect();
        assert_eq!(
            reported, [NOT_REPORTED; 2],
            "DescribeGroups v{version}, operations not asked for"
        );
        println!("   v{version}: {GROUP_OPERATIONS} when asked, the default otherwise");
    }

    assert_eq!(leave(&mut c, &group, &member).await?, error_codes::NONE);
    ctx.cleanup().await?;
    println!("\n✅ Test PASSED\n");
    Ok(())
}
