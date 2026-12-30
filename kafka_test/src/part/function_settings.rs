//! The partition functions bound their own lock waits (2 s, or the caller's lock_timeout
//! when that is lower) and must leave the caller's lock_timeout as it was.

use crate::common::TestResult;
use crate::worker::{boxed, into_test_result, session, SendResult};
use tokio_postgres::Client;

/// The caller's lock_timeout settings tried: unbounded, and above the functions' 2 s.
const CALLER_SETTINGS: [&str; 2] = ["0", "5s"];

async fn show_lock_timeout(db: &Client) -> SendResult<String> {
    Ok(db
        .query_one("SHOW lock_timeout", &[])
        .await
        .map_err(boxed)?
        .get(0))
}

/// Run `call` in a transaction whose lock_timeout is `setting` (in `isolation`), and
/// return the lock_timeout seen after it, in the same transaction. A `call` that fails
/// runs inside a savepoint the test rolls back to, as a caller handling the error does.
async fn after_call(
    db: &Client,
    setting: &str,
    isolation: &str,
    call: &str,
    fails: bool,
) -> SendResult<String> {
    db.batch_execute(&format!(
        "BEGIN ISOLATION LEVEL {isolation}; SET LOCAL lock_timeout = '{setting}'"
    ))
    .await
    .map_err(boxed)?;
    let result: SendResult<String> = async {
        if fails {
            db.batch_execute("SAVEPOINT s").await.map_err(boxed)?;
            if db.batch_execute(call).await.is_ok() {
                return Err(format!("{call} did not fail").into());
            }
            db.batch_execute("ROLLBACK TO SAVEPOINT s")
                .await
                .map_err(boxed)?;
        } else {
            db.batch_execute(call).await.map_err(boxed)?;
        }
        show_lock_timeout(db).await
    }
    .await;
    db.batch_execute("ROLLBACK").await.map_err(boxed)?;
    result
}

/// `kafka.create_message_partition`, `kafka.ensure_message_partitions` and
/// `kafka.drop_message_partition` set lock_timeout with `set_config(.., true)` to bound
/// their own lock waits: a SET LOCAL made inside a function lasts to the end of the
/// caller's transaction unless the function has a SET clause for that setting, so a
/// caller with lock_timeout 0 or 5 s ran the rest of its transaction with 2 s (its own
/// lock waits failing where they would have waited, or waited longer than asked).
///
/// Asserts, for a caller lock_timeout of 0 and of 5 s, that SHOW lock_timeout after each
/// call in the same transaction is the caller's: ensure_message_partitions; a create and
/// then a drop of an empty leaf in 2200 (each in its own transaction, committed); a drop
/// of a relation already gone (its early return); a drop under REPEATABLE READ (the
/// isolation refusal); and a create that raises (an invalid range, rolled back to a
/// savepoint).
pub async fn test_partition_functions_keep_the_callers_lock_timeout() -> TestResult {
    into_test_result(keep_lock_timeout().await)
}

async fn keep_lock_timeout() -> SendResult<()> {
    println!("=== Test: the partition functions keep the caller's lock_timeout ===\n");
    let db = session().await?;
    let minutes: i32 = db
        .query_one(
            "SELECT current_setting('pg_kafka.message_partition_minutes')::int",
            &[],
        )
        .await
        .map_err(boxed)?
        .get(0);
    let lower = "timestamptz '2200-01-01 00:00+00'";
    let upper = format!("{lower} + INTERVAL '{minutes} minutes'");
    let leaf_oid = format!(
        "(SELECT p.partition_oid FROM kafka.message_partitions() p
          WHERE p.lower_bound = {lower})"
    );
    let mut failures = Vec::new();
    for setting in CALLER_SETTINGS {
        let expected = if setting == "0" { "0" } else { setting };
        let calls: Vec<(String, &str, String, bool)> = vec![
            (
                "ensure_message_partitions".into(),
                "READ COMMITTED",
                format!("SELECT kafka.ensure_message_partitions({minutes}, 2)"),
                false,
            ),
            (
                "create_message_partition".into(),
                "READ COMMITTED",
                format!("SELECT kafka.create_message_partition({lower}, {upper})"),
                false,
            ),
            (
                "drop_message_partition (REPEATABLE READ refusal)".into(),
                "REPEATABLE READ",
                format!("SELECT * FROM kafka.drop_message_partition({leaf_oid}::regclass, '{{}}')"),
                false,
            ),
            (
                "drop_message_partition".into(),
                "READ COMMITTED",
                format!("SELECT * FROM kafka.drop_message_partition({leaf_oid}::regclass, '{{}}')"),
                false,
            ),
            (
                "drop_message_partition (already gone)".into(),
                "READ COMMITTED",
                "SELECT * FROM kafka.drop_message_partition(4294967000::oid::regclass, '{}')"
                    .into(),
                false,
            ),
            (
                "create_message_partition (invalid range)".into(),
                "READ COMMITTED",
                format!("SELECT kafka.create_message_partition({upper}, {lower})"),
                true,
            ),
        ];
        for (name, isolation, call, fails) in calls {
            let seen = after_call(&db, setting, isolation, &call, fails).await?;
            println!("  lock_timeout {setting}: after {name}: {seen}");
            if seen != expected {
                failures.push(format!("{name} with {setting}: {seen}"));
            }
            // The create and the drop must take effect for the next call to see the leaf:
            // repeat them committed (the checks above rolled back).
            if !fails && (name == "create_message_partition" || name == "drop_message_partition") {
                db.batch_execute(&call).await.map_err(boxed)?;
            }
        }
    }
    // Nothing of 2200 is left behind.
    let left: i64 = db
        .query_one(
            &format!(
                "SELECT count(*) FROM kafka.message_partitions() p WHERE p.lower_bound >= {lower}"
            ),
            &[],
        )
        .await
        .map_err(boxed)?
        .get(0);
    if left != 0 {
        failures.push(format!("{left} leaves of 2200 left"));
    }
    if !failures.is_empty() {
        return Err(format!("the caller's lock_timeout changed: {failures:?}").into());
    }
    println!("✅ every call left the caller's lock_timeout as it was");
    Ok(())
}
