//! The worker role switch with an optional privilege missing.

use super::{
    boxed, into_test_result, listener_pid, quick_producer, session, unique,
    wait_for_serving_listener, SendResult, ServerLog,
};
use crate::common::TestResult;
use rdkafka::producer::FutureRecord;
use std::time::{Duration, Instant};
use tokio_postgres::Client;

const WORKER_ROLE: &str = "pgkafka_worker";
/// The orphan sweep's WARNING (shadow outbox tick), naming the table it could not clean.
const SWEEP_WARNING: &str = "rows of deleted topics not removed from kafka.shadow_metrics";
/// The startup WARNING of a switch to a role lacking an optional privilege.
const OPTIONAL_WARNING: &str = "lacks kafka.shadow_metrics:DELETE";
/// The startup WARNING of a refused switch.
const KEPT_SUPERUSER: &str = "the worker keeps the bootstrap superuser";

/// Round-17 finding 1. A 0.1.0 schema created before the shadow metrics orphan sweep
/// existed lacks `GRANT DELETE ON kafka.shadow_metrics TO pgkafka_worker`. The startup
/// check required every privilege the worker is granted, so the worker refused its role
/// and ran everything as the bootstrap superuser, where docs/UPGRADING.md says only the
/// orphan sweep fails.
///
/// Asserts, with that grant revoked and the listener restarted: the worker runs as
/// `pgkafka_worker` (with INSERT on kafka.topics revoked for a moment, auto-creating a
/// topic fails); a `kafka.shadow_metrics` row of a topic that does not exist is not
/// removed, and (when the server log is readable) the orphan sweep logs its WARNING, the
/// startup logs one naming the missing privilege, and none says the worker kept the
/// superuser. Then, with the grant restored and the listener restarted, the orphan row
/// goes (the sweep runs at start). Every grant is restored whatever happens.
pub async fn test_missing_optional_privilege_keeps_the_worker_role() -> TestResult {
    into_test_result(missing_optional_privilege().await)
}

async fn missing_optional_privilege() -> SendResult<()> {
    println!("=== Test: a missing optional privilege keeps the worker role ===\n");
    let db = session().await?;
    let role: String = db
        .query_one("SHOW pg_kafka.run_as_role", &[])
        .await
        .map_err(boxed)?
        .get(0);
    if role != WORKER_ROLE {
        return Err(format!("pg_kafka.run_as_role is '{role}', not {WORKER_ROLE}").into());
    }
    let orphan_topic: i32 = db
        .query_one(
            "SELECT coalesce(min(id), 0) - 1000 - floor(random() * 1000)::int FROM kafka.topics",
            &[],
        )
        .await
        .map_err(boxed)?
        .get(0);
    db.execute(
        "INSERT INTO kafka.shadow_metrics (topic_id, partition_id) VALUES ($1, 0)",
        &[&orphan_topic],
    )
    .await
    .map_err(boxed)?;
    let mut guard = RevokedGrants {
        armed: true,
        orphan_topic,
    };
    db.batch_execute(&format!(
        "REVOKE DELETE ON kafka.shadow_metrics FROM {WORKER_ROLE}"
    ))
    .await
    .map_err(boxed)?;
    let result = while_revoked(&db, orphan_topic).await;
    // Put everything back whatever happened, and restart the worker so it checks its
    // privileges again.
    let restored = restore(&db).await;
    if restored.is_ok() {
        guard.armed = false;
    }
    result?;
    restored?;

    println!("Step 4: the grant restored, the worker started again removes the orphan row");
    let deadline = Instant::now() + Duration::from_secs(20);
    while orphan_rows(&db, orphan_topic).await? > 0 {
        if Instant::now() > deadline {
            db.execute(
                "DELETE FROM kafka.shadow_metrics WHERE topic_id = $1",
                &[&orphan_topic],
            )
            .await
            .map_err(boxed)?;
            return Err("the orphan sweep did not remove the row once DELETE was granted".into());
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    println!("✅ the worker keeps its role without the optional privilege");
    Ok(())
}

/// The grants this test revokes, put back by its drop unless disarmed: when the test
/// ends before [`restore`] did it (a panic, the runner aborting the test at its timeout,
/// an early return before the restore), the drop grants DELETE on kafka.shadow_metrics
/// and INSERT on kafka.topics to the worker role again, deletes the orphan row and ends
/// the listener so its restart checks its privileges afresh. It does so on a thread of
/// its own with its own runtime and connection, and waits for it, so the next test
/// starts with the grants back.
struct RevokedGrants {
    armed: bool,
    orphan_topic: i32,
}

impl Drop for RevokedGrants {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let orphan_topic = self.orphan_topic;
        let restore = std::thread::spawn(move || -> Result<(), String> {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?
                .block_on(async move {
                    let db = session().await.map_err(|e| e.to_string())?;
                    db.batch_execute(&format!(
                        "GRANT DELETE ON kafka.shadow_metrics TO {WORKER_ROLE};
                         GRANT INSERT ON kafka.topics TO {WORKER_ROLE};
                         DELETE FROM kafka.shadow_metrics WHERE topic_id = {orphan_topic};
                         SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                         WHERE backend_type = 'pg_kafka_listener'"
                    ))
                    .await
                    .map_err(|e| e.to_string())
                })
        });
        match restore.join() {
            Ok(Ok(())) => eprintln!(
                "⚠️  optional_privileges: the test ended early; the worker role's grants \
                 were restored and the listener restarted"
            ),
            Ok(Err(e)) => eprintln!(
                "⚠️  optional_privileges: restoring the worker role's grants failed: {e} \
                 (GRANT DELETE ON kafka.shadow_metrics and INSERT ON kafka.topics TO \
                 {WORKER_ROLE} by hand)"
            ),
            Err(_) => eprintln!("⚠️  optional_privileges: the grant restore panicked"),
        }
    }
}

async fn while_revoked(db: &Client, orphan_topic: i32) -> SendResult<()> {
    let log = ServerLog::open(db).await?;
    let from = log.as_ref().map_or(0, ServerLog::end);
    let old = listener_pid(db).await?;
    restart_listener(db, old).await?;
    println!("Step 1: DELETE on kafka.shadow_metrics revoked; the listener restarted");

    // The orphan sweep is due at the worker's start: give it a few ticks.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let left = orphan_rows(db, orphan_topic).await?;
    let runs_as_worker = auto_create_refused(db).await?;
    println!(
        "Step 2: auto-create refused without INSERT on kafka.topics: {runs_as_worker}; \
         orphan rows left: {left}"
    );
    if let Some(log) = &log {
        let deadline = Instant::now() + Duration::from_secs(10);
        let text = loop {
            let text = log.since(from);
            if text.contains(SWEEP_WARNING) || Instant::now() > deadline {
                break text;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        let lines = |needle: &str| -> Vec<String> {
            text.lines()
                .filter(|l| l.contains(needle))
                .map(str::to_string)
                .collect()
        };
        println!(
            "Step 3: log: startup {:?}, kept superuser {:?}, sweep {:?}",
            lines(OPTIONAL_WARNING),
            lines(KEPT_SUPERUSER),
            lines(SWEEP_WARNING).len()
        );
        if !lines(KEPT_SUPERUSER).is_empty() {
            return Err(format!(
                "the worker kept the bootstrap superuser: {:?}",
                lines(KEPT_SUPERUSER)
            )
            .into());
        }
        if lines(OPTIONAL_WARNING).len() != 1 {
            return Err(format!(
                "expected one startup WARNING naming {OPTIONAL_WARNING}, got {:?}",
                lines(OPTIONAL_WARNING)
            )
            .into());
        }
        if lines(SWEEP_WARNING).is_empty() {
            return Err("the orphan sweep logged no WARNING without DELETE".into());
        }
    } else {
        println!("Step 3: (server log not readable; its WARNINGs not checked)");
    }
    if !runs_as_worker {
        return Err(format!(
            "the worker auto-created a topic without INSERT on kafka.topics: it does not run \
             as {WORKER_ROLE} with only DELETE on kafka.shadow_metrics missing"
        )
        .into());
    }
    if left != 1 {
        return Err(format!(
            "{left} orphan rows left: the sweep deleted it without DELETE (superuser?)"
        )
        .into());
    }
    Ok(())
}

/// Whether auto-creating a topic fails while the worker role lacks INSERT on
/// kafka.topics (it does only if the worker runs as that role). The grant is back
/// before this returns.
async fn auto_create_refused(db: &Client) -> SendResult<bool> {
    let topic = unique("optional-priv");
    db.batch_execute(&format!("REVOKE INSERT ON kafka.topics FROM {WORKER_ROLE}"))
        .await
        .map_err(boxed)?;
    let sent = match quick_producer("3000") {
        Ok(producer) => producer
            .send(
                FutureRecord::<(), _>::to(&topic)
                    .payload("probe")
                    .partition(0),
                Duration::from_secs(3),
            )
            .await
            .is_ok(),
        Err(_) => false,
    };
    db.batch_execute(&format!("GRANT INSERT ON kafka.topics TO {WORKER_ROLE}"))
        .await
        .map_err(boxed)?;
    let created: i64 = db
        .query_one(
            "SELECT count(*) FROM kafka.topics WHERE name = $1",
            &[&topic],
        )
        .await
        .map_err(boxed)?
        .get(0);
    if created > 0 {
        db.execute("DELETE FROM kafka.topics WHERE name = $1", &[&topic])
            .await
            .map_err(boxed)?;
    }
    Ok(!sent && created == 0)
}

async fn orphan_rows(db: &Client, topic_id: i32) -> SendResult<i64> {
    Ok(db
        .query_one(
            "SELECT count(*) FROM kafka.shadow_metrics WHERE topic_id = $1",
            &[&topic_id],
        )
        .await
        .map_err(boxed)?
        .get(0))
}

async fn restart_listener(db: &Client, old: Option<i32>) -> SendResult<()> {
    db.batch_execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
         WHERE backend_type = 'pg_kafka_listener'",
    )
    .await
    .map_err(boxed)?;
    wait_for_serving_listener(db, old, Duration::from_secs(60)).await?;
    Ok(())
}

async fn restore(db: &Client) -> SendResult<()> {
    db.batch_execute(&format!(
        "GRANT DELETE ON kafka.shadow_metrics TO {WORKER_ROLE};
         GRANT INSERT ON kafka.topics TO {WORKER_ROLE}"
    ))
    .await
    .map_err(boxed)?;
    let old = listener_pid(db).await?;
    restart_listener(db, old).await
}
