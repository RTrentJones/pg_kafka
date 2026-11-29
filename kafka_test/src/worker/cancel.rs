//! `pg_cancel_backend()` on the listener worker.

use super::{
    boxed, into_test_result, listener_pid, quick_producer, send, session, unique,
    wait_for_serving_listener, SendResult,
};
use crate::common::TestResult;
use crate::error_codes;
use crate::wire::requests::{conn, join_now, join_req};
use std::time::Duration;

/// Cancels sent; each is followed at once by a JoinGroup and a Produce.
const ROUNDS: usize = 8;

/// A cancel interrupts the statement it arrives in; one that arrives while the worker is idle
/// has nothing to cancel. Either way the worker keeps serving: Postgres's `errfinish` runs
/// CHECK_FOR_INTERRUPTS after every log line, so without interrupts held around the worker's
/// log macros the pending cancel raised its ERROR from inside the first LOG line after it (a
/// JoinGroup's), past the Rust frames, and the worker exited and restarted.
///
/// Asserts, for each of several rounds: `pg_cancel_backend()` reaches the listener; a JoinGroup
/// of a new group sent right after it is answered NONE; a Produce right after that succeeds;
/// and the listener's pid never changes (no restart).
pub async fn test_cancel_does_not_restart_the_worker() -> TestResult {
    into_test_result(cancel_rounds().await)
}

async fn cancel_rounds() -> SendResult<()> {
    println!("=== Test: pg_cancel_backend() on the listener ===\n");
    let db = session().await?;
    let pid = wait_for_serving_listener(&db, None, Duration::from_secs(30)).await?;
    let topic = unique("cancel");
    let producer = quick_producer("15000")?;
    send(&producer, &topic, "before").await?;
    println!("Listener pid {pid}; {ROUNDS} rounds of cancel, JoinGroup, Produce...");
    for round in 0..ROUNDS {
        let signalled: bool = db
            .query_one("SELECT pg_cancel_backend($1)", &[&pid])
            .await
            .map_err(boxed)?
            .get(0);
        assert!(
            signalled,
            "round {round}: pg_cancel_backend() reached the listener"
        );
        let group = unique(&format!("cancel-{round}"));
        let mut c = conn().await.map_err(|e| boxed(e.to_string()))?;
        let joined = join_now(&mut c, &join_req(&group, "", "consumer", &["range"]))
            .await
            .map_err(|e| boxed(e.to_string()));
        let now = listener_pid(&db).await?;
        assert_eq!(
            now,
            Some(pid),
            "round {round}: the listener did not restart after the cancel"
        );
        let (code, ..) = joined?;
        assert_eq!(
            code,
            error_codes::NONE,
            "round {round}: JoinGroup after the cancel"
        );
        send(&producer, &topic, &format!("round-{round}")).await?;
        assert_eq!(
            listener_pid(&db).await?,
            Some(pid),
            "round {round}: the listener did not restart"
        );
    }
    println!("✅ The worker answered every request and kept pid {pid}");
    println!("✅ Test PASSED\n");
    Ok(())
}

/// Rounds of cancel + reload in [`test_cancel_during_config_reload_keeps_the_worker`].
const RELOAD_ROUNDS: usize = 12;

/// The settings that test changes, restored when it ends (also on a failed assertion).
const RELOAD_TEST_GUCS: [&str; 2] = ["log_min_messages", "max_files_per_process"];

/// What `postgresql.auto.conf` held for each of `names` (None: not set there), so a test that
/// changes them with ALTER SYSTEM can put back exactly what was there.
async fn auto_conf_values(
    db: &tokio_postgres::Client,
    names: &[&str],
) -> SendResult<Vec<(String, Option<String>)>> {
    let mut out = Vec::new();
    for name in names {
        let row = db
            .query_opt(
                "SELECT setting FROM pg_catalog.pg_file_settings
                 WHERE name = $1 AND sourcefile LIKE '%postgresql.auto.conf'
                 ORDER BY seqno DESC LIMIT 1",
                &[name],
            )
            .await
            .map_err(boxed)?;
        out.push(((*name).to_string(), row.map(|r| r.get(0))));
    }
    Ok(out)
}

/// Put back what [`auto_conf_values`] read, then reload.
async fn restore_auto_conf(
    db: &tokio_postgres::Client,
    saved: &[(String, Option<String>)],
) -> SendResult<()> {
    for (name, value) in saved {
        let sql = match value {
            Some(v) => format!("ALTER SYSTEM SET {name} = '{}'", v.replace('\'', "''")),
            None => format!("ALTER SYSTEM RESET {name}"),
        };
        db.batch_execute(&sql).await.map_err(boxed)?;
    }
    db.batch_execute("SELECT pg_reload_conf()")
        .await
        .map_err(boxed)?;
    Ok(())
}

/// Restores the saved settings when dropped, unless [`Self::restore`] already did: a failed
/// assertion must not leave the server logging at DEBUG2 with a change pending a restart. Drop
/// cannot await, so it restores from a thread with a runtime of its own.
struct AutoConfRestore {
    saved: Option<Vec<(String, Option<String>)>>,
}

impl AutoConfRestore {
    async fn restore(mut self, db: &tokio_postgres::Client) -> SendResult<()> {
        match self.saved.take() {
            Some(saved) => restore_auto_conf(db, &saved).await,
            None => Ok(()),
        }
    }
}

impl Drop for AutoConfRestore {
    fn drop(&mut self) {
        let Some(saved) = self.saved.take() else {
            return;
        };
        let restore = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(boxed)?;
            runtime.block_on(async {
                let db = session().await?;
                restore_auto_conf(&db, &saved).await
            })
        });
        if !matches!(restore.join(), Ok(Ok(()))) {
            eprintln!(
                "could not restore {RELOAD_TEST_GUCS:?}; run ALTER SYSTEM RESET on them and \
                 SELECT pg_reload_conf()"
            );
        }
    }
}

/// The worker re-reads the configuration files on SIGHUP (ProcessConfigFile), outside any
/// transaction. ProcessConfigFile reports at DEBUG2 every setting it changes and every one it
/// cannot apply until a restart, and Postgres's `errfinish` runs CHECK_FOR_INTERRUPTS after
/// each message: with `log_min_messages = debug2` a cancel pending during the reload raised
/// its ERROR there, outside every error boundary, and the worker exited (restarted 5 s later,
/// every client disconnected).
///
/// Asserts: with `log_min_messages = debug2` and a change pending a restart in
/// `postgresql.auto.conf` (`max_files_per_process`, so every reload reports it), each of
/// several rounds of `pg_cancel_backend()` on the listener followed at once by
/// `pg_reload_conf()` leaves the listener's pid unchanged, and a Produce after each round
/// succeeds. Both settings are restored to what `postgresql.auto.conf` held, on every path.
pub async fn test_cancel_during_config_reload_keeps_the_worker() -> TestResult {
    into_test_result(cancel_during_reload().await)
}

async fn cancel_during_reload() -> SendResult<()> {
    println!("=== Test: pg_cancel_backend() during a configuration reload ===\n");
    let db = session().await?;
    let pid = wait_for_serving_listener(&db, None, Duration::from_secs(30)).await?;
    let topic = unique("cancel-reload");
    let producer = quick_producer("15000")?;
    send(&producer, &topic, "before").await?;

    let guard = AutoConfRestore {
        saved: Some(auto_conf_values(&db, &RELOAD_TEST_GUCS).await?),
    };
    let result = cancel_reload_rounds(&db, pid, &producer, &topic).await;
    let restored = guard.restore(&db).await;
    result?;
    restored?;
    println!("✅ Test PASSED\n");
    Ok(())
}

async fn cancel_reload_rounds(
    db: &tokio_postgres::Client,
    pid: i32,
    producer: &rdkafka::producer::FutureProducer,
    topic: &str,
) -> SendResult<()> {
    let files: String = db
        .query_one("SELECT current_setting('max_files_per_process')", &[])
        .await
        .map_err(boxed)?
        .get(0);
    let pending: i64 = files.parse::<i64>().map_err(boxed)? + 1;
    // One statement per call: ALTER SYSTEM cannot run in a multi-statement query's implicit
    // transaction block.
    for sql in [
        "ALTER SYSTEM SET log_min_messages = 'debug2'".to_string(),
        format!("ALTER SYSTEM SET max_files_per_process = {pending}"),
        "SELECT pg_reload_conf()".to_string(),
    ] {
        db.batch_execute(&sql).await.map_err(boxed)?;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    println!(
        "log_min_messages = debug2, max_files_per_process = {pending} pending a restart; \
         {RELOAD_ROUNDS} rounds of cancel + reload..."
    );
    for round in 0..RELOAD_ROUNDS {
        let signalled: bool = db
            .query_one("SELECT pg_cancel_backend($1)", &[&pid])
            .await
            .map_err(boxed)?
            .get(0);
        assert!(
            signalled,
            "round {round}: pg_cancel_backend() reached the listener"
        );
        db.batch_execute("SELECT pg_reload_conf()")
            .await
            .map_err(boxed)?;
        // The worker reloads at its next loop iteration (at most 100 ms when idle).
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            listener_pid(db).await?,
            Some(pid),
            "round {round}: the listener restarted after a cancel during the reload"
        );
        send(producer, topic, &format!("round-{round}")).await?;
    }
    assert_eq!(
        listener_pid(db).await?,
        Some(pid),
        "the listener did not restart"
    );
    println!("✅ The worker kept pid {pid} and answered a Produce after every round");
    Ok(())
}
