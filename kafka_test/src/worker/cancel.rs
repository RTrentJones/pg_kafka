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

/// The settings [`test_failed_config_reread_is_retried`] changes, restored when it ends.
const REREAD_TEST_GUCS: [&str; 3] = [
    "pg_kafka.config_reload_interval_ms",
    "pg_kafka.test_fail_config_reread",
    "pg_kafka.test_pre_commit_delay_ms",
];

/// The delay the test puts in `postgresql.auto.conf` without a SIGHUP.
const REREAD_DELAY_MS: u64 = 1500;

/// A failed re-read of the configuration files is retried. The worker re-reads the files
/// on a SIGHUP; when that raised an ERROR it logged "the next reload retries", but the
/// SIGHUP had been consumed before the call and the periodic reload never re-reads the
/// files, so a change made with ALTER SYSTEM stayed unseen by the worker until the next
/// SIGHUP.
///
/// Asserts: with `pg_kafka.config_reload_interval_ms = 300`, after a SIGHUP whose re-read
/// fails (`pg_kafka.test_fail_config_reread = on`, an injected ERROR after the files are
/// read), an ALTER SYSTEM that turns the injection off and sets
/// `pg_kafka.test_pre_commit_delay_ms = 1500` with no SIGHUP reaches the worker within
/// 2 s: a Produce then takes at least 1.2 s. A Produce before the change takes less. The
/// three settings are restored to what `postgresql.auto.conf` held, on every path.
pub async fn test_failed_config_reread_is_retried() -> TestResult {
    into_test_result(failed_reread().await)
}

async fn failed_reread() -> SendResult<()> {
    println!("=== Test: a failed configuration re-read is retried ===\n");
    let db = session().await?;
    wait_for_serving_listener(&db, None, Duration::from_secs(30)).await?;
    let topic = unique("reread");
    let producer = quick_producer("15000")?;
    send(&producer, &topic, "before").await?;

    let guard = AutoConfRestore {
        saved: Some(auto_conf_values(&db, &REREAD_TEST_GUCS).await?),
    };
    let result = failed_reread_steps(&db, &producer, &topic).await;
    let restored = guard.restore(&db).await;
    result?;
    restored?;
    println!("✅ Test PASSED\n");
    Ok(())
}

async fn failed_reread_steps(
    db: &tokio_postgres::Client,
    producer: &rdkafka::producer::FutureProducer,
    topic: &str,
) -> SendResult<()> {
    for sql in [
        "ALTER SYSTEM SET pg_kafka.config_reload_interval_ms = 300",
        "SELECT pg_reload_conf()",
    ] {
        db.batch_execute(sql).await.map_err(boxed)?;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    for sql in [
        "ALTER SYSTEM SET pg_kafka.test_fail_config_reread = on",
        "SELECT pg_reload_conf()",
    ] {
        db.batch_execute(sql).await.map_err(boxed)?;
    }
    // The worker re-reads the files at its next loop iteration (at most 100 ms when idle)
    // and the injected ERROR fails the re-read.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let started = std::time::Instant::now();
    send(producer, topic, "after-failed-reread").await?;
    let fast = started.elapsed();
    println!("Step 1: the SIGHUP's re-read failed; a Produce took {fast:?}");
    assert!(
        fast < Duration::from_millis(REREAD_DELAY_MS * 8 / 10),
        "no delay is configured yet, a Produce took {fast:?}"
    );

    // No SIGHUP from here on: only the worker's own retry can see these.
    for sql in [
        "ALTER SYSTEM RESET pg_kafka.test_fail_config_reread".to_string(),
        format!("ALTER SYSTEM SET pg_kafka.test_pre_commit_delay_ms = {REREAD_DELAY_MS}"),
    ] {
        db.batch_execute(&sql).await.map_err(boxed)?;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let started = std::time::Instant::now();
    send(producer, topic, "after-retry").await?;
    let took = started.elapsed();
    println!("Step 2: settings changed without a SIGHUP; a Produce took {took:?}");
    assert!(
        took >= Duration::from_millis(REREAD_DELAY_MS * 8 / 10),
        "the worker never re-read the configuration files after the failed re-read: \
         pg_kafka.test_pre_commit_delay_ms = {REREAD_DELAY_MS} was not applied (a Produce took \
         {took:?})"
    );
    println!("✅ The next periodic reload re-read the files");
    Ok(())
}
