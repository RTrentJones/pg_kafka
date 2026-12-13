//! Before SASL authentication, ApiVersions is answered by the network thread: an
//! anonymous peer cannot put work on the single DB thread. A credential lookup the DB
//! thread cannot answer closes the connection instead of failing the authentication;
//! a stored credential that is unusable fails it.

use super::{auth_env, plaintext_port, PASSWORD, SASL_PLAINTEXT_PORT, USER};
use crate::common::{create_db_client, TestResult};
use crate::wire::{recv, roundtrip, send};
use bytes::Bytes;
use kafka_protocol::messages::{ApiVersionsRequest, SaslAuthenticateRequest, SaslHandshakeRequest};
use kafka_protocol::protocol::StrBytes;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;

/// The schema advisory lock every worker transaction takes in SHARE mode
/// (`SCHEMA_LOCK_KEY` in `src/worker/txn.rs`). Holding it exclusively stalls the DB thread
/// for up to `pg_kafka.worker_lock_timeout_ms` (5 s by default) per request batch.
const SCHEMA_LOCK_KEY: i64 = 8_099_547_369_649_367_906;

/// The broker's pre-auth deadline (`PRE_AUTH_TIMEOUT` in `src/kafka/listener/connection.rs`):
/// a connection not authenticated this long after accept is closed.
const PRE_AUTH_TIMEOUT: Duration = Duration::from_secs(10);

/// How soon after connecting a connection whose lookup is unanswered must be closed: the
/// pre-auth deadline plus the test host's scheduling.
const CLOSED_WITHIN: Duration = Duration::from_secs(PRE_AUTH_TIMEOUT.as_secs() + 2);

/// With the DB thread stalled in a lock wait, a pre-auth ApiVersions on the SASL listener
/// is still answered at once, while one on the PLAINTEXT listener (served by the DB
/// thread) waits.
pub async fn test_auth_pre_auth_api_versions_skips_db_thread() -> TestResult {
    println!("=== Test: pre-auth ApiVersions answered without the DB thread ===\n");
    auth_env().await?;
    let db = create_db_client().await?;

    db.execute("SELECT pg_advisory_lock($1)", &[&SCHEMA_LOCK_KEY])
        .await?;
    let outcome = async {
        // Put the DB thread into the lock wait.
        let mut plain = TcpStream::connect(("127.0.0.1", plaintext_port())).await?;
        send(&mut plain, 3, 1, &api_versions_v3("pg-kafka-test", "1.0")).await?;
        let stalled = tokio::time::timeout(
            Duration::from_millis(800),
            recv::<ApiVersionsRequest>(&mut plain, 3, 1),
        )
        .await
        .is_err();
        println!("Step 1: PLAINTEXT ApiVersions stalled behind the lock: {stalled}");

        let mut sasl = TcpStream::connect(("127.0.0.1", SASL_PLAINTEXT_PORT)).await?;
        let started = Instant::now();
        let answer = tokio::time::timeout(
            Duration::from_secs(2),
            roundtrip(&mut sasl, 3, 2, &api_versions_v3("pg-kafka-test", "1.0")),
        )
        .await;
        let elapsed = started.elapsed();
        println!("Step 2: pre-auth ApiVersions on SASL_PLAINTEXT answered after {elapsed:?}");
        let answer = answer.map(|r| r.map_err(|e| e.to_string()));
        // KIP-511, before authentication too (Kafka's `SaslServerAuthenticator`): a client
        // software name Kafka does not accept is answered INVALID_REQUEST with no API
        // listed, on the network thread, and the connection can ask again.
        let refused = tokio::time::timeout(
            Duration::from_secs(2),
            roundtrip(&mut sasl, 3, 3, &api_versions_v3("not a name", "1.0")),
        )
        .await
        .map(|r| r.map_err(|e| e.to_string()));
        let again = tokio::time::timeout(
            Duration::from_secs(2),
            roundtrip(&mut sasl, 3, 4, &api_versions_v3("pg-kafka-test", "1.0")),
        )
        .await
        .map(|r| r.map_err(|e| e.to_string()));
        Ok::<_, Box<dyn std::error::Error>>((stalled, answer, elapsed, refused, again))
    }
    .await
    .map_err(|e| e.to_string());
    db.execute("SELECT pg_advisory_unlock($1)", &[&SCHEMA_LOCK_KEY])
        .await?;

    let (stalled, answer, elapsed, refused, again) = outcome?;
    assert!(
        stalled,
        "the DB thread must be stalled for this test to mean anything"
    );
    let response = answer
        .map_err(|_| format!("pre-auth ApiVersions not answered within 2 s ({elapsed:?})"))??;
    assert_eq!(response.error_code, 0);
    assert!(
        response.api_keys.iter().any(|k| k.api_key == 36),
        "SaslAuthenticate is advertised"
    );
    let refused = refused.map_err(|_| "a malformed pre-auth ApiVersions v3 was not answered")??;
    assert_eq!(
        (refused.error_code, refused.api_keys.len()),
        (crate::error_codes::INVALID_REQUEST, 0),
        "a malformed client software name before authentication"
    );
    let again = again.map_err(|_| "ApiVersions after the refused one was not answered")??;
    assert_eq!(again.error_code, 0, "the connection can ask again");
    println!("✅ pre-auth ApiVersions is answered on the network thread\n");
    Ok(())
}

/// An ApiVersions v3 request naming the client software.
fn api_versions_v3(name: &'static str, version: &'static str) -> ApiVersionsRequest {
    ApiVersionsRequest::default()
        .with_client_software_name(StrBytes::from_static_str(name))
        .with_client_software_version(StrBytes::from_static_str(version))
}

fn plain_handshake() -> SaslHandshakeRequest {
    let mut r = SaslHandshakeRequest::default();
    r.mechanism = StrBytes::from_static_str("PLAIN");
    r
}

fn plain_authenticate() -> SaslAuthenticateRequest {
    let mut r = SaslAuthenticateRequest::default();
    r.auth_bytes = Bytes::from(format!("\0{USER}\0{PASSWORD}").into_bytes());
    r
}

/// A credential lookup the DB thread does not answer (here it waits on the schema lock
/// until `pg_kafka.worker_lock_timeout_ms`; the same refusal answers every lookup while
/// the schema is missing or older than the library) says nothing about the
/// credentials. The connection is closed without a SaslAuthenticate response, which
/// every client retries, not answered SASL_AUTHENTICATION_FAILED, which the Java client
/// treats as fatal. Once the DB thread serves again the same login succeeds.
///
/// The lookup fails after one lock wait when the DB thread takes it first, but it can be
/// queued behind other work the stalled DB thread is doing (another client's request, a
/// metrics flush or other maintenance, each waiting out its own lock timeout); then the
/// pre-auth deadline, [`PRE_AUTH_TIMEOUT`] from accept, closes the connection. Either way
/// it closes unanswered by then.
pub async fn test_auth_unanswered_lookup_closes_without_failing_authentication() -> TestResult {
    println!("=== Test: an unanswered credential lookup closes, it does not fail auth ===\n");
    auth_env().await?;
    let db = create_db_client().await?;

    db.execute("SELECT pg_advisory_lock($1)", &[&SCHEMA_LOCK_KEY])
        .await?;
    let outcome = async {
        let started = Instant::now();
        let mut s = TcpStream::connect(("127.0.0.1", SASL_PLAINTEXT_PORT)).await?;
        let hs = roundtrip(&mut s, 1, 1, &plain_handshake()).await?;
        assert_eq!(hs.error_code, 0, "the handshake needs no lookup");
        send(&mut s, 2, 2, &plain_authenticate()).await?;
        let answer = tokio::time::timeout_at(
            (started + CLOSED_WITHIN).into(),
            recv::<SaslAuthenticateRequest>(&mut s, 2, 2),
        )
        .await;
        let elapsed = started.elapsed();
        Ok::<_, Box<dyn std::error::Error>>((answer.map(|r| r.map_err(|e| e.to_string())), elapsed))
    }
    .await
    .map_err(|e| e.to_string());
    db.execute("SELECT pg_advisory_unlock($1)", &[&SCHEMA_LOCK_KEY])
        .await?;

    let (answer, elapsed) = outcome?;
    match answer {
        Err(_) => {
            return Err(format!(
                "SaslAuthenticate neither answered nor closed within {CLOSED_WITHIN:?} of \
                 connecting ({elapsed:?})"
            )
            .into())
        }
        Ok(Ok(response)) => {
            return Err(format!(
                "the unanswered lookup was answered with error {} {elapsed:?} after connecting; \
                 expected the connection to close without an answer",
                response.error_code
            )
            .into())
        }
        Ok(Err(e)) => {
            println!("Step 1: closed without an answer {elapsed:?} after connecting ({e})");
        }
    }

    let mut s = TcpStream::connect(("127.0.0.1", SASL_PLAINTEXT_PORT)).await?;
    let hs = roundtrip(&mut s, 1, 1, &plain_handshake()).await?;
    assert_eq!(hs.error_code, 0);
    let au = roundtrip(&mut s, 2, 2, &plain_authenticate()).await?;
    assert_eq!(au.error_code, 0, "the retried login succeeds");
    println!("✅ the retried login succeeds once the DB thread serves\n");
    Ok(())
}

/// A user whose stored credential is corrupt (here a StoredKey of the wrong length, which
/// the table's constraints let through) fails authentication like a wrong password:
/// PLAIN is answered SASL_AUTHENTICATION_FAILED and SCRAM runs its exchange as for an
/// unknown user. A corrupt row is permanent, so closing the connection unanswered (as for
/// a lookup the DB thread could not answer) would have the client reconnect forever, and
/// would tell this user apart from an unknown one.
pub async fn test_auth_corrupt_stored_credential_fails_authentication() -> TestResult {
    const CORRUPT_USER: &str = "e2e-auth-corrupt";
    println!("=== Test: a corrupt stored credential fails authentication ===\n");
    auth_env().await?;
    let db = create_db_client().await?;
    db.execute("SELECT pg_kafka_drop_user($1)", &[&CORRUPT_USER])
        .await?;
    db.execute(
        "SELECT pg_kafka_create_user($1, 'pw-corrupt')",
        &[&CORRUPT_USER],
    )
    .await?;
    let corrupted = db
        .execute(
            "UPDATE kafka.sasl_credentials SET stored_key = '\\x00'::bytea WHERE username = $1",
            &[&CORRUPT_USER],
        )
        .await?;
    println!("Step 1: {corrupted} stored credential(s) of {CORRUPT_USER} corrupted");

    let outcome = async {
        let answer_within = Duration::from_secs(5);
        let mut s = TcpStream::connect(("127.0.0.1", SASL_PLAINTEXT_PORT)).await?;
        let hs = roundtrip(&mut s, 1, 1, &plain_handshake()).await?;
        assert_eq!(hs.error_code, 0);
        let mut token = SaslAuthenticateRequest::default();
        token.auth_bytes = Bytes::from(format!("\0{CORRUPT_USER}\0pw-corrupt").into_bytes());
        let plain = tokio::time::timeout(answer_within, roundtrip(&mut s, 2, 2, &token))
            .await
            .map_err(|_| "PLAIN: SaslAuthenticate neither answered nor closed within 5 s")?
            .map_err(|e| {
                format!("PLAIN: closed without an answer ({e}); expected an auth failure")
            })?;
        println!("Step 2: PLAIN answered with error {}", plain.error_code);

        let mut s = TcpStream::connect(("127.0.0.1", SASL_PLAINTEXT_PORT)).await?;
        let mut hs = SaslHandshakeRequest::default();
        hs.mechanism = StrBytes::from_static_str("SCRAM-SHA-256");
        let hs = roundtrip(&mut s, 1, 1, &hs).await?;
        assert_eq!(hs.error_code, 0);
        let mut first = SaslAuthenticateRequest::default();
        first.auth_bytes = Bytes::from(format!("n,,n={CORRUPT_USER},r=e2enonce").into_bytes());
        let scram = tokio::time::timeout(answer_within, roundtrip(&mut s, 2, 2, &first))
            .await
            .map_err(|_| "SCRAM: client-first neither answered nor closed within 5 s")?
            .map_err(|e| format!("SCRAM: closed without an answer ({e}); expected server-first"))?;
        println!(
            "Step 3: SCRAM client-first answered with error {} and {:?}",
            scram.error_code,
            String::from_utf8_lossy(&scram.auth_bytes)
        );
        Ok::<_, Box<dyn std::error::Error>>((plain, scram))
    }
    .await
    .map_err(|e| e.to_string());
    db.execute("SELECT pg_kafka_drop_user($1)", &[&CORRUPT_USER])
        .await?;

    let (plain, scram) = outcome?;
    assert_eq!(
        plain.error_code,
        crate::error_codes::SASL_AUTHENTICATION_FAILED,
        "PLAIN with a corrupt stored credential fails authentication"
    );
    assert_eq!(
        scram.error_code, 0,
        "SCRAM answers server-first as for any user"
    );
    assert!(
        scram.auth_bytes.starts_with(b"r=e2enonce"),
        "server-first continues the client's nonce"
    );
    println!("✅ Test PASSED\n");
    Ok(())
}
