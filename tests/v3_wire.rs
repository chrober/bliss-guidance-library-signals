use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

#[test]
fn provider_reports_a_v3_manifest_with_local_signal_channels() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_bliss-guidance-library-signals"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    writeln!(stdin, "{}", json!({"type":"describe", "spi_version":3, "protocol":"bliss-guidance-jsonl-v3", "supported_scopes":["global"], "supported_host_policies":["bounded_influence"], "preparation_capabilities":[]})).unwrap();
    stdin.flush().unwrap();
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    let response: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(response["type"], "manifest");
    assert_eq!(response["spi_version"], 3);
    assert_eq!(response["provider_id"], "library-signals-guidance");
    assert!(response["channels"]
        .as_array()
        .unwrap()
        .iter()
        .any(|channel| channel["channel"] == "playcount"));
    drop(stdin);
    assert!(child.wait().unwrap().success());
}

#[test]
fn provider_scores_only_negotiated_channels_against_real_sqlite_data() {
    use sha2::{Digest, Sha256};
    let dir = std::env::temp_dir().join(format!(
        "guidance-v3-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let db_path = dir.join("history.sqlite");
    let db = rusqlite::Connection::open(&db_path).unwrap();
    db.execute_batch("CREATE TABLE tracks_persistent(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER, added INTEGER); INSERT INTO tracks_persistent VALUES ('track-a', 4, 800, 100), ('track-b', 9, 900, 200);").unwrap();
    drop(db);
    let artifact = dir.join("candidates.json");
    let bytes = serde_json::to_vec(&json!({"schema_version":1, "schema_identity":"eligible-candidate-identities-v1", "candidates":[{"candidate_id":"a", "lms_urlmd5":"track-a"},{"candidate_id":"b", "lms_urlmd5":"track-b"}]})).unwrap();
    std::fs::write(&artifact, &bytes).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_bliss-guidance-library-signals"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut exchange = |message: Value| -> Value {
        writeln!(stdin, "{message}").unwrap();
        stdin.flush().unwrap();
        let mut line = String::new();
        stdout.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    };
    let describe = exchange(
        json!({"type":"describe", "spi_version":3, "protocol":"bliss-guidance-jsonl-v3", "supported_scopes":["global"], "supported_host_policies":["bounded_influence"], "preparation_capabilities":[], "aggregation_capabilities":["bounded_signal_families_v1"]}),
    );
    assert_eq!(describe["type"], "manifest");
    let prepared = exchange(
        json!({"type":"prepare", "spi_version":3, "job_id":"test", "options":{"as_of_unix_seconds":1000}, "artifacts":[{"kind":"eligible-candidate-identities-v1", "path":artifact, "sha256":format!("{:x}", Sha256::digest(&bytes))}], "resources":[{"kind":"lms-persist-sqlite-v1", "path":db_path, "access":"read_only", "consistency":{"kind":"live"}}], "anchors":[], "selected_channels":[{"channel":"playcount", "policy":"bounded_influence", "weight":0.0}]}),
    );
    assert_eq!(prepared["type"], "prepared", "{prepared}");
    let scores = exchange(
        json!({"type":"score", "spi_version":3, "request_id":"r", "context":{"scope":"global"}, "candidates":[{"candidate_id":"a", "lms_urlmd5":"track-a"},{"candidate_id":"missing", "lms_urlmd5":"missing"}]}),
    );
    assert_eq!(scores["type"], "scores", "{scores}");
    let signals = scores["signals"].as_array().unwrap();
    assert!(!signals.is_empty());
    assert!(signals
        .iter()
        .all(|signal| signal["channel"] == "playcount" && signal["candidate_id"] == "a"));
    let failed = exchange(
        json!({"type":"prepare", "spi_version":3, "job_id":"bad", "options":{}, "artifacts":[{"kind":"eligible-candidate-identities-v1", "path":artifact, "sha256":"0".repeat(64)}], "resources":[{"kind":"lms-persist-sqlite-v1", "path":db_path, "access":"read_only", "consistency":{"kind":"live"}}], "anchors":[], "selected_channels":[{"channel":"playcount", "policy":"bounded_influence", "weight":0.0}]}),
    );
    assert_eq!(failed["type"], "error");
    let after_failure = exchange(
        json!({"type":"score", "spi_version":3, "request_id":"after-failure", "context":{"scope":"global"}, "candidates":[{"candidate_id":"a", "lms_urlmd5":"track-a"}]}),
    );
    assert_eq!(after_failure["type"], "error", "{after_failure}");
    assert_eq!(
        exchange(json!({"type":"close", "spi_version":3}))["type"],
        "closed"
    );
    drop(exchange);
    drop(stdin);
    drop(stdout);
    assert!(child.wait().unwrap().success());
    std::fs::remove_file(artifact).unwrap();
    std::fs::remove_file(db_path).unwrap();
    std::fs::remove_dir(dir).unwrap();
}
