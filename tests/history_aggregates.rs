use bliss_guidance_library_signals::{
    accumulate_catalogue, candidate_groups, ArtistIdentity, ListeningSource,
};
use bliss_guidance_library_signals::{HistoryAccumulator, TrackHistory};
use rusqlite::Connection;

#[test]
fn index_builder_cli_publishes_only_verified_sources_without_overwriting() {
    use sha2::{Digest, Sha256};
    use std::process::Command;
    let dir = std::env::temp_dir().join(format!(
        "credit-index-builder-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let identities = dir.join("identities.db");
    let db = Connection::open(&identities).unwrap();
    db.execute_batch("CREATE TABLE track_identity(database_file TEXT PRIMARY KEY,lms_track_id INTEGER,lms_urlmd5 TEXT); INSERT INTO track_identity VALUES('a',1,'a')").unwrap();
    drop(db);
    let bliss = dir.join("bliss.db");
    let db = Connection::open(&bliss).unwrap();
    db.execute_batch("CREATE TABLE TracksV2(File TEXT PRIMARY KEY,Artist TEXT); INSERT INTO TracksV2 VALUES('a','Artist')").unwrap();
    drop(db);
    let identities_hash = format!("{:x}", Sha256::digest(std::fs::read(&identities).unwrap()));
    let bliss_hash = format!("{:x}", Sha256::digest(std::fs::read(&bliss).unwrap()));
    let catalogue = dir.join("catalogue.db");
    let db = Connection::open(&catalogue).unwrap();
    db.execute_batch(
        "CREATE TABLE tracks(id INTEGER PRIMARY KEY,urlmd5 TEXT); INSERT INTO tracks VALUES(1,'a')",
    )
    .unwrap();
    drop(db);
    let catalogue_hash = format!("{:x}", Sha256::digest(std::fs::read(&catalogue).unwrap()));
    let output_path = dir.join("index.db");
    let run = |identity_hash: &str| {
        Command::new(env!("CARGO_BIN_EXE_bliss-guidance-library-signals"))
            .arg("build-exact-credit-index")
            .arg(&identities)
            .arg(identity_hash)
            .arg(&bliss)
            .arg(&bliss_hash)
            .arg(&catalogue)
            .arg(&catalogue_hash)
            .arg(&output_path)
            .output()
            .unwrap()
    };
    assert!(!run(&"0".repeat(64)).status.success());
    assert!(
        !output_path.exists(),
        "invalid source must not publish an index"
    );
    let mut wal_path = identities.as_os_str().to_os_string();
    wal_path.push("-wal");
    std::fs::write(&wal_path, b"unverified WAL").unwrap();
    assert!(
        !run(&identities_hash).status.success(),
        "unhashed source WAL must be rejected"
    );
    assert!(!output_path.exists());
    std::fs::remove_file(&wal_path).unwrap();
    let wrong_catalogue = dir.join("wrong-catalogue.db");
    let db = Connection::open(&wrong_catalogue).unwrap();
    db.execute_batch("CREATE TABLE tracks(id INTEGER PRIMARY KEY,urlmd5 TEXT); INSERT INTO tracks VALUES(1,'different')").unwrap();
    drop(db);
    let wrong_hash = format!(
        "{:x}",
        Sha256::digest(std::fs::read(&wrong_catalogue).unwrap())
    );
    let invalid = Command::new(env!("CARGO_BIN_EXE_bliss-guidance-library-signals"))
        .arg("build-exact-credit-index")
        .arg(&identities)
        .arg(&identities_hash)
        .arg(&bliss)
        .arg(&bliss_hash)
        .arg(&wrong_catalogue)
        .arg(&wrong_hash)
        .arg(&output_path)
        .output()
        .unwrap();
    assert!(
        !invalid.status.success(),
        "a snapshot for another catalogue cannot be published"
    );
    assert!(!output_path.exists());
    let result = run(&identities_hash);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(
        report["sha256"],
        format!("{:x}", Sha256::digest(std::fs::read(&output_path).unwrap()))
    );
    let index = Connection::open(&output_path).unwrap();
    let binding = bliss_guidance_library_signals::ExactCreditIndexIdentity {
        identity_snapshot: identities_hash.clone(),
        bliss_generation: bliss_hash.clone(),
        catalogue_generation: catalogue_hash.clone(),
    };
    bliss_guidance_library_signals::validate_exact_credit_index(&index, &binding).unwrap();
    drop(index);
    assert!(
        !run(&identities_hash).status.success(),
        "existing published index must not be overwritten"
    );
    let duplicate = run(&"0".repeat(64));
    assert!(
        String::from_utf8_lossy(&duplicate.stderr).contains("already exists"),
        "an existing destination should be rejected before rehashing source snapshots"
    );
    assert_eq!(
        report["sha256"],
        format!("{:x}", Sha256::digest(std::fs::read(&output_path).unwrap()))
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn concurrent_index_builders_publish_one_complete_file() {
    use sha2::{Digest, Sha256};
    use std::process::{Command, Stdio};
    let dir = std::env::temp_dir().join(format!(
        "credit-index-race-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let identities = dir.join("identities.db");
    let db = Connection::open(&identities).unwrap();
    db.execute_batch("CREATE TABLE track_identity(database_file TEXT PRIMARY KEY,lms_track_id INTEGER,lms_urlmd5 TEXT); INSERT INTO track_identity VALUES('a',1,'a')").unwrap();
    drop(db);
    let bliss = dir.join("bliss.db");
    let db = Connection::open(&bliss).unwrap();
    db.execute_batch("CREATE TABLE TracksV2(File TEXT PRIMARY KEY,Artist TEXT); INSERT INTO TracksV2 VALUES('a','Artist')").unwrap();
    drop(db);
    let identity_sha = format!("{:x}", Sha256::digest(std::fs::read(&identities).unwrap()));
    let bliss_sha = format!("{:x}", Sha256::digest(std::fs::read(&bliss).unwrap()));
    let catalogue = dir.join("catalogue.db");
    let db = Connection::open(&catalogue).unwrap();
    db.execute_batch(
        "CREATE TABLE tracks(id INTEGER PRIMARY KEY,urlmd5 TEXT); INSERT INTO tracks VALUES(1,'a')",
    )
    .unwrap();
    drop(db);
    let catalogue_sha = format!("{:x}", Sha256::digest(std::fs::read(&catalogue).unwrap()));
    let output = dir.join("index.db");
    let spawn = || {
        Command::new(env!("CARGO_BIN_EXE_bliss-guidance-library-signals"))
            .arg("build-exact-credit-index")
            .arg(&identities)
            .arg(&identity_sha)
            .arg(&bliss)
            .arg(&bliss_sha)
            .arg(&catalogue)
            .arg(&catalogue_sha)
            .arg(&output)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let first = spawn();
    let second = spawn();
    let results = [
        first.wait_with_output().unwrap(),
        second.wait_with_output().unwrap(),
    ];
    assert_eq!(results.iter().filter(|r| r.status.success()).count(), 1);
    let published = results.iter().find(|r| r.status.success()).unwrap();
    let report: serde_json::Value = serde_json::from_slice(&published.stdout).unwrap();
    assert_eq!(
        report["sha256"],
        format!("{:x}", Sha256::digest(std::fs::read(&output).unwrap()))
    );
    let index = Connection::open(&output).unwrap();
    bliss_guidance_library_signals::validate_exact_credit_index(
        &index,
        &bliss_guidance_library_signals::ExactCreditIndexIdentity {
            identity_snapshot: identity_sha,
            bliss_generation: bliss_sha,
            catalogue_generation: catalogue_sha,
        },
    )
    .unwrap();
    drop(index);
    assert!(!std::fs::read_dir(&dir).unwrap().any(|entry| entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .ends_with(".tmp")));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn exact_credit_index_rejects_stale_or_missing_source_identity() {
    let source = Connection::open_in_memory().unwrap();
    source.execute_batch("ATTACH ':memory:' AS identities; ATTACH ':memory:' AS bliss;
        CREATE TABLE identities.track_identity(database_file TEXT PRIMARY KEY, lms_track_id INTEGER);
        CREATE TABLE bliss.TracksV2(File TEXT PRIMARY KEY, Artist TEXT);
        INSERT INTO identities.track_identity VALUES('a',1);
        INSERT INTO bliss.TracksV2 VALUES('a','Artist');").unwrap();
    let mut index = Connection::open_in_memory().unwrap();
    let identity = bliss_guidance_library_signals::ExactCreditIndexIdentity {
        identity_snapshot: "identity-sha256-1".into(),
        bliss_generation: "bliss-generation-1".into(),
        catalogue_generation: "catalogue-1".into(),
    };
    assert!(
        bliss_guidance_library_signals::validate_exact_credit_index(&index, &identity).is_err(),
        "an unbound index must not be accepted"
    );
    bliss_guidance_library_signals::build_bound_exact_credit_index(&source, &mut index, &identity)
        .unwrap();
    assert!(bliss_guidance_library_signals::validate_exact_credit_index(&index, &identity).is_ok());
    let changed = bliss_guidance_library_signals::ExactCreditIndexIdentity {
        identity_snapshot: "identity-sha256-2".into(),
        ..identity.clone()
    };
    assert!(bliss_guidance_library_signals::validate_exact_credit_index(&index, &changed).is_err());
    let changed = bliss_guidance_library_signals::ExactCreditIndexIdentity {
        bliss_generation: "bliss-generation-2".into(),
        ..identity.clone()
    };
    assert!(bliss_guidance_library_signals::validate_exact_credit_index(&index, &changed).is_err());
    let changed = bliss_guidance_library_signals::ExactCreditIndexIdentity {
        catalogue_generation: "different-catalogue".into(),
        ..identity.clone()
    };
    assert!(
        bliss_guidance_library_signals::validate_exact_credit_index(&index, &changed).is_err(),
        "track IDs must not be reused against a different catalogue"
    );
}

#[test]
fn failed_index_build_does_not_leave_a_publishable_partial_index() {
    let source = Connection::open_in_memory().unwrap();
    let mut index = Connection::open_in_memory().unwrap();
    let identity = bliss_guidance_library_signals::ExactCreditIndexIdentity {
        identity_snapshot: "snapshot-1".into(),
        bliss_generation: "bliss-1".into(),
        catalogue_generation: "catalogue-1".into(),
    };
    assert!(
        bliss_guidance_library_signals::build_bound_exact_credit_index(
            &source, &mut index, &identity
        )
        .is_err()
    );
    let tables: i64 = index
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type='table'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(tables, 0);
    assert!(
        bliss_guidance_library_signals::validate_exact_credit_index(&index, &identity).is_err()
    );
}

#[test]
fn exact_credit_index_preserves_normalization_and_excludes_conflicts() {
    let source = Connection::open_in_memory().unwrap();
    source.execute_batch("ATTACH ':memory:' AS identities; ATTACH ':memory:' AS bliss;
        CREATE TABLE identities.track_identity(database_file TEXT PRIMARY KEY, lms_track_id INTEGER);
        CREATE TABLE bliss.TracksV2(File TEXT PRIMARY KEY, Artist TEXT);
        INSERT INTO identities.track_identity VALUES
            ('a',1),('b',2),('c',3),('d',3),('e',4),('f',4),('g',5),('h',6);
        INSERT INTO bliss.TracksV2 VALUES
            ('a','Artist A'),('b','Ａｒｔｉｓｔ　Ａ'),('c','Artist A'),('d','artist a'),
            ('e','Artist A'),('f','Artist B'),('g',' '),('h','Artist B');").unwrap();
    let mut index = Connection::open_in_memory().unwrap();
    let identity = bliss_guidance_library_signals::ExactCreditIndexIdentity {
        identity_snapshot: "snapshot-1".into(),
        bliss_generation: "bliss-1".into(),
        catalogue_generation: "catalogue-1".into(),
    };
    bliss_guidance_library_signals::build_bound_exact_credit_index(&source, &mut index, &identity)
        .unwrap();
    let mut query = index
        .prepare("SELECT track_id, credit FROM track_credit ORDER BY track_id")
        .unwrap();
    let rows: Vec<(i64, String)> = query
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(
        rows,
        vec![
            (1, "artist a".into()),
            (2, "artist a".into()),
            (3, "artist a".into()),
            (6, "artist b".into())
        ]
    );
}

#[test]
fn indexed_exact_credit_uses_current_history_and_candidate_groups() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("ATTACH ':memory:' AS history; ATTACH ':memory:' AS identities; ATTACH ':memory:' AS bliss;
        CREATE TABLE tracks(id INTEGER PRIMARY KEY, urlmd5 TEXT, album INTEGER, primary_artist INTEGER);
        CREATE TABLE history.tracks_persistent(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
        CREATE TABLE history.alternativeplaycount(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
        CREATE TABLE identities.track_identity(database_file TEXT PRIMARY KEY, lms_track_id INTEGER);
        CREATE TABLE bliss.TracksV2(File TEXT PRIMARY KEY, Artist TEXT);
        INSERT INTO tracks VALUES(1,'a',10,1),(2,'b',11,2),(3,'c',10,3),(4,'d',12,4);
        INSERT INTO identities.track_identity VALUES('a',1),('b',2),('c',3),('d',4);
        INSERT INTO bliss.TracksV2 VALUES('a','Artist A'),('b','artist a'),('c','Artist C'),('d','Artist D');
        INSERT INTO history.tracks_persistent VALUES('a',2,100),('b',3,200),('c',7,300),('d',11,400);
        INSERT INTO history.alternativeplaycount VALUES('a',5,110),('b',6,210),('c',8,310),('d',12,410);").unwrap();
    let mut index = Connection::open_in_memory().unwrap();
    let identity = bliss_guidance_library_signals::ExactCreditIndexIdentity {
        identity_snapshot: "snapshot-1".into(),
        bliss_generation: "bliss-1".into(),
        catalogue_generation: "catalogue-1".into(),
    };
    bliss_guidance_library_signals::build_bound_exact_credit_index(&db, &mut index, &identity)
        .unwrap();
    let candidates = vec!["a".to_owned()];
    let stale = bliss_guidance_library_signals::ExactCreditIndexIdentity {
        bliss_generation: "new-bliss".into(),
        ..identity.clone()
    };
    assert!(
        bliss_guidance_library_signals::accumulate_indexed_exact_credit(
            &db,
            &index,
            &stale,
            ListeningSource::Lyrion,
            &candidates,
        )
        .is_err(),
        "stale index must not produce guidance"
    );
    for (source, expected_artist, expected_album) in [
        (ListeningSource::Lyrion, 5, 9),
        (ListeningSource::AlternativePlayCount, 11, 13),
    ] {
        let totals = bliss_guidance_library_signals::accumulate_indexed_exact_credit(
            &db,
            &index,
            &identity,
            source,
            &candidates,
        )
        .unwrap();
        let groups = totals.exact_candidate_groups(&candidates);
        assert_eq!(
            totals.artist(groups["a"].artists[0]).unwrap().playcount_sum,
            expected_artist
        );
        assert_eq!(totals.album(10).unwrap().playcount_sum, expected_album);
        assert!(totals.album(12).is_none());
    }
    db.execute(
        "UPDATE history.tracks_persistent SET playCount=20 WHERE urlmd5='b'",
        [],
    )
    .unwrap();
    let totals = bliss_guidance_library_signals::accumulate_indexed_exact_credit(
        &db,
        &index,
        &identity,
        ListeningSource::Lyrion,
        &candidates,
    )
    .unwrap();
    let groups = totals.exact_candidate_groups(&candidates);
    assert_eq!(
        totals.artist(groups["a"].artists[0]).unwrap().playcount_sum,
        22,
        "reusing identity index must not freeze listening history"
    );
}

#[test]
fn indexed_exact_credit_works_with_provider_attached_catalogue_layout() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("ATTACH ':memory:' AS catalogue; ATTACH ':memory:' AS identities; ATTACH ':memory:' AS bliss;
        CREATE TABLE catalogue.tracks(id INTEGER PRIMARY KEY, urlmd5 TEXT, album INTEGER);
        CREATE TABLE tracks_persistent(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
        CREATE TABLE identities.track_identity(database_file TEXT PRIMARY KEY, lms_track_id INTEGER);
        CREATE TABLE bliss.TracksV2(File TEXT PRIMARY KEY, Artist TEXT);
        INSERT INTO catalogue.tracks VALUES(1,'a',10),(2,'b',11);
        INSERT INTO identities.track_identity VALUES('a',1),('b',2);
        INSERT INTO bliss.TracksV2 VALUES('a','Artist A'),('b','Artist A');
        INSERT INTO tracks_persistent VALUES('a',2,100),('b',3,200);").unwrap();
    let mut index = Connection::open_in_memory().unwrap();
    let identity = bliss_guidance_library_signals::ExactCreditIndexIdentity {
        identity_snapshot: "snapshot-1".into(),
        bliss_generation: "bliss-1".into(),
        catalogue_generation: "catalogue-1".into(),
    };
    bliss_guidance_library_signals::build_bound_exact_credit_index(&db, &mut index, &identity)
        .unwrap();
    let urls = vec!["a".to_owned()];
    let totals = bliss_guidance_library_signals::accumulate_indexed_attached_catalogue(
        &db,
        &index,
        &identity,
        ListeningSource::Lyrion,
        &urls,
    )
    .unwrap();
    let groups = totals.exact_candidate_groups(&urls);
    assert_eq!(
        totals.artist(groups["a"].artists[0]).unwrap().playcount_sum,
        5
    );
    assert_eq!(totals.album(10).unwrap().playcount_sum, 2);
}

#[test]
fn exact_credit_does_not_infer_artist_for_ambiguous_track_mappings() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("ATTACH ':memory:' AS history; ATTACH ':memory:' AS identities; ATTACH ':memory:' AS bliss;
        CREATE TABLE tracks(id INTEGER PRIMARY KEY, urlmd5 TEXT, album INTEGER, primary_artist INTEGER);
        CREATE TABLE contributor_track(track INTEGER, contributor INTEGER, role INTEGER);
        CREATE TABLE history.tracks_persistent(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
        CREATE TABLE identities.track_identity(database_file TEXT PRIMARY KEY, lms_track_id INTEGER);
        CREATE TABLE bliss.TracksV2(File TEXT PRIMARY KEY, Artist TEXT);
        INSERT INTO tracks VALUES(1,'a',10,1),(2,'b',10,1);
        INSERT INTO history.tracks_persistent VALUES('a',3,100),('b',5,200);
        INSERT INTO identities.track_identity VALUES('a1',1),('a2',1),('b1',2);
        INSERT INTO bliss.TracksV2 VALUES('a1','Artist A'),('a2','Artist B'),('b1','Artist A');").unwrap();
    let urls = vec!["a".to_owned(), "b".to_owned()];
    let totals = bliss_guidance_library_signals::accumulate_selected_catalogue(
        &db,
        ListeningSource::Lyrion,
        ArtistIdentity::ExactBlissCredit,
        &urls,
    )
    .unwrap();
    let groups = totals.exact_candidate_groups(&urls);
    assert!(
        groups["a"].artists.is_empty(),
        "conflicting file credits cannot identify one artist"
    );
    assert_eq!(
        totals.artist(groups["b"].artists[0]).unwrap().playcount_sum,
        5,
        "ambiguous track history must not be attributed to either credit"
    );
    assert_eq!(
        totals.album(10).unwrap().playcount_sum,
        8,
        "album history is unaffected"
    );
    db.execute(
        "UPDATE bliss.TracksV2 SET Artist='artist a' WHERE File='a2'",
        [],
    )
    .unwrap();
    let matching = bliss_guidance_library_signals::accumulate_selected_catalogue(
        &db,
        ListeningSource::Lyrion,
        ArtistIdentity::ExactBlissCredit,
        &urls,
    )
    .unwrap();
    let groups = matching.exact_candidate_groups(&urls);
    assert_eq!(
        matching
            .artist(groups["a"].artists[0])
            .unwrap()
            .playcount_sum,
        8,
        "duplicate files with the same normalized credit count only once"
    );
}

#[test]
fn selected_exact_credit_matches_full_aggregation_for_apc_and_unicode() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("ATTACH ':memory:' AS history; ATTACH ':memory:' AS identities; ATTACH ':memory:' AS bliss;
        CREATE TABLE tracks(id INTEGER PRIMARY KEY, urlmd5 TEXT, album INTEGER, primary_artist INTEGER);
        CREATE TABLE contributor_track(track INTEGER, contributor INTEGER, role INTEGER);
        CREATE TABLE history.tracks_persistent(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
        CREATE TABLE history.alternativeplaycount(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
        CREATE TABLE identities.track_identity(database_file TEXT PRIMARY KEY, lms_track_id INTEGER);
        CREATE TABLE bliss.TracksV2(File TEXT PRIMARY KEY, Artist TEXT);
        INSERT INTO tracks VALUES(1,'a',10,1),(2,'b',11,2),(3,'c',12,3);
        INSERT INTO history.alternativeplaycount VALUES('a',3,100),('b',5,200),('c',20,300);
        INSERT INTO identities.track_identity VALUES('a1',1),('b1',2),('c1',3);
        INSERT INTO bliss.TracksV2 VALUES('a1','Artist A'),('b1','Ａｒｔｉｓｔ Ａ'),('c1','Artist C');").unwrap();
    let all = accumulate_catalogue(
        &db,
        ListeningSource::AlternativePlayCount,
        ArtistIdentity::ExactBlissCredit,
    )
    .unwrap();
    let urls = vec!["a".to_owned()];
    let selected = bliss_guidance_library_signals::accumulate_selected_catalogue(
        &db,
        ListeningSource::AlternativePlayCount,
        ArtistIdentity::ExactBlissCredit,
        &urls,
    )
    .unwrap();
    let groups = selected.exact_candidate_groups(&urls);
    let artist = groups["a"].artists[0];
    assert_eq!(selected.artist(artist), all.artist(artist));
    assert_eq!(selected.artist(artist).unwrap().playcount_sum, 8);
    assert_eq!(selected.artist(artist).unwrap().last_played, Some(200));
    assert_eq!(selected.album(10), all.album(10));
    assert!(selected.album(12).is_none());
}

#[test]
fn exact_credit_supports_more_selected_albums_than_sqlite_parameter_limit() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("ATTACH ':memory:' AS history; ATTACH ':memory:' AS identities; ATTACH ':memory:' AS bliss;
        CREATE TABLE tracks(id INTEGER PRIMARY KEY, urlmd5 TEXT, album INTEGER, primary_artist INTEGER);
        CREATE INDEX tracks_url_idx ON tracks(urlmd5);
        CREATE TABLE contributor_track(track INTEGER, contributor INTEGER, role INTEGER);
        CREATE TABLE history.tracks_persistent(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
        CREATE TABLE identities.track_identity(lms_track_id INTEGER, database_file TEXT);
        CREATE TABLE bliss.TracksV2(File TEXT PRIMARY KEY, Artist TEXT);
        WITH RECURSIVE ids(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM ids WHERE n<1001)
        INSERT INTO tracks SELECT n, printf('track-%d', n), n, 1 FROM ids;
        INSERT INTO tracks VALUES(1002, 'unselected', 1002, 1);
        INSERT INTO history.tracks_persistent VALUES('track-1001', 7, 10);
        INSERT INTO identities.track_identity VALUES(1001, 'test.flac');
        INSERT INTO bliss.TracksV2 VALUES('test.flac', 'Artist');").unwrap();
    // Simulate a valid SQLite build with a smaller host-variable limit.
    unsafe {
        rusqlite::ffi::sqlite3_limit(
            db.handle(),
            rusqlite::ffi::SQLITE_LIMIT_VARIABLE_NUMBER,
            1000,
        )
    };
    let urls = (1..=1001).map(|n| format!("track-{n}")).collect::<Vec<_>>();
    let totals = bliss_guidance_library_signals::accumulate_selected_catalogue(
        &db,
        ListeningSource::Lyrion,
        ArtistIdentity::ExactBlissCredit,
        &urls,
    )
    .expect("a large candidate inventory must not exceed SQLite's host-variable limit");
    assert_eq!(totals.album(1001).unwrap().playcount_sum, 7);
    assert!(
        totals.album(1002).is_none(),
        "the scan does not retain unselected albums"
    );
}

#[test]
fn exact_credit_uses_bliss_credit_and_not_lyrion_primary_artist() {
    use sha2::{Digest, Sha256};
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};
    let dir = std::env::temp_dir().join(format!(
        "exact-credit-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let catalogue = dir.join("catalogue.db");
    let db = Connection::open(&catalogue).unwrap();
    db.execute_batch("CREATE TABLE tracks(id INTEGER PRIMARY KEY,urlmd5 TEXT,album INTEGER,primary_artist INTEGER); CREATE TABLE contributors(id INTEGER PRIMARY KEY,musicbrainz_id TEXT); CREATE TABLE contributor_track(track INTEGER,contributor INTEGER,role INTEGER); INSERT INTO tracks VALUES(1,'a',10,1),(2,'b',10,2),(3,'c',11,1),(4,'d',10,4);").unwrap();
    drop(db);
    let history = dir.join("history.db");
    let db = Connection::open(&history).unwrap();
    db.execute_batch("CREATE TABLE tracks_persistent(urlmd5 TEXT PRIMARY KEY,playCount INTEGER,lastPlayed INTEGER,added INTEGER); INSERT INTO tracks_persistent VALUES('a',2,100,0),('b',3,200,0),('c',11,300,0),('d',5,400,0);").unwrap();
    drop(db);
    let identities = dir.join("identities.db");
    let db = Connection::open(&identities).unwrap();
    db.execute_batch("CREATE TABLE track_identity(lms_track_id INTEGER, database_file TEXT); INSERT INTO track_identity VALUES(1,'a.flac'),(2,'b.flac'),(3,'c.flac');").unwrap();
    drop(db);
    let bliss = dir.join("bliss.db");
    let db = Connection::open(&bliss).unwrap();
    db.execute_batch("CREATE TABLE TracksV2(File TEXT PRIMARY KEY,Artist TEXT); INSERT INTO TracksV2 VALUES('a.flac','An Artist & Guest'),('b.flac','Ａｎ artist & guest'),('c.flac','An Artist');").unwrap();
    drop(db);
    let artifact = dir.join("candidates.json");
    let bytes = serde_json::to_vec(&serde_json::json!({"schema_version":1,"schema_identity":"eligible-candidate-identities-v1","candidates":[{"candidate_id":"one","lms_urlmd5":"a"}]})).unwrap();
    std::fs::write(&artifact, &bytes).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_bliss-guidance-library-signals"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut exchange = |request: serde_json::Value| -> serde_json::Value {
        writeln!(input, "{request}").unwrap();
        input.flush().unwrap();
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    };
    let manifest = exchange(
        serde_json::json!({"type":"describe","spi_version":3,"protocol":"bliss-guidance-jsonl-v3","supported_scopes":["global"],"supported_host_policies":["bounded_influence"],"preparation_capabilities":[],"aggregation_capabilities":["bounded_signal_families_v1"]}),
    );
    assert_eq!(manifest["type"], "manifest");
    let invalid = exchange(
        serde_json::json!({"type":"prepare","spi_version":3,"job_id":"invalid",
        "options":{"aggregate_identity_mode":"exact_bliss_credit","as_of_unix_seconds":1000},
        "artifacts":[{"kind":"eligible-candidate-identities-v1","path":artifact,"sha256":format!("{:x}",Sha256::digest(&bytes))},
            {"kind":"lyrion-track-identities-v1","path":identities,"sha256":"0".repeat(64)}],
        "resources":[{"kind":"lms-persist-sqlite-v1","path":history,"access":"read_only","consistency":{"kind":"live"}},
            {"kind":"lms-catalogue-sqlite-v1","path":catalogue,"access":"read_only","consistency":{"kind":"live"}},
            {"kind":"lyrion-track-identities-sqlite-v1","path":identities,"access":"read_only","consistency":{"kind":"live"}},
            {"kind":"bliss-analysis-sqlite-v1","path":bliss,"access":"read_only","consistency":{"kind":"live"}}],"anchors":[],"selected_channels":[{"channel":"playcount","policy":"bounded_influence","weight":0.5},{"channel":"album_playcount","policy":"bounded_influence","weight":0.5},{"channel":"artist_playcount","policy":"bounded_influence","weight":0.5},{"channel":"last_played","policy":"bounded_influence","weight":0.5},{"channel":"album_last_played","policy":"bounded_influence","weight":0.5},{"channel":"artist_last_played","policy":"bounded_influence","weight":0.5},{"channel":"library_age","policy":"bounded_influence","weight":0.5}]}),
    );
    assert_eq!(
        invalid["type"], "error",
        "identity snapshot must be hash verified"
    );
    let identity_sha = format!("{:x}", Sha256::digest(std::fs::read(&identities).unwrap()));
    let prepared = exchange(
        serde_json::json!({"type":"prepare","spi_version":3,"job_id":"fixture",
        "options":{"aggregate_identity_mode":"exact_bliss_credit","as_of_unix_seconds":1000},
        "artifacts":[{"kind":"eligible-candidate-identities-v1","path":artifact,"sha256":format!("{:x}",Sha256::digest(&bytes))},
            {"kind":"lyrion-track-identities-v1","path":identities,"sha256":identity_sha}],
        "resources":[{"kind":"lms-persist-sqlite-v1","path":history,"access":"read_only","consistency":{"kind":"live"}},
            {"kind":"lms-catalogue-sqlite-v1","path":catalogue,"access":"read_only","consistency":{"kind":"live"}},
            {"kind":"lyrion-track-identities-sqlite-v1","path":identities,"access":"read_only","consistency":{"kind":"live"}},
            {"kind":"bliss-analysis-sqlite-v1","path":bliss,"access":"read_only","consistency":{"kind":"live"}}],"anchors":[],"selected_channels":[{"channel":"playcount","policy":"bounded_influence","weight":0.5},{"channel":"album_playcount","policy":"bounded_influence","weight":0.5},{"channel":"artist_playcount","policy":"bounded_influence","weight":0.5},{"channel":"last_played","policy":"bounded_influence","weight":0.5},{"channel":"album_last_played","policy":"bounded_influence","weight":0.5},{"channel":"artist_last_played","policy":"bounded_influence","weight":0.5},{"channel":"library_age","policy":"bounded_influence","weight":0.5}]}),
    );
    assert_eq!(prepared["type"], "prepared", "{prepared}");
    let scored = exchange(
        serde_json::json!({"type":"score","spi_version":3,"request_id":"one",
        "context":{"scope":"global","left_anchor_id":null,"right_anchor_id":null,"context_track_ids":[]},
        "candidates":[{"candidate_id":"one","lms_urlmd5":"a"}]}),
    );
    let artist = scored["signals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|signal| signal["channel"] == "artist_playcount")
        .unwrap();
    assert_eq!(
        artist["observation"]["playcount_sum"], 5,
        "the two matching Bliss credits are grouped even with different Lyrion primary artists"
    );
    let album = scored["signals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|signal| signal["channel"] == "album_playcount")
        .unwrap();
    assert_eq!(
        album["observation"]["playcount_sum"], 10,
        "album history includes tracks absent from the Bliss identity snapshot"
    );
    let source = Connection::open_in_memory().unwrap();
    source
        .execute(
            "ATTACH DATABASE ?1 AS identities",
            [identities.to_str().unwrap()],
        )
        .unwrap();
    source
        .execute("ATTACH DATABASE ?1 AS bliss", [bliss.to_str().unwrap()])
        .unwrap();
    let index_path = dir.join("index.db");
    let mut index = Connection::open(&index_path).unwrap();
    let bliss_sha = format!("{:x}", Sha256::digest(std::fs::read(&bliss).unwrap()));
    let binding = bliss_guidance_library_signals::ExactCreditIndexIdentity {
        identity_snapshot: identity_sha.clone(),
        bliss_generation: bliss_sha.clone(),
        catalogue_generation: format!("{:x}", Sha256::digest(std::fs::read(&catalogue).unwrap())),
    };
    bliss_guidance_library_signals::build_bound_exact_credit_index(&source, &mut index, &binding)
        .unwrap();
    drop(index);
    let index_sha = format!("{:x}", Sha256::digest(std::fs::read(&index_path).unwrap()));
    let indexed_prepared = exchange(
        serde_json::json!({"type":"prepare","spi_version":3,"job_id":"indexed",
        "options":{"aggregate_identity_mode":"exact_bliss_credit","as_of_unix_seconds":1000},
        "artifacts":[{"kind":"eligible-candidate-identities-v1","path":artifact,"sha256":format!("{:x}",Sha256::digest(&bytes))},
            {"kind":"lyrion-track-identities-v1","path":identities,"sha256":identity_sha},
            {"kind":"bliss-analysis-snapshot-v1","path":bliss,"sha256":bliss_sha},
            {"kind":"lms-catalogue-snapshot-v1","path":catalogue,"sha256":format!("{:x}", Sha256::digest(std::fs::read(&catalogue).unwrap()))},
            {"kind":"exact-credit-index-v1","path":index_path,"sha256":index_sha}],
        "resources":[{"kind":"lms-persist-sqlite-v1","path":history,"access":"read_only","consistency":{"kind":"live"}},
            {"kind":"lms-catalogue-sqlite-v1","path":catalogue,"access":"read_only","consistency":{"kind":"live"}},
            {"kind":"lyrion-track-identities-sqlite-v1","path":identities,"access":"read_only","consistency":{"kind":"live"}},
            {"kind":"bliss-analysis-sqlite-v1","path":bliss,"access":"read_only","consistency":{"kind":"live"}}],"anchors":[],"selected_channels":[{"channel":"playcount","policy":"bounded_influence","weight":0.5},{"channel":"album_playcount","policy":"bounded_influence","weight":0.5},{"channel":"artist_playcount","policy":"bounded_influence","weight":0.5},{"channel":"last_played","policy":"bounded_influence","weight":0.5},{"channel":"album_last_played","policy":"bounded_influence","weight":0.5},{"channel":"artist_last_played","policy":"bounded_influence","weight":0.5},{"channel":"library_age","policy":"bounded_influence","weight":0.5}]}),
    );
    assert_eq!(indexed_prepared["type"], "prepared", "{indexed_prepared}");
    let indexed_scored = exchange(
        serde_json::json!({"type":"score","spi_version":3,"request_id":"indexed",
        "context":{"scope":"global","left_anchor_id":null,"right_anchor_id":null,"context_track_ids":[]},
        "candidates":[{"candidate_id":"one","lms_urlmd5":"a"}]}),
    );
    assert_eq!(
        indexed_scored["signals"], scored["signals"],
        "indexed and original protocol scores match"
    );
    drop(source);
    let closed = exchange(serde_json::json!({"type":"close","spi_version":3}));
    assert_eq!(closed["type"], "closed");
    drop(input);
    drop(output);
    assert!(child.wait().unwrap().success());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn native_jsonl_session_returns_candidate_scoped_aggregate_observations() {
    use sha2::{Digest, Sha256};
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};
    let dir = std::env::temp_dir().join(format!(
        "library signals #{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let catalogue = dir.join("catalogue.sqlite");
    let history = dir.join("history #1.sqlite");
    let db = Connection::open(&catalogue).unwrap();
    db.execute_batch("CREATE TABLE tracks(id INTEGER PRIMARY KEY, urlmd5 TEXT, album INTEGER, primary_artist INTEGER); CREATE TABLE contributors(id INTEGER PRIMARY KEY, musicbrainz_id TEXT); CREATE TABLE contributor_track(track INTEGER, contributor INTEGER, role INTEGER); INSERT INTO tracks VALUES (1,'a',10,1),(2,'b',10,1); INSERT INTO contributor_track VALUES (1,1,1),(2,1,1);").unwrap();
    drop(db);
    let db = Connection::open(&history).unwrap();
    db.execute_batch("CREATE TABLE tracks_persistent(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER, added INTEGER); INSERT INTO tracks_persistent VALUES ('a',2,100,1),('b',3,200,1);").unwrap();
    drop(db);
    let artifact = dir.join("identities.json");
    let json = serde_json::json!({"schema_version":1,"schema_identity":"eligible-candidate-identities-v1","candidates":[{"candidate_id":"a-id","lms_urlmd5":"a"}]});
    let bytes = serde_json::to_vec(&json).unwrap();
    std::fs::write(&artifact, &bytes).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_bliss-guidance-library-signals"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut exchange = |request: serde_json::Value| -> serde_json::Value {
        writeln!(input, "{request}").unwrap();
        input.flush().unwrap();
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    };
    let manifest = exchange(
        serde_json::json!({"type":"describe","spi_version":3,"protocol":"bliss-guidance-jsonl-v3","supported_scopes":["global"],"supported_host_policies":["bounded_influence"],"preparation_capabilities":[],"aggregation_capabilities":["bounded_signal_families_v1"]}),
    );
    assert_eq!(manifest["type"], "manifest");
    let prepared = exchange(
        serde_json::json!({"type":"prepare","spi_version":3,"job_id":"fixture","options":{"aggregate_identity_mode":"shared_artist","as_of_unix_seconds":1000},"artifacts":[{"kind":"eligible-candidate-identities-v1","path":artifact,"sha256":format!("{:x}",Sha256::digest(&bytes))}],"resources":[{"kind":"lms-persist-sqlite-v1","path":history,"access":"read_only","consistency":{"kind":"live"}},{"kind":"lms-catalogue-sqlite-v1","path":catalogue,"access":"read_only","consistency":{"kind":"live"}}],"anchors":[],"selected_channels":[{"channel":"playcount","policy":"bounded_influence","weight":0.5},{"channel":"album_playcount","policy":"bounded_influence","weight":0.5},{"channel":"artist_playcount","policy":"bounded_influence","weight":0.5},{"channel":"last_played","policy":"bounded_influence","weight":0.5},{"channel":"album_last_played","policy":"bounded_influence","weight":0.5},{"channel":"artist_last_played","policy":"bounded_influence","weight":0.5},{"channel":"library_age","policy":"bounded_influence","weight":0.5}]}),
    );
    assert_eq!(prepared["type"], "prepared", "{prepared}");
    let scored = exchange(
        serde_json::json!({"type":"score","spi_version":3,"request_id":"one","context":{"scope":"global","left_anchor_id":null,"right_anchor_id":null,"context_track_ids":[]},"candidates":[{"candidate_id":"a-id","lms_urlmd5":"a"}]}),
    );
    assert_eq!(scored["type"], "scores", "{scored}");
    let signals = scored["signals"].as_array().unwrap();
    let album = signals
        .iter()
        .find(|signal| signal["channel"] == "album_playcount")
        .unwrap();
    assert_eq!(album["observation"]["playcount_sum"], 5);
    assert_eq!(
        album["observation"]["guidance_family_v1"],
        "listening_playcount"
    );
    assert!(signals
        .iter()
        .all(|signal| signal["candidate_id"] == "a-id"));
    let closed = exchange(serde_json::json!({"type":"close","spi_version":3}));
    assert_eq!(closed["type"], "closed");
    drop(input);
    drop(output);
    assert!(child.wait().unwrap().success());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
#[ignore = "synthetic 200k-track performance measurement"]
fn benchmark_catalogue_aggregation_on_200k_tracks() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("ATTACH DATABASE ':memory:' AS history;
      CREATE TABLE tracks(id INTEGER PRIMARY KEY, urlmd5 TEXT, album INTEGER, primary_artist INTEGER);
      CREATE TABLE contributors(id INTEGER PRIMARY KEY, musicbrainz_id TEXT);
      CREATE TABLE contributor_track(track INTEGER, contributor INTEGER, role INTEGER);
      CREATE INDEX contributor_track_by_track ON contributor_track(track);
      CREATE INDEX contributor_track_by_contributor ON contributor_track(contributor);
      CREATE INDEX track_by_album ON tracks(album);
      CREATE INDEX track_by_urlmd5 ON tracks(urlmd5);
      CREATE TABLE history.tracks_persistent(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
      WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<200000)
      INSERT INTO tracks SELECT x, printf('file-%06d', x), (x-1)/12+1, (x-1)/200+1 FROM n;
      INSERT INTO contributor_track SELECT id, primary_artist, 1 FROM tracks;
      INSERT INTO history.tracks_persistent SELECT urlmd5, id%50, id*100 FROM tracks;").unwrap();
    let start = std::time::Instant::now();
    let totals =
        accumulate_catalogue(&db, ListeningSource::Lyrion, ArtistIdentity::SharedArtist).unwrap();
    eprintln!("200k catalogue aggregation elapsed: {:?}", start.elapsed());
    assert_eq!(totals.album(1).unwrap().track_count, 12);
    assert_eq!(totals.artist(1).unwrap().track_count, 200);
    let urls: Vec<String> = (1..=20)
        .map(|index| format!("file-{:06}", index * 10000))
        .collect();
    let started = std::time::Instant::now();
    let selected = bliss_guidance_library_signals::accumulate_selected_catalogue(
        &db,
        ListeningSource::Lyrion,
        ArtistIdentity::SharedArtist,
        &urls,
    )
    .unwrap();
    eprintln!(
        "200k catalogue, 20 candidate aggregation elapsed: {:?}",
        started.elapsed()
    );
    assert_eq!(selected.album(834), totals.album(834));
    db.execute_batch(
        "ATTACH DATABASE ':memory:' AS identities;
      ATTACH DATABASE ':memory:' AS bliss;
      CREATE TABLE identities.track_identity(database_file TEXT PRIMARY KEY,lms_track_id INTEGER);
      CREATE TABLE bliss.TracksV2(File TEXT PRIMARY KEY,Artist TEXT);
      INSERT INTO identities.track_identity SELECT urlmd5,id FROM tracks;
      INSERT INTO bliss.TracksV2 SELECT urlmd5,printf('Artist %d',primary_artist) FROM tracks;",
    )
    .unwrap();
    let started = std::time::Instant::now();
    let exact = bliss_guidance_library_signals::accumulate_selected_catalogue(
        &db,
        ListeningSource::Lyrion,
        ArtistIdentity::ExactBlissCredit,
        &urls,
    )
    .unwrap();
    let exact_elapsed = started.elapsed();
    eprintln!(
        "200k catalogue, exact credit, 20 candidate aggregation elapsed: {:?}",
        exact_elapsed
    );
    if let Ok(limit_ms) = std::env::var("BLISS_EXACT_CREDIT_BENCH_LIMIT_MS") {
        let limit = std::time::Duration::from_millis(limit_ms.parse().unwrap());
        assert!(
            exact_elapsed < limit,
            "exact-credit aggregation exceeded the experimental local performance target"
        );
    }
    assert_eq!(exact.album(834), totals.album(834));
    let mut index = Connection::open_in_memory().unwrap();
    let index_started = std::time::Instant::now();
    let identity = bliss_guidance_library_signals::ExactCreditIndexIdentity {
        identity_snapshot: "snapshot-1".into(),
        bliss_generation: "bliss-1".into(),
        catalogue_generation: "catalogue-1".into(),
    };
    bliss_guidance_library_signals::build_bound_exact_credit_index(&db, &mut index, &identity)
        .unwrap();
    eprintln!(
        "200k catalogue, exact-credit index build elapsed: {:?}",
        index_started.elapsed()
    );
    let indexed_started = std::time::Instant::now();
    let indexed = bliss_guidance_library_signals::accumulate_indexed_exact_credit(
        &db,
        &index,
        &identity,
        ListeningSource::Lyrion,
        &urls,
    )
    .unwrap();
    eprintln!(
        "200k catalogue, indexed exact-credit aggregation elapsed: {:?}",
        indexed_started.elapsed()
    );
    assert_eq!(indexed.album(834), exact.album(834));
    let exact_groups = exact.exact_candidate_groups(&urls);
    let indexed_groups = indexed.exact_candidate_groups(&urls);
    for url in &urls {
        assert_eq!(
            indexed.artist(indexed_groups[url].artists[0]),
            exact.artist(exact_groups[url].artists[0])
        );
    }
    let cached = exact.exact_candidate_groups(&urls);
    assert_eq!(
        cached.len(),
        urls.len(),
        "prepared candidates have cached exact-credit identities"
    );
    assert!(
        exact
            .exact_candidate_groups(&["not-admitted".into()])
            .is_empty(),
        "tracks outside the frozen eligible inventory do not acquire a cached identity"
    );
}

#[test]
fn contributors_with_the_same_musicbrainz_artist_id_share_history_without_requiring_mbids() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("ATTACH DATABASE ':memory:' AS history;
      CREATE TABLE tracks(id INTEGER PRIMARY KEY, urlmd5 TEXT, album INTEGER, primary_artist INTEGER);
      CREATE TABLE contributors(id INTEGER PRIMARY KEY, musicbrainz_id TEXT);
      CREATE TABLE contributor_track(track INTEGER, contributor INTEGER, role INTEGER);
      CREATE TABLE history.tracks_persistent(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
      INSERT INTO contributors VALUES (1,'ABC-123'),(2,'abc-123'),(3,NULL);
      INSERT INTO tracks VALUES (1,'a',10,1),(2,'b',11,2),(3,'c',12,3);
      INSERT INTO history.tracks_persistent VALUES ('a',2,10),('b',3,20),('c',4,30);").unwrap();
    let totals =
        accumulate_catalogue(&db, ListeningSource::Lyrion, ArtistIdentity::SharedArtist).unwrap();
    assert_eq!(totals.artist(1).unwrap().playcount_sum, 5);
    assert_eq!(totals.artist(2).unwrap().playcount_sum, 5);
    assert_eq!(totals.canonical_artist(1), totals.canonical_artist(2));
    assert_eq!(totals.artist(3).unwrap().playcount_sum, 4);
}

#[test]
fn catalogue_and_persistent_history_join_preserves_coverage_and_roles() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("ATTACH DATABASE ':memory:' AS history;
      CREATE TABLE tracks(id INTEGER PRIMARY KEY, urlmd5 TEXT, album INTEGER, primary_artist INTEGER);
      CREATE TABLE contributors(id INTEGER PRIMARY KEY, musicbrainz_id TEXT);
      CREATE TABLE contributor_track(track INTEGER, contributor INTEGER, role INTEGER);
      CREATE TABLE history.tracks_persistent(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
      CREATE TABLE history.alternativeplaycount(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
      INSERT INTO tracks VALUES (1,'a',10,1),(2,'b',10,2),(3,'c',11,3),(4,'nulls',10,4);
      INSERT INTO contributor_track VALUES (1,1,1),(1,1,6),(1,2,6),(1,9,2),(2,2,1);
      INSERT INTO history.tracks_persistent VALUES ('a',3,100),('b',2,200),('nulls',NULL,NULL);
      INSERT INTO history.alternativeplaycount VALUES ('a',7,300),('c',4,400);").unwrap();
    let lyrion =
        accumulate_catalogue(&db, ListeningSource::Lyrion, ArtistIdentity::SharedArtist).unwrap();
    assert_eq!(lyrion.album(10).unwrap().playcount_sum, 5);
    assert_eq!(lyrion.album(10).unwrap().track_count, 3);
    assert_eq!(
        lyrion.album(10).unwrap().known_playcounts,
        2,
        "SQL NULL counts remain unknown instead of being counted as zero"
    );
    assert_eq!(
        lyrion.album(10).unwrap().known_last_played,
        2,
        "SQL NULL timestamps remain unknown instead of being counted as never played"
    );
    assert_eq!(lyrion.artist(1).unwrap().track_count, 1);
    assert_eq!(lyrion.artist(2).unwrap().playcount_sum, 5);
    assert!(lyrion.artist(9).is_none());
    assert_eq!(lyrion.album(11).unwrap().known_playcounts, 0);
    let primary =
        accumulate_catalogue(&db, ListeningSource::Lyrion, ArtistIdentity::PrimaryArtist).unwrap();
    assert_eq!(primary.artist(2).unwrap().playcount_sum, 2);
    let apc = accumulate_catalogue(
        &db,
        ListeningSource::AlternativePlayCount,
        ArtistIdentity::SharedArtist,
    )
    .unwrap();
    assert_eq!(
        (
            apc.album(10).unwrap().playcount_sum,
            apc.album(10).unwrap().known_playcounts
        ),
        (7, 1)
    );
    assert_eq!(apc.album(10).unwrap().last_played, Some(300));
    assert_eq!(
        apc.album(11).unwrap().playcount_sum,
        4,
        "APC history is available independently of a Lyrion persistent row"
    );
    assert_eq!(apc.album(11).unwrap().last_played, Some(400));
    let groups = candidate_groups(
        &db,
        &["a".into(), "b".into(), "missing".into()],
        ArtistIdentity::SharedArtist,
    )
    .unwrap();
    assert_eq!(groups["a"].album, Some(10));
    assert_eq!(groups["a"].artists, vec![1, 2]);
    assert!(!groups.contains_key("missing"));
    let primary_groups =
        candidate_groups(&db, &["a".into()], ArtistIdentity::PrimaryArtist).unwrap();
    assert_eq!(primary_groups["a"].artists, vec![1]);
}

#[test]
fn candidate_scoped_aggregation_preserves_full_album_and_artist_totals() {
    use bliss_guidance_library_signals::accumulate_selected_catalogue;
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("ATTACH DATABASE ':memory:' AS history;
      CREATE TABLE tracks(id INTEGER PRIMARY KEY, urlmd5 TEXT, album INTEGER, primary_artist INTEGER);
      CREATE TABLE contributors(id INTEGER PRIMARY KEY, musicbrainz_id TEXT);
      CREATE TABLE contributor_track(track INTEGER, contributor INTEGER, role INTEGER);
      CREATE TABLE history.tracks_persistent(urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
      INSERT INTO contributors VALUES (1,'abc'),(2,'abc'),(3,NULL),(4,NULL);
      INSERT INTO tracks VALUES (1,'a',10,1),(2,'b',10,3),(3,'c',11,2),(4,'d',12,4);
      INSERT INTO contributor_track VALUES (1,1,1),(2,3,1),(3,2,1),(4,4,1);
      INSERT INTO history.tracks_persistent VALUES ('a',2,10),('b',3,20),('c',4,30),('d',9,40);").unwrap();
    let full =
        accumulate_catalogue(&db, ListeningSource::Lyrion, ArtistIdentity::SharedArtist).unwrap();
    let selected = accumulate_selected_catalogue(
        &db,
        ListeningSource::Lyrion,
        ArtistIdentity::SharedArtist,
        &["a".into()],
    )
    .unwrap();
    assert_eq!(selected.album(10), full.album(10));
    assert_eq!(selected.artist(1), full.artist(1));
    assert_eq!(selected.artist(2), full.artist(2));
    assert!(selected.album(12).is_none());
    assert!(selected.artist(4).is_none());
}

#[test]
fn albums_and_collaborators_accumulate_track_values_once_per_group() {
    let mut totals = HistoryAccumulator::default();
    totals.add(&TrackHistory {
        album: Some(10),
        artists: &[1, 1, 2],
        playcount: Some(3),
        last_played: Some(100),
    });
    totals.add(&TrackHistory {
        album: Some(10),
        artists: &[1],
        playcount: Some(2),
        last_played: Some(200),
    });
    assert_eq!(totals.album(10).unwrap().playcount_sum, 5);
    assert_eq!(totals.album(10).unwrap().last_played, Some(200));
    assert_eq!(totals.artist(1).unwrap().playcount_sum, 5);
    assert_eq!(totals.artist(2).unwrap().playcount_sum, 3);
    assert_eq!(totals.artist(1).unwrap().track_count, 2);
}

#[test]
fn missing_values_are_distinct_from_zero_and_coverage_is_retained() {
    let mut totals = HistoryAccumulator::default();
    totals.add(&TrackHistory {
        album: Some(3),
        artists: &[7],
        playcount: None,
        last_played: None,
    });
    totals.add(&TrackHistory {
        album: Some(3),
        artists: &[7],
        playcount: Some(0),
        last_played: Some(0),
    });
    let album = totals.album(3).unwrap();
    assert_eq!(
        (
            album.track_count,
            album.known_playcounts,
            album.playcount_sum
        ),
        (2, 1, 0)
    );
    assert_eq!((album.known_last_played, album.last_played), (1, Some(0)));
    assert_eq!(totals.artist(7).unwrap(), album);
    assert!(totals.album(99).is_none());
}

#[test]
fn missing_album_or_artist_does_not_discard_other_identity() {
    let mut totals = HistoryAccumulator::default();
    totals.add(&TrackHistory {
        album: None,
        artists: &[9],
        playcount: Some(1),
        last_played: None,
    });
    totals.add(&TrackHistory {
        album: Some(4),
        artists: &[],
        playcount: Some(2),
        last_played: None,
    });
    assert_eq!(totals.artist(9).unwrap().playcount_sum, 1);
    assert_eq!(totals.album(4).unwrap().playcount_sum, 2);
}

#[test]
fn zero_or_negative_lyrion_ids_do_not_create_shared_unknown_groups() {
    let mut totals = HistoryAccumulator::default();
    totals.add(&TrackHistory {
        album: Some(0),
        artists: &[0, -1],
        playcount: Some(5),
        last_played: Some(7),
    });
    assert!(totals.album(0).is_none());
    assert!(totals.artist(0).is_none());
    assert!(totals.artist(-1).is_none());
}
