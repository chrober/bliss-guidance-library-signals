// SPDX-License-Identifier: GPL-3.0-only

use bliss_guidance_library_signals::{
    accumulate_indexed_attached_catalogue, accumulate_selected_attached_catalogue,
    candidate_groups_attached, ArtistIdentity, ExactCreditIndexIdentity, HistoryAccumulator,
    HistoryTotal, ListeningSource,
};
use bliss_playlist_guidance_spi::policy::{saturating_time_signal, HostPolicyKind};
use bliss_playlist_guidance_spi::{
    encode, ArtifactDescriptor, Candidate, Capability, ChannelDescriptor, Diagnostics,
    GuidanceResponse, GuidanceScope, GuidanceSignal, Manifest, ResourceAccess, ResourceDescriptor,
    V3GuidanceRequest, V3ResourceConsistency, PROTOCOL_NAME, SPI_VERSION, V3_SPI_VERSION,
};
use rusqlite::{params_from_iter, Connection, OpenFlags};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::{self, BufRead, Read, Write};
use std::time::{Duration, Instant};

const PROVIDER_ID: &str = "library-signals-guidance";
const PROVIDER_VERSION: &str = env!("CARGO_PKG_VERSION");
const PROGRAM: &str = env!("CARGO_PKG_NAME");
const SQLITE_BATCH_LIMIT: usize = 900;
// DSTM pools are small; do not retain a full playlist library in memory.
const PREPARED_SIGNAL_CACHE_LIMIT: usize = 256;
const SECONDS_PER_DAY: i64 = 86_400;
const MIN_HORIZON_DAYS: u64 = 30;
const MAX_LAST_PLAYED_HORIZON_DAYS: u64 = 1_825;
const MAX_LIBRARY_AGE_HORIZON_DAYS: u64 = 3_650;
const DEFAULT_LAST_PLAYED_HORIZON_DAYS: u64 = 180;
const DEFAULT_LIBRARY_AGE_HORIZON_DAYS: u64 = 365;
const MAX_LOG_EVENTS: usize = 64;

fn diagnostic_level(options: &Value) -> &str {
    options
        .get("diagnostic_level")
        .and_then(Value::as_str)
        .filter(|value| matches!(*value, "warning" | "info" | "debug"))
        .unwrap_or("warning")
}

fn provider_log_event(
    level: &str,
    phase: &str,
    event: &str,
    result_count: Option<usize>,
    details: Option<Value>,
) -> Value {
    serde_json::json!({
        "event_version": "guidance_log_event_v1",
        "level": level,
        "phase": phase,
        "event": event,
        "provider_id": PROVIDER_ID,
        "operation": null,
        "source": null,
        "cache_state": null,
        "result_count": result_count,
        "details": details,
    })
}

fn version_metadata_json() -> String {
    format!(
        "{{\"schema_version\":1,\"program\":\"{PROGRAM}\",\"version\":\"{PROVIDER_VERSION}\",\"provider_id\":\"{PROVIDER_ID}\",\"spi_version\":{V3_SPI_VERSION}}}"
    )
}

fn usage() -> &'static str {
    "Usage:\n  bliss-guidance-library-signals version [--json]\n  bliss-guidance-library-signals snapshot-sqlite SOURCE OUTPUT\n  bliss-guidance-library-signals build-exact-credit-index IDENTITIES SHA256 BLISS SHA256 CATALOGUE SHA256 OUTPUT\n  bliss-guidance-library-signals"
}

struct SnapshotDirectory(std::path::PathBuf);
impl Drop for SnapshotDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.0.join("snapshot.sqlite"));
        let _ = fs::remove_dir(&self.0);
    }
}

fn snapshot_sqlite_command(source: &str, output: &str) -> Result<Value, String> {
    let output = std::path::Path::new(output);
    if output.try_exists().map_err(|e| e.to_string())? {
        return Err("snapshot output already exists".into());
    }
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| e.to_string())?
        .as_nanos();
    let directory_path = parent.join(format!(".snapshot-{}-{nonce}", std::process::id()));
    fs::create_dir(&directory_path)
        .map_err(|e| format!("cannot create snapshot directory: {e}"))?;
    let directory = SnapshotDirectory(directory_path);
    let temporary = directory.0.join("snapshot.sqlite");
    let db = Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|e| format!("cannot open snapshot source: {e}"))?;
    db.execute(
        "VACUUM INTO ?1",
        [temporary.to_str().ok_or("invalid snapshot path")?],
    )
    .map_err(|e| format!("cannot capture SQLite snapshot: {e}"))?;
    drop(db);
    let mut file = fs::File::open(&temporary).map_err(|e| e.to_string())?;
    let mut digest = Sha256::new();
    io::copy(&mut file, &mut digest).map_err(|e| e.to_string())?;
    drop(file);
    fs::hard_link(&temporary, output).map_err(|e| format!("cannot publish snapshot: {e}"))?;
    Ok(serde_json::json!({"schema_version":1,"sha256":format!("{:x}", digest.finalize())}))
}

fn compact_snapshot_command(kind: &str, source: &str, output: &str) -> Result<Value, String> {
    let sql = match kind {
        "identities" => "CREATE TABLE track_identity AS SELECT database_file,lms_track_id,lms_urlmd5 FROM source.track_identity; CREATE INDEX identity_file ON track_identity(database_file); CREATE INDEX identity_track ON track_identity(lms_track_id);",
        "bliss" => "CREATE TABLE TracksV2 AS SELECT File,Artist FROM source.TracksV2; CREATE INDEX bliss_file ON TracksV2(File);",
        "catalogue" => "CREATE TABLE tracks AS SELECT id,urlmd5,album,primary_artist FROM source.tracks; CREATE INDEX tracks_id ON tracks(id); CREATE INDEX tracks_url ON tracks(urlmd5); CREATE INDEX tracks_album ON tracks(album); CREATE TABLE contributor_track AS SELECT track,contributor,role FROM source.contributor_track; CREATE INDEX contributor_track_track ON contributor_track(track); CREATE INDEX contributor_track_contributor ON contributor_track(contributor); CREATE TABLE contributors AS SELECT id,musicbrainz_id FROM source.contributors; CREATE INDEX contributors_id ON contributors(id);",
        _ => return Err("unsupported compact snapshot kind".into()),
    };
    let output = std::path::Path::new(output);
    if output.try_exists().map_err(|e| e.to_string())? {
        return Err("snapshot output already exists".into());
    }
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| e.to_string())?
        .as_nanos();
    let directory_path = parent.join(format!(".snapshot-{}-{nonce}", std::process::id()));
    fs::create_dir(&directory_path)
        .map_err(|e| format!("cannot create snapshot directory: {e}"))?;
    let directory = SnapshotDirectory(directory_path);
    let temporary = directory.0.join("snapshot.sqlite");
    let db = Connection::open(&temporary).map_err(|e| e.to_string())?;
    let uri = read_only_sqlite_uri(source)?;
    db.execute("ATTACH DATABASE ?1 AS source", [&uri])
        .map_err(|e| format!("cannot open snapshot source: {e}"))?;
    db.execute_batch("BEGIN;").map_err(|e| e.to_string())?;
    db.execute_batch(sql)
        .map_err(|e| format!("cannot capture compact SQLite snapshot: {e}"))?;
    db.execute_batch("COMMIT;").map_err(|e| e.to_string())?;
    db.close().map_err(|(_, e)| e.to_string())?;
    let mut file = fs::File::open(&temporary).map_err(|e| e.to_string())?;
    let mut digest = Sha256::new();
    io::copy(&mut file, &mut digest).map_err(|e| e.to_string())?;
    drop(file);
    fs::hard_link(&temporary, output).map_err(|e| format!("cannot publish snapshot: {e}"))?;
    Ok(serde_json::json!({"schema_version":1,"sha256":format!("{:x}", digest.finalize())}))
}

struct TemporaryIndex(std::path::PathBuf);
impl Drop for TemporaryIndex {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn build_index_command(
    identities: &str,
    identity_sha: &str,
    bliss: &str,
    bliss_sha: &str,
    catalogue: &str,
    catalogue_sha: &str,
    output: &str,
) -> Result<Value, String> {
    let output = std::path::Path::new(output);
    match output.try_exists() {
        Ok(true) => return Err("index output already exists".to_owned()),
        Ok(false) => (),
        Err(error) => return Err(format!("cannot inspect index output: {error}")),
    }
    let identity_artifact = ArtifactDescriptor {
        kind: "lyrion-track-identities-v1".into(),
        path: identities.into(),
        sha256: identity_sha.into(),
    };
    let bliss_artifact = ArtifactDescriptor {
        kind: "bliss-analysis-snapshot-v1".into(),
        path: bliss.into(),
        sha256: bliss_sha.into(),
    };
    let catalogue_artifact = ArtifactDescriptor {
        kind: "lms-catalogue-snapshot-v1".into(),
        path: catalogue.into(),
        sha256: catalogue_sha.into(),
    };
    for artifact in [&identity_artifact, &bliss_artifact, &catalogue_artifact] {
        reject_sqlite_sidecars(artifact)?;
        verify_artifact_file(artifact)?;
    }
    let name = output
        .file_name()
        .ok_or("index output must be a file path")?;
    let mut temp_name = name.to_os_string();
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| e.to_string())?
        .as_nanos();
    temp_name.push(format!(".{}.{}.tmp", std::process::id(), nonce));
    let temporary_path = output.with_file_name(temp_name);
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary_path)
        .map_err(|e| format!("cannot create temporary index: {e}"))?;
    let temporary = TemporaryIndex(temporary_path);
    let result = (|| -> Result<Value, String> {
        let source = Connection::open_in_memory().map_err(|e| e.to_string())?;
        for (artifact, alias) in [
            (&identity_artifact, "identities"),
            (&bliss_artifact, "bliss"),
            (&catalogue_artifact, "catalogue"),
        ] {
            let uri = read_only_sqlite_uri(&artifact.path)?;
            source
                .execute(&format!("ATTACH DATABASE ?1 AS {alias}"), [&uri])
                .map_err(|e| e.to_string())?;
        }
        source
            .execute_batch("PRAGMA query_only = ON; BEGIN;")
            .map_err(|e| e.to_string())?;
        let mismatched: bool = source.query_row(
            "SELECT EXISTS(SELECT 1 FROM identities.track_identity i LEFT JOIN catalogue.tracks t ON t.id=i.lms_track_id WHERE i.lms_urlmd5 IS NULL OR t.id IS NULL OR i.lms_urlmd5 IS NOT t.urlmd5)",
            [], |row| row.get(0),
        ).map_err(|e| format!("cannot validate identity snapshot against Lyrion catalogue: {e}"))?;
        if mismatched {
            return Err("identity snapshot does not match the Lyrion catalogue".to_owned());
        }
        let mut destination = Connection::open(&temporary.0).map_err(|e| e.to_string())?;
        let binding = ExactCreditIndexIdentity {
            identity_snapshot: identity_sha.into(),
            bliss_generation: bliss_sha.into(),
            catalogue_generation: catalogue_sha.into(),
        };
        bliss_guidance_library_signals::build_bound_exact_credit_index(
            &source,
            &mut destination,
            &binding,
        )
        .map_err(|e| format!("cannot build exact-credit index: {e}"))?;
        destination
            .close()
            .map_err(|(_, e)| format!("cannot close index: {e}"))?;
        for artifact in [&identity_artifact, &bliss_artifact, &catalogue_artifact] {
            reject_sqlite_sidecars(artifact)?;
            verify_artifact_file(artifact)?;
        }
        let mut file = fs::File::open(&temporary.0).map_err(|e| e.to_string())?;
        let mut digest = Sha256::new();
        io::copy(&mut file, &mut digest).map_err(|e| e.to_string())?;
        drop(file);
        let sha256 = format!("{:x}", digest.finalize());
        fs::hard_link(&temporary.0, output)
            .map_err(|e| format!("cannot publish index without replacing an existing file: {e}"))?;
        Ok(serde_json::json!({"schema_version":1,"sha256":sha256}))
    })();
    result
}

#[derive(Debug, Deserialize)]
struct IdentityArtifact {
    schema_version: u8,
    schema_identity: String,
    candidates: Vec<CandidateIdentity>,
}

#[derive(Debug, Deserialize)]
struct CandidateIdentity {
    candidate_id: String,
    #[serde(default)]
    lms_urlmd5: Option<String>,
}

#[derive(Clone, Default)]
struct LocalSignals {
    playcount: Option<u64>,
    /// A null or zero value means that Lyrion has not recorded a play yet.
    last_played: Option<u64>,
    /// `added` is nullable in Lyrion's persist database.  A missing value is
    /// deliberately neutral rather than being guessed as either old or new.
    library_age: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum ListeningHistorySource {
    #[default]
    Lyrion,
    AlternativePlayCount,
}

impl ListeningHistorySource {
    fn parse(options: &Value) -> Result<Self, String> {
        let source = options
            .get("listening_history_source")
            .map(|value| {
                value
                    .as_str()
                    .ok_or_else(|| "listening_history_source must be a string".to_owned())
            })
            .transpose()?
            .unwrap_or("lyrion");
        match source {
            "lyrion" => Ok(Self::Lyrion),
            "alternative_play_count" => Ok(Self::AlternativePlayCount),
            _ => {
                Err("listening_history_source must be lyrion or alternative_play_count".to_owned())
            }
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Lyrion => "lyrion",
            Self::AlternativePlayCount => "alternative_play_count",
        }
    }

    fn display_name(self) -> &'static str {
        match self {
            Self::Lyrion => "Lyrion",
            Self::AlternativePlayCount => "Alternative Play Count",
        }
    }

    fn source_by_channel(self) -> Value {
        serde_json::json!({
            "playcount": self.as_str(),
            "last_played": self.as_str(),
            "library_age": "lyrion",
        })
    }
}

#[derive(Default)]
struct SignalDistribution {
    frequencies: BTreeMap<u64, u64>,
    known_count: u64,
    zero_count: u64,
}

impl SignalDistribution {
    fn record(&mut self, value: u64) {
        *self.frequencies.entry(value).or_insert(0) += 1;
        self.known_count += 1;
        if value == 0 {
            self.zero_count += 1;
        }
    }

    fn percentile(&self, value: u64) -> f64 {
        if self.known_count <= 1 {
            return 0.0;
        }
        let lower: u64 = self
            .frequencies
            .range(..value)
            .map(|(_, frequency)| *frequency)
            .sum();
        let tied = self.frequencies.get(&value).copied().unwrap_or(0);
        let average_rank = lower as f64 + (tied.saturating_sub(1) as f64 / 2.0);
        (average_rank / (self.known_count - 1) as f64).clamp(0.0, 1.0)
    }
}

#[derive(Clone, Debug)]
struct FrozenTimeOptions {
    as_of_unix_seconds: i64,
    last_played_horizon_days: u64,
    library_age_horizon_days: u64,
    listening_history_source: ListeningHistorySource,
}

impl FrozenTimeOptions {
    fn parse(options: &Value) -> Result<Self, String> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| format!("cannot determine current time: {error}"))?
            .as_secs()
            .min(i64::MAX as u64) as i64;
        let as_of_unix_seconds = options
            .get("as_of_unix_seconds")
            .map(|value| {
                value
                    .as_i64()
                    .ok_or_else(|| "as_of_unix_seconds must be an integer".to_owned())
            })
            .transpose()?
            .unwrap_or(now);
        if as_of_unix_seconds < 0 {
            return Err("as_of_unix_seconds must not be negative".to_owned());
        }
        Ok(Self {
            as_of_unix_seconds,
            last_played_horizon_days: horizon_option(
                options,
                "last_played_horizon_days",
                DEFAULT_LAST_PLAYED_HORIZON_DAYS,
                MAX_LAST_PLAYED_HORIZON_DAYS,
            )?,
            library_age_horizon_days: horizon_option(
                options,
                "library_age_horizon_days",
                DEFAULT_LIBRARY_AGE_HORIZON_DAYS,
                MAX_LIBRARY_AGE_HORIZON_DAYS,
            )?,
            listening_history_source: ListeningHistorySource::parse(options)?,
        })
    }

    fn last_played_horizon_seconds(&self) -> i64 {
        i64::try_from(self.last_played_horizon_days)
            .unwrap_or(i64::MAX / SECONDS_PER_DAY)
            .saturating_mul(SECONDS_PER_DAY)
    }

    fn library_age_horizon_seconds(&self) -> i64 {
        i64::try_from(self.library_age_horizon_days)
            .unwrap_or(i64::MAX / SECONDS_PER_DAY)
            .saturating_mul(SECONDS_PER_DAY)
    }
}

#[derive(Default)]
struct LibrarySignalsState {
    connection: Option<Connection>,
    aggregate_totals: Option<HistoryAccumulator>,
    aggregate_identity: Option<ArtistIdentity>,
    aggregate_scope: Option<&'static str>,
    omit_artist_aggregates: bool,
    album_playcounts: SignalDistribution,
    artist_playcounts: SignalDistribution,
    playcount: SignalDistribution,
    known_last_played: u64,
    never_played: u64,
    known_library_age: u64,
    time_options: Option<FrozenTimeOptions>,
    eligible_count: u64,
    cached_signals: HashMap<String, Option<LocalSignals>>,
    score_batches: u64,
    score_query_batches: u64,
    score_cache_hits: u64,
    snapshot_id: Option<String>,
    prepared: bool,
    diagnostic_level: String,
}

impl LibrarySignalsState {
    fn manifest() -> Manifest {
        Manifest {
            spi_version: SPI_VERSION,
            provider_id: PROVIDER_ID.to_owned(),
            provider_version: PROVIDER_VERSION.to_owned(),
            protocol: PROTOCOL_NAME.to_owned(),
            capabilities: vec![Capability::GlobalCandidateGuidance],
            channels: vec![
                ChannelDescriptor {
                    channel: "playcount".to_owned(),
                    scopes: vec![GuidanceScope::Global],
                    supported_host_policies: vec![HostPolicyKind::BoundedInfluence],
                },
                ChannelDescriptor {
                    channel: "last_played".to_owned(),
                    scopes: vec![GuidanceScope::Global],
                    supported_host_policies: vec![HostPolicyKind::BoundedInfluence],
                },
                ChannelDescriptor {
                    channel: "library_age".to_owned(),
                    scopes: vec![GuidanceScope::Global],
                    supported_host_policies: vec![HostPolicyKind::BoundedInfluence],
                },
                ChannelDescriptor {
                    channel: "album_playcount".to_owned(),
                    scopes: vec![GuidanceScope::Global],
                    supported_host_policies: vec![HostPolicyKind::BoundedInfluence],
                },
                ChannelDescriptor {
                    channel: "artist_playcount".to_owned(),
                    scopes: vec![GuidanceScope::Global],
                    supported_host_policies: vec![HostPolicyKind::BoundedInfluence],
                },
                ChannelDescriptor {
                    channel: "album_last_played".to_owned(),
                    scopes: vec![GuidanceScope::Global],
                    supported_host_policies: vec![HostPolicyKind::BoundedInfluence],
                },
                ChannelDescriptor {
                    channel: "artist_last_played".to_owned(),
                    scopes: vec![GuidanceScope::Global],
                    supported_host_policies: vec![HostPolicyKind::BoundedInfluence],
                },
            ],
            required_context: vec!["candidate_identity".to_owned()],
            configuration_schema: Some(serde_json::json!({
                "type": "object",
                "properties": {
                    "as_of_unix_seconds": { "type": "integer", "minimum": 0 },
                    "listening_history_source": { "type": "string", "enum": ["lyrion", "alternative_play_count"] },
                    "aggregate_identity_mode": { "type": "string", "enum": ["shared_artist", "primary_artist", "exact_bliss_credit"] },
                    "omit_artist_aggregates": { "type": "integer", "minimum": 0, "maximum": 1 },
                    "last_played_horizon_days": { "type": "integer", "minimum": MIN_HORIZON_DAYS, "maximum": MAX_LAST_PLAYED_HORIZON_DAYS },
                    "library_age_horizon_days": { "type": "integer", "minimum": MIN_HORIZON_DAYS, "maximum": MAX_LIBRARY_AGE_HORIZON_DAYS }
                    ,"diagnostic_level": { "type": "string", "enum": ["warning", "info", "debug"] }
                },
                "additionalProperties": false
            })),
        }
    }

    #[cfg(test)]
    fn prepare(
        &mut self,
        artifacts: &[ArtifactDescriptor],
        resources: &[ResourceDescriptor],
    ) -> Result<(Option<String>, Diagnostics), String> {
        self.prepare_with_options(&Value::Null, artifacts, resources)
    }

    fn prepare_with_options(
        &mut self,
        options: &Value,
        artifacts: &[ArtifactDescriptor],
        resources: &[ResourceDescriptor],
    ) -> Result<(Option<String>, Diagnostics), String> {
        let started = Instant::now();
        self.reset();
        let mut artifact_verification = Duration::ZERO;
        self.diagnostic_level = diagnostic_level(options).to_owned();
        let time_options = FrozenTimeOptions::parse(options)?;
        let omit_artist_aggregates = match options.get("omit_artist_aggregates") {
            None => false,
            Some(value) if value.as_u64() == Some(0) => false,
            Some(value) if value.as_u64() == Some(1) => true,
            Some(_) => return Err("omit_artist_aggregates must be 0 or 1".to_owned()),
        };
        let artifact = required_artifact(artifacts, "eligible-candidate-identities-v1")?;
        let verification_started = Instant::now();
        let bytes = verified_artifact_bytes(artifact)?;
        artifact_verification += verification_started.elapsed();
        let identities: IdentityArtifact = serde_json::from_slice(&bytes)
            .map_err(|error| format!("cannot decode candidate-identity artifact: {error}"))?;
        if identities.schema_version != 1
            || identities.schema_identity != "eligible-candidate-identities-v1"
        {
            return Err("unsupported candidate-identity artifact schema".to_owned());
        }
        if identities
            .candidates
            .iter()
            .any(|identity| identity.candidate_id.trim().is_empty())
        {
            return Err("candidate-identity artifact contains an empty candidate ID".to_owned());
        }

        let resource = required_read_only_resource(resources, "lms-persist-sqlite-v1")?;
        let connection = Connection::open_with_flags(
            &resource.path,
            OpenFlags::SQLITE_OPEN_READ_ONLY
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
                | OpenFlags::SQLITE_OPEN_URI,
        )
        .map_err(|error| format!("cannot open Lyrion persist database read-only: {error}"))?;
        connection
            .busy_timeout(Duration::from_secs(2))
            .map_err(|error| format!("cannot set SQLite busy timeout: {error}"))?;
        let mut exact_credit_index = None;
        let aggregate_identity = match options.get("aggregate_identity_mode") {
            None => None,
            Some(value) => {
                let identity = match value.as_str() {
                    Some("shared_artist") => ArtistIdentity::SharedArtist,
                    Some("primary_artist") => ArtistIdentity::PrimaryArtist,
                    Some("exact_bliss_credit") => ArtistIdentity::ExactBlissCredit,
                    _ => {
                        return Err(
                            "aggregate_identity_mode must be shared_artist, primary_artist, or exact_bliss_credit"
                                .to_owned(),
                        )
                    }
                };
                let catalogue = required_read_only_resource(resources, "lms-catalogue-sqlite-v1")?;
                let uri = read_only_sqlite_uri(&catalogue.path)?;
                connection
                    .execute("ATTACH DATABASE ?1 AS catalogue", [&uri])
                    .map_err(|error| format!("cannot attach read-only catalogue: {error}"))?;
                if identity == ArtistIdentity::ExactBlissCredit {
                    if let Some(binding) = options.get("exact_credit_index_source_hashes_v1") {
                        let parse_hash = |key: &str| -> Result<String, String> {
                            let value = binding
                                .get(key)
                                .and_then(Value::as_str)
                                .ok_or("missing index source hash")?;
                            if value.len() != 64
                                || !value
                                    .bytes()
                                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
                            {
                                return Err("invalid index source hash".into());
                            }
                            Ok(value.to_owned())
                        };
                        let index_artifact = required_artifact(artifacts, "exact-credit-index-v1")?;
                        let catalogue_artifact =
                            required_artifact(artifacts, "lms-catalogue-snapshot-v1")?;
                        if fs::canonicalize(&catalogue.path).ok()
                            != fs::canonicalize(&catalogue_artifact.path).ok()
                        {
                            return Err(
                                "Lyrion catalogue resource does not match its verified artifact"
                                    .into(),
                            );
                        }
                        for artifact in [catalogue_artifact, index_artifact] {
                            reject_sqlite_sidecars(artifact)?;
                            let verification_started = Instant::now();
                            verify_artifact_file(artifact)?;
                            artifact_verification += verification_started.elapsed();
                        }
                        let index = Connection::open_with_flags(
                            &index_artifact.path,
                            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
                        )
                        .map_err(|error| format!("cannot open exact-credit index: {error}"))?;
                        exact_credit_index = Some((
                            index,
                            ExactCreditIndexIdentity {
                                identity_snapshot: parse_hash("identities")?,
                                bliss_generation: parse_hash("bliss")?,
                                catalogue_generation: catalogue_artifact.sha256.clone(),
                            },
                        ));
                    } else {
                        let identity_artifact =
                            required_artifact(artifacts, "lyrion-track-identities-v1")?;
                        let verification_started = Instant::now();
                        verify_artifact_file(identity_artifact)?;
                        artifact_verification += verification_started.elapsed();
                        for (kind, alias) in [
                            ("lyrion-track-identities-sqlite-v1", "identities"),
                            ("bliss-analysis-sqlite-v1", "bliss"),
                        ] {
                            let resource = required_read_only_resource(resources, kind)?;
                            if alias == "identities"
                                && fs::canonicalize(&resource.path).ok()
                                    != fs::canonicalize(&identity_artifact.path).ok()
                            {
                                return Err(
                                "identity snapshot resource does not match its verified artifact"
                                    .to_owned(),
                            );
                            }
                            let uri = read_only_sqlite_uri(&resource.path)?;
                            connection
                                .execute(&format!("ATTACH DATABASE ?1 AS {alias}"), [&uri])
                                .map_err(|error| {
                                    format!("cannot attach read-only {kind}: {error}")
                                })?;
                        }
                        let indexes: Vec<_> = artifacts
                            .iter()
                            .filter(|a| a.kind == "exact-credit-index-v1")
                            .collect();
                        if !indexes.is_empty() {
                            let index_artifact =
                                required_artifact(artifacts, "exact-credit-index-v1")?;
                            let bliss_artifact =
                                required_artifact(artifacts, "bliss-analysis-snapshot-v1")?;
                            let catalogue_artifact =
                                required_artifact(artifacts, "lms-catalogue-snapshot-v1")?;
                            if fs::canonicalize(&catalogue.path).ok()
                                != fs::canonicalize(&catalogue_artifact.path).ok()
                            {
                                return Err(
                                "Lyrion catalogue resource does not match its verified artifact"
                                    .to_owned(),
                            );
                            }
                            for artifact in [
                                identity_artifact,
                                bliss_artifact,
                                index_artifact,
                                catalogue_artifact,
                            ] {
                                reject_sqlite_sidecars(artifact)?;
                            }
                            let bliss_resource =
                                required_read_only_resource(resources, "bliss-analysis-sqlite-v1")?;
                            if fs::canonicalize(&bliss_resource.path).ok()
                                != fs::canonicalize(&bliss_artifact.path).ok()
                            {
                                return Err(
                                    "Bliss snapshot resource does not match its verified artifact"
                                        .to_owned(),
                                );
                            }
                            for artifact in [bliss_artifact, catalogue_artifact, index_artifact] {
                                let verification_started = Instant::now();
                                verify_artifact_file(artifact)?;
                                artifact_verification += verification_started.elapsed();
                            }
                            let index = Connection::open_with_flags(
                                &index_artifact.path,
                                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
                            )
                            .map_err(|error| format!("cannot open exact-credit index: {error}"))?;
                            exact_credit_index = Some((
                                index,
                                ExactCreditIndexIdentity {
                                    identity_snapshot: identity_artifact.sha256.clone(),
                                    bliss_generation: bliss_artifact.sha256.clone(),
                                    catalogue_generation: catalogue_artifact.sha256.clone(),
                                },
                            ));
                        }
                    }
                }
                Some(identity)
            }
        };
        connection
            .execute_batch("PRAGMA query_only = ON; BEGIN;")
            .map_err(|error| format!("cannot begin read-only SQLite snapshot: {error}"))?;
        validate_tracks_persistent(&connection)?;
        if time_options.listening_history_source == ListeningHistorySource::AlternativePlayCount {
            validate_alternative_play_count(&connection)?;
        }
        let aggregate_started = Instant::now();
        let aggregate = match aggregate_identity {
            None => None,
            Some(identity) => {
                let source = match time_options.listening_history_source {
                    ListeningHistorySource::Lyrion => ListeningSource::Lyrion,
                    ListeningHistorySource::AlternativePlayCount => {
                        ListeningSource::AlternativePlayCount
                    }
                };
                let urls: Vec<String> = identities
                    .candidates
                    .iter()
                    .filter_map(|candidate| candidate.lms_urlmd5.clone())
                    .collect();
                let (totals, scope) = if let Some((index, expected)) = &exact_credit_index {
                    (
                        accumulate_indexed_attached_catalogue(
                            &connection,
                            index,
                            expected,
                            source,
                            &urls,
                        ),
                        "indexed_candidate_groups",
                    )
                } else {
                    (
                        accumulate_selected_attached_catalogue(
                            &connection,
                            source,
                            identity,
                            &urls,
                        ),
                        "candidate_groups",
                    )
                };
                Some((
                    totals
                        .map_err(|error| format!("cannot aggregate listening history: {error}"))?,
                    scope,
                ))
            }
        };
        let history_aggregation = aggregate_started.elapsed();

        let mut playcount = SignalDistribution::default();
        let mut known_last_played = 0_u64;
        let mut never_played = 0_u64;
        let mut known_library_age = 0_u64;
        let mut prepare_query_batches = 0_u64;
        let mut max_prepare_lookup_batch = 0_usize;
        let mut prepared_signals = HashMap::new();
        let cache_prepared = identities.candidates.len() <= PREPARED_SIGNAL_CACHE_LIMIT;
        let candidate_lookup_started = Instant::now();
        for identities_batch in identities.candidates.chunks(SQLITE_BATCH_LIMIT) {
            let urlmd5s: Vec<String> = identities_batch
                .iter()
                .filter_map(|identity| identity.lms_urlmd5.clone())
                .filter(|urlmd5| !urlmd5.trim().is_empty())
                .collect();
            max_prepare_lookup_batch = max_prepare_lookup_batch.max(urlmd5s.len());
            prepare_query_batches += batch_count(urlmd5s.len());
            let lookup =
                query_local_signals(&connection, &urlmd5s, time_options.listening_history_source)?;
            if cache_prepared {
                for url in &urlmd5s {
                    prepared_signals.insert(url.clone(), lookup.get(url).cloned());
                }
            }
            for identity in identities_batch {
                let Some(urlmd5) = identity
                    .lms_urlmd5
                    .as_deref()
                    .filter(|urlmd5| !urlmd5.trim().is_empty())
                else {
                    continue;
                };
                let Some(signals) = lookup.get(urlmd5) else {
                    // This identity is not represented by the stable Lyrion
                    // persistence database. Do not fabricate a ranking.
                    continue;
                };
                if let Some(playcount_value) = signals.playcount {
                    playcount.record(playcount_value);
                }
                if let Some(last_played) = signals.last_played {
                    known_last_played += 1;
                    if last_played == 0 {
                        never_played += 1;
                    }
                }
                if let Some(added) = signals.library_age {
                    if added > 0 {
                        known_library_age += 1;
                    }
                }
            }
        }
        let candidate_lookup = candidate_lookup_started.elapsed();

        let eligible_count = identities.candidates.len() as u64;
        let snapshot_id = format!(
            "sqlite:{}:{}:{}",
            &artifact.sha256[..artifact.sha256.len().min(16)],
            eligible_count,
            time_options.listening_history_source.as_str(),
        );
        self.connection = Some(connection);
        self.cached_signals = prepared_signals;
        if let Some((totals, _)) = aggregate.as_ref() {
            for total in totals.albums().filter(|total| total.known_playcounts > 0) {
                self.album_playcounts.record(total.playcount_sum);
            }
            for total in totals.artists().filter(|total| total.known_playcounts > 0) {
                self.artist_playcounts.record(total.playcount_sum);
            }
        }
        self.aggregate_identity = aggregate_identity;
        self.omit_artist_aggregates = omit_artist_aggregates;
        if let Some((totals, scope)) = aggregate {
            self.aggregate_totals = Some(totals);
            self.aggregate_scope = Some(scope);
        }
        self.playcount = playcount;
        self.known_last_played = known_last_played;
        self.never_played = never_played;
        self.known_library_age = known_library_age;
        self.time_options = Some(time_options.clone());
        self.eligible_count = eligible_count;
        self.snapshot_id = Some(snapshot_id.clone());
        self.prepared = true;
        let mut log_events = Vec::new();
        if matches!(self.diagnostic_level.as_str(), "info" | "debug") {
            log_events.push(provider_log_event(
                "info",
                "prepare",
                "library_signals_prepare_started",
                Some(identities.candidates.len()),
                Some(serde_json::json!({"candidates": identities.candidates.len()})),
            ));
            log_events.push(provider_log_event(
                "info",
                "prepare",
                "library_signals_sources",
                None,
                Some(serde_json::json!({
                    "source_by_channel": time_options.listening_history_source.source_by_channel(),
                })),
            ));
            log_events.push(provider_log_event(
                "info",
                "prepare",
                "library_signals_prepared",
                Some(eligible_count as usize),
                Some(serde_json::json!({
                    "known_playcounts": self.playcount.known_count,
                    "known_last_played": self.known_last_played,
                    "known_library_age": self.known_library_age,
                })),
            ));
        }
        if self.diagnostic_level == "debug" && log_events.len() < MAX_LOG_EVENTS {
            log_events.push(provider_log_event(
                "debug",
                "prepare",
                "library_signals_request_json",
                None,
                Some(serde_json::json!({
                    "request": {
                        "candidates": identities.candidates.len(),
                        "listening_history_source": time_options.listening_history_source.as_str(),
                        "last_played_horizon_days": time_options.last_played_horizon_days,
                        "library_age_horizon_days": time_options.library_age_horizon_days,
                    }
                })),
            ));
            log_events.push(provider_log_event(
                "debug",
                "prepare",
                "library_signals_database_lookup",
                None,
                Some(serde_json::json!({
                    "queried": identities.candidates.len(),
                    "cached": 0,
                    "batches": prepare_query_batches,
                    "elapsed_ms": started.elapsed().as_millis(),
                })),
            ));
            log_events.push(provider_log_event(
                "debug", "prepare", "library_signals_result_json", None,
                Some(serde_json::json!({
                    "result": {
                        "known_playcounts": self.playcount.known_count,
                        "known_last_played": self.known_last_played,
                        "known_library_age": self.known_library_age,
                        "source_by_channel": time_options.listening_history_source.source_by_channel(),
                    }
                })),
            ));
        }
        Ok((
            Some(snapshot_id),
            Diagnostics {
                state: Some("fresh".to_owned()),
                request_count: 1,
                failure_count: 0,
                details: Some(serde_json::json!({
                    "eligible_candidates": eligible_count,
                    "listening_history_source": time_options.listening_history_source.as_str(),
                    "source_by_channel": time_options.listening_history_source.source_by_channel(),
                    "known_playcounts": self.playcount.known_count,
                    "zero_playcounts": self.playcount.zero_count,
                    "known_last_played": self.known_last_played,
                    "never_played": self.never_played,
                    "known_library_age": self.known_library_age,
                    "distinct_playcounts": self.playcount.frequencies.len(),
                    "as_of_unix_seconds": time_options.as_of_unix_seconds,
                    "last_played_horizon_days": time_options.last_played_horizon_days,
                    "library_age_horizon_days": time_options.library_age_horizon_days,
                    "prepare_query_batches": prepare_query_batches,
                    "max_prepare_lookup_batch": max_prepare_lookup_batch,
                    "prepare_stage_ms": {
                        "artifact_verification": artifact_verification.as_millis(),
                        "history_aggregation": history_aggregation.as_millis(),
                        "candidate_lookup": candidate_lookup.as_millis(),
                    },
                    "elapsed_ms": started.elapsed().as_millis(),
                    "log_events_v1": log_events,
                })),
            },
        ))
    }

    fn score(&mut self, request_id: &str, candidates: &[Candidate]) -> GuidanceResponse {
        if !self.prepared {
            return GuidanceResponse::Error {
                provider_id: Some(PROVIDER_ID.to_owned()),
                code: "NOT_PREPARED".to_owned(),
                message: "provider must receive prepare before score".to_owned(),
                retryable: false,
            };
        }
        let Some(connection) = self.connection.as_ref() else {
            return GuidanceResponse::Error {
                provider_id: Some(PROVIDER_ID.to_owned()),
                code: "SNAPSHOT_UNAVAILABLE".to_owned(),
                message: "provider has no active SQLite snapshot".to_owned(),
                retryable: true,
            };
        };
        let Some(time_options) = self.time_options.as_ref() else {
            return GuidanceResponse::Error {
                provider_id: Some(PROVIDER_ID.to_owned()),
                code: "TIME_OPTIONS_UNAVAILABLE".to_owned(),
                message: "provider has no frozen time options".to_owned(),
                retryable: false,
            };
        };
        let started = Instant::now();
        let urls: BTreeSet<String> = candidates
            .iter()
            .filter_map(|candidate| candidate.lms_urlmd5.clone())
            .filter(|urlmd5| !urlmd5.trim().is_empty())
            .collect();
        let uncached: Vec<String> = urls
            .iter()
            .filter(|urlmd5| !self.cached_signals.contains_key(*urlmd5))
            .cloned()
            .collect();
        let cache_hits = urls.len().saturating_sub(uncached.len()) as u64;
        let fetched =
            match query_local_signals(connection, &uncached, time_options.listening_history_source)
            {
                Ok(fetched) => fetched,
                Err(message) => {
                    return GuidanceResponse::Error {
                        provider_id: Some(PROVIDER_ID.to_owned()),
                        code: "SCORE_LOOKUP_FAILED".to_owned(),
                        message,
                        retryable: true,
                    }
                }
            };
        for urlmd5 in &uncached {
            self.cached_signals
                .insert(urlmd5.clone(), fetched.get(urlmd5).cloned());
        }

        let mut signals: Vec<GuidanceSignal> = candidates
            .iter()
            .filter_map(|candidate| {
                let urlmd5 = candidate.lms_urlmd5.as_ref()?;
                let values = self.cached_signals.get(urlmd5).and_then(Option::as_ref)?;
                let mut signals = Vec::new();
                if let Some(playcount) = values.playcount {
                    signals.push(
                        GuidanceSignal {
                            candidate_id: candidate.candidate_id.clone(),
                            channel: "playcount".to_owned(),
                            scope: GuidanceScope::Global,
                            score: centered_percentile(self.playcount.percentile(playcount)),
                            confidence: 1.0,
                            rationale: Some(format!(
                                "{} play-count percentile {:.3}",
                                time_options.listening_history_source.display_name(),
                                self.playcount.percentile(playcount)
                            )),
                            observed_at: None,
                            observation: Some(serde_json::json!({
                                "playcount": playcount,
                            })),
                        }
                        .bounded(),
                    );
                }
                if let Some(last_played) = values.last_played {
                    signals.push(
                        GuidanceSignal {
                            candidate_id: candidate.candidate_id.clone(),
                            channel: "last_played".to_owned(),
                            scope: GuidanceScope::Global,
                            score: saturating_time_signal(
                                i64::try_from(last_played).ok(),
                                time_options.as_of_unix_seconds,
                                time_options.last_played_horizon_seconds(),
                                true,
                            )?,
                            confidence: 1.0,
                            rationale: Some(format!(
                                "{} last-played signal ({}-day horizon)",
                                time_options.listening_history_source.display_name(),
                                time_options.last_played_horizon_days,
                            )),
                            observed_at: None,
                            observation: Some(serde_json::json!({
                                "last_played": last_played,
                            })),
                        }
                        .bounded(),
                    );
                }
                if let Some(added) = values.library_age {
                    if let Some(signal) = saturating_time_signal(
                        i64::try_from(added).ok(),
                        time_options.as_of_unix_seconds,
                        time_options.library_age_horizon_seconds(),
                        false,
                    ) {
                        signals.push(
                            GuidanceSignal {
                                candidate_id: candidate.candidate_id.clone(),
                                channel: "library_age".to_owned(),
                                scope: GuidanceScope::Global,
                                score: signal,
                                confidence: 1.0,
                                rationale: Some(format!(
                                    "Lyrion library-age signal ({}-day horizon)",
                                    time_options.library_age_horizon_days,
                                )),
                                observed_at: None,
                                observation: Some(serde_json::json!({
                                    "added": added,
                                })),
                            }
                            .bounded(),
                        );
                    }
                }
                Some(signals)
            })
            .flatten()
            .collect();
        if let (Some(totals), Some(identity)) = (&self.aggregate_totals, self.aggregate_identity) {
            let requested: Vec<String> = urls.iter().cloned().collect();
            let groups_result = if identity == ArtistIdentity::ExactBlissCredit {
                Ok(totals.exact_candidate_groups(&requested))
            } else {
                candidate_groups_attached(connection, &requested, identity)
            };
            let groups = match groups_result {
                Ok(groups) => groups,
                Err(message) => {
                    return GuidanceResponse::Error {
                        provider_id: Some(PROVIDER_ID.to_owned()),
                        code: "AGGREGATE_LOOKUP_FAILED".to_owned(),
                        message: message.to_string(),
                        retryable: true,
                    }
                }
            };
            for candidate in candidates {
                let Some(groups) = candidate
                    .lms_urlmd5
                    .as_ref()
                    .and_then(|url| groups.get(url))
                else {
                    continue;
                };
                let albums: Vec<&HistoryTotal> = groups
                    .album
                    .and_then(|id| totals.album(id))
                    .into_iter()
                    .collect();
                let artists: Vec<&HistoryTotal> = groups
                    .artists
                    .iter()
                    .map(|id| totals.canonical_artist(*id))
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .filter_map(|id| totals.artist(id))
                    .collect();
                signals.extend(aggregate_observations(
                    &candidate.candidate_id,
                    "album",
                    &albums,
                    &self.album_playcounts,
                    time_options,
                ));
                if !self.omit_artist_aggregates {
                    signals.extend(aggregate_observations(
                        &candidate.candidate_id,
                        "artist",
                        &artists,
                        &self.artist_playcounts,
                        time_options,
                    ));
                }
            }
            for signal in &mut signals {
                let family = match signal.channel.as_str() {
                    "playcount" | "album_playcount" | "artist_playcount" => {
                        Some("listening_playcount")
                    }
                    "last_played" | "album_last_played" | "artist_last_played" => {
                        Some("listening_last_played")
                    }
                    _ => None,
                };
                if let (Some(family), Some(Value::Object(observation))) =
                    (family, signal.observation.as_mut())
                {
                    observation.insert(
                        "guidance_family_v1".to_owned(),
                        Value::String(family.to_owned()),
                    );
                }
            }
        }
        self.score_batches += 1;
        self.score_query_batches += batch_count(uncached.len());
        self.score_cache_hits += cache_hits;
        let log_events = if self.diagnostic_level == "debug" {
            vec![provider_log_event(
                "debug",
                "score",
                "library_signals_scored",
                Some(signals.len()),
                Some(serde_json::json!({
                    "candidates": candidates.len(),
                    "signals": signals.len(),
                    "queried": uncached.len(),
                    "cached": cache_hits,
                    "batches": batch_count(uncached.len()),
                    "elapsed_ms": started.elapsed().as_millis(),
                })),
            )]
        } else {
            Vec::new()
        };
        GuidanceResponse::Scores {
            provider_id: PROVIDER_ID.to_owned(),
            request_id: request_id.to_owned(),
            signals,
            diagnostics: Diagnostics {
                state: Some("fresh".to_owned()),
                request_count: 1,
                failure_count: 0,
                details: Some(serde_json::json!({
                    "eligible_candidates": self.eligible_count,
                    "listening_history_source": time_options.listening_history_source.as_str(),
                    "source_by_channel": time_options.listening_history_source.source_by_channel(),
                    "known_playcounts": self.playcount.known_count,
                    "known_last_played": self.known_last_played,
                    "known_library_age": self.known_library_age,
                    "as_of_unix_seconds": time_options.as_of_unix_seconds,
                    "last_played_horizon_days": time_options.last_played_horizon_days,
                    "library_age_horizon_days": time_options.library_age_horizon_days,
                    "query_batches": batch_count(uncached.len()),
                    "cache_hits": cache_hits,
                    "total_score_batches": self.score_batches,
                    "total_score_query_batches": self.score_query_batches,
                    "total_cache_hits": self.score_cache_hits,
                    "elapsed_ms": started.elapsed().as_millis(),
                    "log_events_v1": log_events,
                })),
            },
        }
    }

    fn reset(&mut self) {
        self.aggregate_totals = None;
        self.aggregate_scope = None;
        self.aggregate_identity = None;
        self.omit_artist_aggregates = false;
        self.album_playcounts = SignalDistribution::default();
        self.artist_playcounts = SignalDistribution::default();
        if let Some(connection) = self.connection.take() {
            let _ = connection.execute_batch("ROLLBACK;");
        }
        self.playcount = SignalDistribution::default();
        self.known_last_played = 0;
        self.never_played = 0;
        self.known_library_age = 0;
        self.time_options = None;
        self.cached_signals.clear();
        self.eligible_count = 0;
        self.score_batches = 0;
        self.score_query_batches = 0;
        self.score_cache_hits = 0;
        self.snapshot_id = None;
        self.prepared = false;
    }
}

fn aggregate_observations(
    candidate_id: &str,
    kind: &str,
    totals: &[&HistoryTotal],
    distribution: &SignalDistribution,
    time: &FrozenTimeOptions,
) -> Vec<GuidanceSignal> {
    let mut result = Vec::new();
    let known_counts: Vec<_> = totals
        .iter()
        .filter(|total| total.known_playcounts > 0)
        .collect();
    let known_times: Vec<_> = totals
        .iter()
        .filter(|total| total.known_last_played > 0 && total.last_played.is_some())
        .collect();
    let render = |channel: String, score: f64, confidence: f64, selected: &[&&HistoryTotal]| {
        let details: Vec<_> = selected.iter().map(|total| serde_json::json!({"track_count":total.track_count,"known_playcounts":total.known_playcounts,"playcount_sum":total.playcount_sum,"known_last_played":total.known_last_played,"last_played":total.last_played})).collect();
        let mut observation = serde_json::json!({"groups":details,"group_count":totals.len()});
        if let [total] = selected {
            observation["track_count"] = total.track_count.into();
            observation["playcount_sum"] = total.playcount_sum.into();
        }
        GuidanceSignal {
            candidate_id: candidate_id.to_owned(),
            channel,
            scope: GuidanceScope::Global,
            score,
            confidence,
            rationale: Some(format!(
                "{} {kind} listening history",
                time.listening_history_source.display_name()
            )),
            observed_at: None,
            observation: Some(observation),
        }
        .bounded()
    };
    if !known_counts.is_empty() {
        let score = known_counts
            .iter()
            .map(|total| centered_percentile(distribution.percentile(total.playcount_sum)))
            .sum::<f64>()
            / known_counts.len() as f64;
        let coverage = known_counts
            .iter()
            .map(|total| total.known_playcounts as f64 / total.track_count.max(1) as f64)
            .sum::<f64>()
            / totals.len() as f64;
        result.push(render(
            format!("{kind}_playcount"),
            score,
            coverage,
            &known_counts,
        ));
    }
    if !known_times.is_empty() {
        let score = known_times
            .iter()
            .map(|total| {
                saturating_time_signal(
                    total
                        .last_played
                        .and_then(|value| i64::try_from(value).ok()),
                    time.as_of_unix_seconds,
                    time.last_played_horizon_seconds(),
                    true,
                )
                .unwrap_or(0.0)
            })
            .sum::<f64>()
            / known_times.len() as f64;
        let coverage = known_times
            .iter()
            .map(|total| total.known_last_played as f64 / total.track_count.max(1) as f64)
            .sum::<f64>()
            / totals.len() as f64;
        result.push(render(
            format!("{kind}_last_played"),
            score,
            coverage,
            &known_times,
        ));
    }
    result
}

fn read_only_sqlite_uri(path: &str) -> Result<String, String> {
    let absolute = fs::canonicalize(path)
        .map_err(|error| format!("cannot resolve listening history: {error}"))?;
    let normalized = absolute
        .to_str()
        .ok_or("listening-history path is not valid Unicode")?
        .replace('\\', "/");
    let normalized = normalized.strip_prefix("//?/").unwrap_or(&normalized);
    let mut uri = String::from("file:");
    for byte in normalized.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b':' | b'-' | b'_' | b'.' | b'~') {
            uri.push(byte as char);
        } else {
            use std::fmt::Write as _;
            write!(&mut uri, "%{byte:02X}").unwrap();
        }
    }
    uri.push_str("?mode=ro");
    Ok(uri)
}

fn required_artifact<'a>(
    artifacts: &'a [ArtifactDescriptor],
    kind: &str,
) -> Result<&'a ArtifactDescriptor, String> {
    let matching: Vec<_> = artifacts
        .iter()
        .filter(|artifact| artifact.kind == kind)
        .collect();
    match matching.as_slice() {
        [artifact] => Ok(*artifact),
        [] => Err(format!("missing required {kind} artifact")),
        _ => Err(format!("multiple {kind} artifacts are not allowed")),
    }
}

fn required_read_only_resource<'a>(
    resources: &'a [ResourceDescriptor],
    kind: &str,
) -> Result<&'a ResourceDescriptor, String> {
    let matching: Vec<_> = resources
        .iter()
        .filter(|resource| resource.kind == kind)
        .collect();
    match matching.as_slice() {
        [resource] if resource.access == ResourceAccess::ReadOnly => Ok(*resource),
        [resource] => Err(format!("{} resource must be read_only", resource.kind)),
        [] => Err(format!("missing required {kind} resource")),
        _ => Err(format!("multiple {kind} resources are not allowed")),
    }
}

fn verified_artifact_bytes(artifact: &ArtifactDescriptor) -> Result<Vec<u8>, String> {
    let bytes = fs::read(&artifact.path)
        .map_err(|error| format!("cannot read {} artifact: {error}", artifact.kind))?;
    if format!("{:x}", Sha256::digest(&bytes)) != artifact.sha256 {
        return Err(format!("{} artifact SHA-256 mismatch", artifact.kind));
    }
    Ok(bytes)
}

fn reject_sqlite_sidecars(artifact: &ArtifactDescriptor) -> Result<(), String> {
    for suffix in ["-wal", "-journal"] {
        let mut path = std::ffi::OsString::from(&artifact.path);
        path.push(suffix);
        match fs::metadata(&path) {
            Ok(_) => {
                return Err(format!(
                    "{} artifact has an unverified SQLite sidecar",
                    artifact.kind
                ))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => {
                return Err(format!(
                    "cannot inspect {} artifact sidecar: {error}",
                    artifact.kind
                ))
            }
        }
    }
    Ok(())
}

fn verify_artifact_file(artifact: &ArtifactDescriptor) -> Result<(), String> {
    let mut file = fs::File::open(&artifact.path)
        .map_err(|error| format!("cannot read {} artifact: {error}", artifact.kind))?;
    let mut digest = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let size = file
            .read(&mut buffer)
            .map_err(|error| format!("cannot read {} artifact: {error}", artifact.kind))?;
        if size == 0 {
            break;
        }
        digest.update(&buffer[..size]);
    }
    if format!("{:x}", digest.finalize()) != artifact.sha256 {
        return Err(format!("{} artifact SHA-256 mismatch", artifact.kind));
    }
    Ok(())
}

fn validate_tracks_persistent(connection: &Connection) -> Result<(), String> {
    let exists: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'tracks_persistent')",
            [],
            |row| row.get(0),
        )
        .map_err(|error| format!("cannot inspect tracks_persistent schema: {error}"))?;
    if !exists {
        return Err("tracks_persistent table is unavailable".to_owned());
    }
    let mut statement = connection
        .prepare("PRAGMA table_info(tracks_persistent)")
        .map_err(|error| format!("cannot inspect tracks_persistent columns: {error}"))?;
    let columns = statement
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(|error| format!("cannot read tracks_persistent columns: {error}"))?
        .collect::<Result<BTreeSet<_>, _>>()
        .map_err(|error| format!("cannot decode tracks_persistent columns: {error}"))?;
    let normalized_columns = columns
        .iter()
        .map(|column| column.to_ascii_lowercase())
        .collect::<BTreeSet<_>>();
    for column in ["urlmd5", "playcount", "lastplayed", "added"] {
        if !normalized_columns.contains(column) {
            return Err(format!("tracks_persistent.{column} column is unavailable"));
        }
    }
    Ok(())
}

fn validate_alternative_play_count(connection: &Connection) -> Result<(), String> {
    let exists: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'alternativeplaycount')",
            [],
            |row| row.get(0),
        )
        .map_err(|error| format!("cannot inspect alternativeplaycount schema: {error}"))?;
    if !exists {
        return Err("alternativeplaycount table is unavailable".to_owned());
    }
    let mut statement = connection
        .prepare("PRAGMA table_info(alternativeplaycount)")
        .map_err(|error| format!("cannot inspect alternativeplaycount columns: {error}"))?;
    let columns = statement
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(|error| format!("cannot read alternativeplaycount columns: {error}"))?
        .collect::<Result<BTreeSet<_>, _>>()
        .map_err(|error| format!("cannot decode alternativeplaycount columns: {error}"))?;
    let normalized_columns = columns
        .iter()
        .map(|column| column.to_ascii_lowercase())
        .collect::<BTreeSet<_>>();
    for column in ["urlmd5", "playcount", "lastplayed"] {
        if !normalized_columns.contains(column) {
            return Err(format!(
                "alternativeplaycount.{column} column is unavailable"
            ));
        }
    }
    Ok(())
}

fn centered_percentile(percentile: f64) -> f64 {
    (2.0 * percentile - 1.0).clamp(-1.0, 1.0)
}

fn horizon_option(options: &Value, key: &str, default: u64, maximum: u64) -> Result<u64, String> {
    let value = options
        .get(key)
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| format!("{key} must be an integer"))
        })
        .transpose()?
        .unwrap_or(default);
    if !(MIN_HORIZON_DAYS..=maximum).contains(&value) {
        return Err(format!(
            "{key} must be between {MIN_HORIZON_DAYS} and {maximum} days"
        ));
    }
    Ok(value)
}

fn query_local_signals(
    connection: &Connection,
    urlmd5s: &[String],
    listening_history_source: ListeningHistorySource,
) -> Result<HashMap<String, LocalSignals>, String> {
    let mut result = HashMap::new();
    let unique: Vec<String> = urlmd5s
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    for batch in unique.chunks(SQLITE_BATCH_LIMIT) {
        let placeholders = std::iter::repeat_n("?", batch.len())
            .collect::<Vec<_>>()
            .join(",");
        let sql = match listening_history_source {
            ListeningHistorySource::Lyrion => format!(
                "SELECT urlmd5, COALESCE(playCount, 0), COALESCE(lastPlayed, 0), added FROM tracks_persistent WHERE urlmd5 IN ({placeholders})"
            ),
            ListeningHistorySource::AlternativePlayCount => format!(
                "WITH wanted(urlmd5) AS (VALUES {})
                 SELECT wanted.urlmd5,
                        CASE WHEN apc.urlmd5 IS NULL THEN NULL ELSE COALESCE(apc.playCount, 0) END,
                        CASE WHEN apc.urlmd5 IS NULL THEN NULL ELSE COALESCE(apc.lastPlayed, 0) END,
                        tp.added
                   FROM wanted
                   LEFT JOIN tracks_persistent tp ON tp.urlmd5 = wanted.urlmd5
                   LEFT JOIN alternativeplaycount apc ON apc.urlmd5 = wanted.urlmd5
                  WHERE tp.urlmd5 IS NOT NULL OR apc.urlmd5 IS NOT NULL",
                std::iter::repeat_n("(?)", batch.len()).collect::<Vec<_>>().join(",")
            ),
        };
        let mut statement = connection
            .prepare(&sql)
            .map_err(|error| format!("cannot prepare Lyrion library-signal query: {error}"))?;
        let rows = statement
            .query_map(params_from_iter(batch.iter()), |row| {
                let non_negative = |index| -> rusqlite::Result<Option<u64>> {
                    row.get::<_, Option<i64>>(index)
                        .map(|value| value.map(|value| value.max(0) as u64))
                };
                Ok((
                    row.get::<_, String>(0)?,
                    LocalSignals {
                        playcount: non_negative(1)?,
                        last_played: non_negative(2)?,
                        library_age: non_negative(3)?,
                    },
                ))
            })
            .map_err(|error| format!("cannot query Lyrion library signals: {error}"))?;
        for row in rows {
            let (urlmd5, values) =
                row.map_err(|error| format!("cannot decode Lyrion library signals: {error}"))?;
            result.insert(urlmd5, values);
        }
    }
    Ok(result)
}

fn batch_count(item_count: usize) -> u64 {
    item_count.div_ceil(SQLITE_BATCH_LIMIT) as u64
}

fn manifest_v3() -> Value {
    let mut manifest =
        serde_json::to_value(LibrarySignalsState::manifest()).expect("manifest serializes");
    manifest["type"] = serde_json::json!("manifest");
    manifest["spi_version"] = serde_json::json!(V3_SPI_VERSION);
    manifest["protocol"] = serde_json::json!(bliss_playlist_guidance_spi::V3_PROTOCOL_NAME);
    manifest["signal_families"] = serde_json::json!([
        {"family_id":"listening_playcount", "scope":"global", "combination_rule":"bounded_signal_families_v1", "channels":["playcount", "album_playcount", "artist_playcount"]},
        {"family_id":"listening_last_played", "scope":"global", "combination_rule":"bounded_signal_families_v1", "channels":["last_played", "album_last_played", "artist_last_played"]}
    ]);
    manifest
}

#[derive(Default)]
struct V3Session {
    provider: LibrarySignalsState,
    describe: Option<V3GuidanceRequest>,
    prepare: Option<V3GuidanceRequest>,
}

fn v3_error(code: &str, message: impl Into<String>) -> Value {
    serde_json::json!({"type":"error", "provider_id":PROVIDER_ID, "code":code, "message":message.into(), "retryable":false})
}

fn handle_v3(session: &mut V3Session, request: V3GuidanceRequest) -> Value {
    match &request {
        V3GuidanceRequest::Describe { .. } if session.describe.is_none() => {
            session.describe = Some(request);
            manifest_v3()
        }
        V3GuidanceRequest::Prepare {
            options,
            artifacts,
            resources,
            selected_channels,
            ..
        } if session.describe.is_some() => {
            let manifest = bliss_playlist_guidance_spi::decode_v3_manifest(
                &manifest_v3().to_string(),
                PROVIDER_ID,
            )
            .expect("valid built-in manifest");
            let report = match bliss_playlist_guidance_spi::negotiate_v3_report(
                PROVIDER_ID,
                session.describe.as_ref().unwrap(),
                &manifest,
                &request,
                GuidanceScope::Global,
            ) {
                Ok(report) => report,
                Err(error) => return v3_error("NEGOTIATION_FAILED", error),
            };
            if selected_channels.iter().any(|selection| {
                report.channels[&selection.channel].status
                    != bliss_playlist_guidance_spi::negotiation::ChannelStatus::Active
            }) {
                return v3_error(
                    "UNSUPPORTED_CHANNEL",
                    "one or more selected channels are not supported",
                );
            }
            if resources.iter().any(|resource| {
                matches!(
                    resource.consistency,
                    V3ResourceConsistency::GenerationGuard { .. }
                )
            }) {
                return v3_error(
                    "UNSUPPORTED_RESOURCE_CONSISTENCY",
                    "external generation guards are not implemented",
                );
            }
            let resources: Vec<_> = resources
                .iter()
                .map(|resource| ResourceDescriptor {
                    kind: resource.kind.clone(),
                    path: resource.path.clone(),
                    access: resource.access.clone(),
                })
                .collect();
            session.prepare = None;
            match session
                .provider
                .prepare_with_options(options, artifacts, &resources)
            {
                Ok((snapshot_id, diagnostics)) => {
                    session.prepare = Some(request);
                    serde_json::to_value(GuidanceResponse::Prepared {
                        provider_id: PROVIDER_ID.to_owned(),
                        snapshot_id,
                        diagnostics,
                    })
                    .unwrap()
                }
                Err(message) => v3_error("PREPARE_FAILED", message),
            }
        }
        V3GuidanceRequest::Score {
            request_id,
            candidates,
            context,
            ..
        } if session.prepare.is_some() => {
            if context.scope != GuidanceScope::Global {
                return v3_error(
                    "UNSUPPORTED_SCOPE",
                    "Library Signals supports global guidance only",
                );
            }
            let prepare = session.prepare.as_ref().unwrap();
            if let Err(message) =
                bliss_playlist_guidance_spi::validate_v3_score_context(prepare, &request)
            {
                return v3_error("INVALID_CONTEXT", message);
            }
            let V3GuidanceRequest::Prepare {
                selected_channels, ..
            } = prepare
            else {
                unreachable!()
            };
            let active: BTreeSet<_> = selected_channels
                .iter()
                .map(|selection| selection.channel.as_str())
                .collect();
            let candidates: Vec<_> = candidates
                .iter()
                .map(|candidate| candidate.candidate.clone())
                .collect();
            let mut response = session.provider.score(request_id, &candidates);
            if let GuidanceResponse::Scores { signals, .. } = &mut response {
                signals.retain(|signal| active.contains(signal.channel.as_str()));
            }
            serde_json::to_value(response).unwrap()
        }
        V3GuidanceRequest::Close { .. } if session.describe.is_some() => {
            session.provider.reset();
            serde_json::to_value(GuidanceResponse::Closed {
                provider_id: PROVIDER_ID.to_owned(),
            })
            .unwrap()
        }
        _ => v3_error("INVALID_PHASE", "request is out of sequence"),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [] => {}
        [command] if command == "version" => {
            println!("{PROGRAM} {PROVIDER_VERSION}");
            return;
        }
        [command, format] if command == "version" && format == "--json" => {
            println!("{}", version_metadata_json());
            return;
        }
        [command, source, output] if command == "snapshot-sqlite" => {
            match snapshot_sqlite_command(source, output) {
                Ok(report) => println!("{report}"),
                Err(error) => {
                    eprintln!("{error}");
                    std::process::exit(1);
                }
            }
            return;
        }
        [command, kind, source, output] if command == "snapshot-exact-credit-source" => {
            match compact_snapshot_command(kind, source, output) {
                Ok(report) => println!("{report}"),
                Err(error) => {
                    eprintln!("{error}");
                    std::process::exit(1);
                }
            }
            return;
        }
        [command, identities, identity_sha, bliss, bliss_sha, catalogue, catalogue_sha, output]
            if command == "build-exact-credit-index" =>
        {
            match build_index_command(
                identities,
                identity_sha,
                bliss,
                bliss_sha,
                catalogue,
                catalogue_sha,
                output,
            ) {
                Ok(report) => println!("{report}"),
                Err(error) => {
                    eprintln!("{error}");
                    std::process::exit(1);
                }
            }
            return;
        }
        _ => {
            eprintln!("{}", usage());
            std::process::exit(2);
        }
    }
    let stdin = io::stdin();
    let mut stdout = io::BufWriter::new(io::stdout().lock());
    let mut session = V3Session::default();
    for line in stdin.lock().lines() {
        let line = match line {
            Ok(line) if !line.trim().is_empty() => line,
            Ok(_) => continue,
            Err(error) => {
                let _ = writeln!(
                    stdout,
                    "{}",
                    encode(&GuidanceResponse::Error {
                        provider_id: Some(PROVIDER_ID.to_owned()),
                        code: "INPUT_FAILED".to_owned(),
                        message: error.to_string(),
                        retryable: false
                    })
                    .unwrap()
                );
                break;
            }
        };
        let response = match bliss_playlist_guidance_spi::decode_v3_request(&line) {
            Ok(request) => handle_v3(&mut session, request),
            Err(error) => v3_error("INVALID_REQUEST", error.to_string()),
        };
        if writeln!(stdout, "{}", encode(&response).unwrap()).is_err() || stdout.flush().is_err() {
            break;
        }
        if response["type"] == "closed" {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::{params, Connection};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};
    static FIXTURE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn compact_bliss_snapshot_keeps_only_index_inputs() {
        let source = fixture_path("sqlite");
        let output = fixture_path("sqlite");
        let db = Connection::open(&source).unwrap();
        db.execute_batch("CREATE TABLE TracksV2(File TEXT,Artist TEXT,Unused BLOB); INSERT INTO TracksV2 VALUES ('song','artist',zeroblob(1000000));").unwrap();
        drop(db);
        let report =
            compact_snapshot_command("bliss", source.to_str().unwrap(), output.to_str().unwrap())
                .unwrap();
        assert_eq!(report["sha256"], sha256(&output));
        let snapshot = Connection::open(&output).unwrap();
        assert_eq!(
            snapshot
                .query_row("SELECT Artist FROM TracksV2 WHERE File='song'", [], |r| {
                    r.get::<_, String>(0)
                })
                .unwrap(),
            "artist"
        );
        assert!(snapshot.prepare("SELECT Unused FROM TracksV2").is_err());
        assert!(fs::metadata(&output).unwrap().len() < fs::metadata(&source).unwrap().len());
        drop(snapshot);
        fs::remove_file(source).unwrap();
        fs::remove_file(output).unwrap();
    }

    #[test]
    #[ignore = "synthetic 65k-track indexed provider benchmark"]
    fn benchmark_complete_indexed_provider_session() {
        let persist = fixture_path("sqlite");
        let catalogue = fixture_path("sqlite");
        let identities = fixture_path("sqlite");
        let bliss = fixture_path("sqlite");
        let index_path = fixture_path("sqlite");
        let db = Connection::open(&catalogue).unwrap();
        db.execute_batch("CREATE TABLE tracks(id INTEGER PRIMARY KEY,urlmd5 TEXT,album INTEGER,primary_artist INTEGER); CREATE INDEX tracks_url ON tracks(urlmd5); CREATE INDEX tracks_album ON tracks(album); WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<65000) INSERT INTO tracks SELECT x,printf('url-%06d',x),x/12,x/100 FROM n;").unwrap();
        db.execute(
            "ATTACH DATABASE ?1 AS identities",
            [identities.to_str().unwrap()],
        )
        .unwrap();
        db.execute("ATTACH DATABASE ?1 AS bliss", [bliss.to_str().unwrap()])
            .unwrap();
        db.execute("ATTACH DATABASE ?1 AS history", [persist.to_str().unwrap()])
            .unwrap();
        db.execute_batch("CREATE TABLE identities.track_identity(database_file TEXT PRIMARY KEY,lms_track_id INTEGER,lms_urlmd5 TEXT); INSERT INTO identities.track_identity SELECT urlmd5,id,urlmd5 FROM tracks; CREATE TABLE bliss.TracksV2(File TEXT PRIMARY KEY,Artist TEXT); INSERT INTO bliss.TracksV2 SELECT urlmd5,printf('Artist %d',primary_artist) FROM tracks; CREATE TABLE history.tracks_persistent(urlmd5 TEXT PRIMARY KEY,playCount INTEGER,lastPlayed INTEGER,added INTEGER); INSERT INTO history.tracks_persistent SELECT urlmd5,id%30,id*100,id*50 FROM tracks;").unwrap();
        drop(db);
        let identity_hash = sha256(&identities);
        let bliss_hash = sha256(&bliss);
        let catalogue_hash = sha256(&catalogue);
        build_index_command(
            identities.to_str().unwrap(),
            &identity_hash,
            bliss.to_str().unwrap(),
            &bliss_hash,
            catalogue.to_str().unwrap(),
            &catalogue_hash,
            index_path.to_str().unwrap(),
        )
        .unwrap();
        let candidate_urls: Vec<String> =
            (1..=20).map(|i| format!("url-{:06}", i * 3000)).collect();
        let candidate_pairs: Vec<(&str, &str)> = candidate_urls
            .iter()
            .map(|url| (url.as_str(), url.as_str()))
            .collect();
        let (_, candidate_artifact) = identity_artifact(&candidate_pairs);
        let artifact = |kind: &str, path: &Path| ArtifactDescriptor {
            kind: kind.into(),
            path: path.display().to_string(),
            sha256: sha256(path),
        };
        let artifacts = vec![
            candidate_artifact,
            artifact("lyrion-track-identities-v1", &identities),
            artifact("bliss-analysis-snapshot-v1", &bliss),
            artifact("lms-catalogue-snapshot-v1", &catalogue),
            artifact("exact-credit-index-v1", &index_path),
        ];
        let resource = |kind: &str, path: &Path| ResourceDescriptor {
            kind: kind.into(),
            path: path.display().to_string(),
            access: ResourceAccess::ReadOnly,
        };
        let resources = vec![
            persist_resource(&persist),
            resource("lms-catalogue-sqlite-v1", &catalogue),
            resource("lyrion-track-identities-sqlite-v1", &identities),
            resource("bliss-analysis-sqlite-v1", &bliss),
        ];
        let started = Instant::now();
        let mut provider = LibrarySignalsState::default();
        provider
            .prepare_with_options(
                &serde_json::json!({"aggregate_identity_mode":"exact_bliss_credit"}),
                &artifacts,
                &resources,
            )
            .unwrap();
        let preparation = started.elapsed();
        let candidates: Vec<Candidate> = candidate_urls
            .iter()
            .map(|url| candidate(url, url))
            .collect();
        let response = provider.score("benchmark", &candidates);
        assert!(matches!(response, GuidanceResponse::Scores { .. }));
        eprintln!("65k indexed provider prepare including artifact hashes: {preparation:?}; prepare + score: {:?}", started.elapsed());
        provider.reset();
        if let Ok(binary) = std::env::var("BLISS_BENCH_PROVIDER") {
            use std::io::{BufRead, BufReader, Write};
            use std::process::{Command, Stdio};
            let process_started = Instant::now();
            let mut child = Command::new(binary)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let mut stdin = child.stdin.take().unwrap();
            let mut stdout = BufReader::new(child.stdout.take().unwrap());
            let mut exchange = |request: Value| -> Value {
                writeln!(stdin, "{request}").unwrap();
                stdin.flush().unwrap();
                let mut response = String::new();
                stdout.read_line(&mut response).unwrap();
                serde_json::from_str(&response).unwrap()
            };
            assert_eq!(
                exchange(serde_json::json!({"type":"describe","spi_version":2}))["type"],
                "manifest"
            );
            let prepared = exchange(
                serde_json::json!({"type":"prepare","spi_version":2,"job_id":"benchmark","options":{"aggregate_identity_mode":"exact_bliss_credit","as_of_unix_seconds":1000},"artifacts":artifacts,"resources":resources,"anchors":[]}),
            );
            assert_eq!(prepared["type"], "prepared", "{prepared}");
            let scored = exchange(
                serde_json::json!({"type":"score","spi_version":2,"request_id":"benchmark","context":{"scope":"global","left_anchor_id":null,"right_anchor_id":null,"context_track_ids":[]},"candidates":candidates}),
            );
            assert_eq!(scored["type"], "scores", "{scored}");
            eprintln!(
                "65k indexed provider process startup + describe + prepare + score: {:?}",
                process_started.elapsed()
            );
            assert_eq!(
                exchange(serde_json::json!({"type":"close","spi_version":2}))["type"],
                "closed"
            );
            drop(stdin);
            drop(stdout);
            assert!(child.wait().unwrap().success());
        }
        for path in [&persist, &catalogue, &identities, &bliss, &index_path] {
            fs::remove_file(path).unwrap();
        }
        fs::remove_file(&artifacts[0].path).unwrap();
    }

    #[test]
    fn sqlite_snapshot_captures_committed_wal_and_never_overwrites() {
        let source = fixture_path("sqlite");
        let output = fixture_path("sqlite");
        let db = Connection::open(&source).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE example (value TEXT); INSERT INTO example VALUES ('committed');").unwrap();
        let report =
            snapshot_sqlite_command(source.to_str().unwrap(), output.to_str().unwrap()).unwrap();
        assert_eq!(report["sha256"], sha256(&output));
        let snapshot = Connection::open(&output).unwrap();
        assert_eq!(
            snapshot
                .query_row("SELECT value FROM example", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "committed"
        );
        assert!(
            snapshot_sqlite_command(source.to_str().unwrap(), output.to_str().unwrap()).is_err()
        );
        drop(snapshot);
        drop(db);
        fs::remove_file(source).unwrap();
        fs::remove_file(output).unwrap();
    }

    #[test]
    fn exact_credit_prepare_uses_verified_index_and_rejects_mismatched_sources() {
        let persist = library_signal_fixture_database(&[
            ("one", 3, Some(100), None),
            ("two", 4, Some(200), None),
        ]);
        let catalogue = fixture_path("sqlite");
        let db = Connection::open(&catalogue).unwrap();
        db.execute_batch("CREATE TABLE tracks(id INTEGER PRIMARY KEY,urlmd5 TEXT,album INTEGER,primary_artist INTEGER); INSERT INTO tracks VALUES(1,'one',10,1),(2,'two',10,2)").unwrap();
        drop(db);
        let identities = fixture_path("sqlite");
        let db = Connection::open(&identities).unwrap();
        db.execute_batch("CREATE TABLE track_identity(database_file TEXT PRIMARY KEY,lms_track_id INTEGER); INSERT INTO track_identity VALUES('a',1),('b',2)").unwrap();
        drop(db);
        let bliss = fixture_path("sqlite");
        let db = Connection::open(&bliss).unwrap();
        db.execute_batch("CREATE TABLE TracksV2(File TEXT PRIMARY KEY,Artist TEXT); INSERT INTO TracksV2 VALUES('a','Artist'),('b','artist')").unwrap();
        drop(db);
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
        let index_path = fixture_path("sqlite");
        let mut index = Connection::open(&index_path).unwrap();
        let index_identity = bliss_guidance_library_signals::ExactCreditIndexIdentity {
            identity_snapshot: sha256(&identities),
            bliss_generation: sha256(&bliss),
            catalogue_generation: sha256(&catalogue),
        };
        bliss_guidance_library_signals::build_bound_exact_credit_index(
            &source,
            &mut index,
            &index_identity,
        )
        .unwrap();
        drop(index);
        let (_, candidate_artifact) = identity_artifact(&[("one", "one")]);
        let index_artifact = ArtifactDescriptor {
            kind: "exact-credit-index-v1".into(),
            path: index_path.display().to_string(),
            sha256: sha256(&index_path),
        };
        let snapshot_artifact = ArtifactDescriptor {
            kind: "lyrion-track-identities-v1".into(),
            path: identities.display().to_string(),
            sha256: sha256(&identities),
        };
        let bliss_artifact = ArtifactDescriptor {
            kind: "bliss-analysis-snapshot-v1".into(),
            path: bliss.display().to_string(),
            sha256: sha256(&bliss),
        };
        let catalogue_artifact = ArtifactDescriptor {
            kind: "lms-catalogue-snapshot-v1".into(),
            path: catalogue.display().to_string(),
            sha256: sha256(&catalogue),
        };
        let resources = vec![
            persist_resource(&persist),
            ResourceDescriptor {
                kind: "lms-catalogue-sqlite-v1".into(),
                path: catalogue.display().to_string(),
                access: ResourceAccess::ReadOnly,
            },
            ResourceDescriptor {
                kind: "lyrion-track-identities-sqlite-v1".into(),
                path: identities.display().to_string(),
                access: ResourceAccess::ReadOnly,
            },
            ResourceDescriptor {
                kind: "bliss-analysis-sqlite-v1".into(),
                path: bliss.display().to_string(),
                access: ResourceAccess::ReadOnly,
            },
        ];
        let options = serde_json::json!({"aggregate_identity_mode":"exact_bliss_credit"});
        let mut provider = LibrarySignalsState::default();
        provider
            .prepare_with_options(
                &options,
                &[
                    candidate_artifact.clone(),
                    snapshot_artifact.clone(),
                    bliss_artifact.clone(),
                    catalogue_artifact.clone(),
                    index_artifact.clone(),
                ],
                &resources,
            )
            .unwrap();
        assert_eq!(provider.aggregate_scope, Some("indexed_candidate_groups"));
        let totals = provider.aggregate_totals.as_ref().unwrap();
        let groups = totals.exact_candidate_groups(&["one".into()]);
        assert_eq!(
            totals
                .artist(groups["one"].artists[0])
                .unwrap()
                .playcount_sum,
            7
        );
        provider.reset();
        let compact_options = serde_json::json!({"diagnostic_level":"debug", "aggregate_identity_mode":"exact_bliss_credit", "exact_credit_index_source_hashes_v1": {
            "identities": snapshot_artifact.sha256, "bliss": bliss_artifact.sha256
        }});
        let (_, compact_diagnostics) = provider
            .prepare_with_options(
                &compact_options,
                &[
                    candidate_artifact.clone(),
                    catalogue_artifact.clone(),
                    index_artifact.clone(),
                ],
                &[resources[0].clone(), resources[1].clone()],
            )
            .expect("indexed scoring must not require unused source databases");
        let stages = &compact_diagnostics.details.unwrap()["prepare_stage_ms"];
        for name in [
            "artifact_verification",
            "history_aggregation",
            "candidate_lookup",
        ] {
            assert!(
                stages[name].as_u64().is_some(),
                "missing duration for {name}"
            );
        }
        assert_eq!(provider.aggregate_scope, Some("indexed_candidate_groups"));
        let mut invalid_options = compact_options.clone();
        invalid_options["exact_credit_index_source_hashes_v1"]["bliss"] =
            serde_json::json!("0".repeat(64));
        assert!(
            provider
                .prepare_with_options(
                    &invalid_options,
                    &[
                        candidate_artifact.clone(),
                        catalogue_artifact.clone(),
                        index_artifact.clone()
                    ],
                    &[resources[0].clone(), resources[1].clone()]
                )
                .is_err(),
            "index must reject a different Bliss source binding"
        );
        provider.reset();
        let mut index_wal = index_path.as_os_str().to_os_string();
        index_wal.push("-wal");
        fs::write(&index_wal, b"unverified sidecar").unwrap();
        assert!(
            provider
                .prepare_with_options(
                    &options,
                    &[
                        candidate_artifact.clone(),
                        snapshot_artifact.clone(),
                        bliss_artifact.clone(),
                        catalogue_artifact.clone(),
                        index_artifact.clone()
                    ],
                    &resources
                )
                .is_err(),
            "index sidecars must not escape the artifact hash"
        );
        fs::remove_file(&index_wal).unwrap();
        let mut bad_index = index_artifact.clone();
        bad_index.sha256 = "0".repeat(64);
        assert!(provider
            .prepare_with_options(
                &options,
                &[
                    candidate_artifact.clone(),
                    snapshot_artifact.clone(),
                    bliss_artifact.clone(),
                    catalogue_artifact.clone(),
                    bad_index
                ],
                &resources
            )
            .is_err());
        let mut bad_bliss = bliss_artifact.clone();
        bad_bliss.sha256 = "0".repeat(64);
        assert!(provider
            .prepare_with_options(
                &options,
                &[
                    candidate_artifact.clone(),
                    snapshot_artifact.clone(),
                    bad_bliss,
                    catalogue_artifact.clone(),
                    index_artifact.clone()
                ],
                &resources
            )
            .is_err());
        provider.reset();
        drop(source);
        let writer = Connection::open(&bliss).unwrap();
        writer
            .execute("UPDATE TracksV2 SET Artist='different' WHERE File='b'", [])
            .unwrap();
        drop(writer);
        let mut changed_bliss = bliss_artifact;
        changed_bliss.sha256 = sha256(&bliss);
        assert!(
            provider
                .prepare_with_options(
                    &options,
                    &[
                        candidate_artifact,
                        snapshot_artifact,
                        changed_bliss,
                        catalogue_artifact,
                        index_artifact
                    ],
                    &resources
                )
                .is_err(),
            "an authentic but outdated index must be rejected"
        );
    }

    #[test]
    fn aggregate_prepare_requires_a_trusted_catalogue_and_retains_snapshot_totals() {
        let persist = library_signal_fixture_database(&[
            ("one", 3, Some(0), None),
            ("two", 4, Some(0), None),
        ]);
        let catalogue = fixture_path("sqlite");
        let db = Connection::open(&catalogue).unwrap();
        db.execute_batch("CREATE TABLE tracks(id INTEGER PRIMARY KEY, urlmd5 TEXT, album INTEGER, primary_artist INTEGER); CREATE TABLE contributors(id INTEGER PRIMARY KEY, musicbrainz_id TEXT); CREATE TABLE contributor_track(track INTEGER, contributor INTEGER, role INTEGER); INSERT INTO tracks VALUES (1,'one',10,1),(2,'two',10,2); INSERT INTO contributor_track VALUES (1,2,6);").unwrap();
        drop(db);
        let (_path, artifact) = identity_artifact(&[("1", "one")]);
        let options = serde_json::json!({"aggregate_identity_mode":"shared_artist"});
        let mut provider = LibrarySignalsState::default();
        let error = provider
            .prepare_with_options(
                &options,
                std::slice::from_ref(&artifact),
                &[persist_resource(&persist)],
            )
            .unwrap_err();
        assert!(error.contains("lms-catalogue-sqlite-v1"));
        let catalogue_resource = ResourceDescriptor {
            kind: "lms-catalogue-sqlite-v1".to_owned(),
            path: catalogue.display().to_string(),
            access: ResourceAccess::ReadOnly,
        };
        provider
            .prepare_with_options(
                &options,
                std::slice::from_ref(&artifact),
                &[persist_resource(&persist), catalogue_resource.clone()],
            )
            .unwrap();
        let totals = provider.aggregate_totals.as_ref().unwrap();
        assert_eq!(provider.aggregate_scope, Some("candidate_groups"));
        assert_eq!(totals.album(10).unwrap().playcount_sum, 7);
        assert_eq!(totals.artist(2).unwrap().playcount_sum, 7);
        let response = provider.score("aggregate-test", &[candidate("candidate-one", "one")]);
        let GuidanceResponse::Scores { signals, .. } = response else {
            panic!("expected aggregate signals");
        };
        let album = signals
            .iter()
            .find(|signal| signal.channel == "album_playcount")
            .expect("album play-count observation");
        assert_eq!(album.observation.as_ref().unwrap()["playcount_sum"], 7);
        assert_eq!(album.observation.as_ref().unwrap()["track_count"], 2);
        assert!(signals
            .iter()
            .any(|signal| signal.channel == "artist_playcount"));
        assert!(signals
            .iter()
            .any(|signal| signal.channel == "album_last_played"));
        assert!(signals
            .iter()
            .any(|signal| signal.channel == "artist_last_played"));
        for channel in ["playcount", "album_playcount", "artist_playcount"] {
            let signal = signals
                .iter()
                .find(|signal| signal.channel == channel)
                .unwrap();
            assert_eq!(
                signal.observation.as_ref().unwrap()["guidance_family_v1"],
                "listening_playcount"
            );
        }
        for channel in ["last_played", "album_last_played", "artist_last_played"] {
            let signal = signals
                .iter()
                .find(|signal| signal.channel == channel)
                .unwrap();
            assert_eq!(
                signal.observation.as_ref().unwrap()["guidance_family_v1"],
                "listening_last_played"
            );
        }
        let sqlite = provider.connection.as_ref().unwrap();
        assert!(sqlite
            .execute("UPDATE catalogue.tracks SET album=99", [])
            .is_err());
        assert!(sqlite
            .execute("UPDATE tracks_persistent SET playCount=99", [])
            .is_err());
        assert_eq!(
            sqlite
                .query_row("SELECT count(*) FROM catalogue.tracks", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            2
        );
        let writer = Connection::open(&persist).unwrap();
        writer
            .execute(
                "UPDATE tracks_persistent SET playCount=99 WHERE urlmd5='one'",
                [],
            )
            .unwrap();
        assert_eq!(
            provider
                .aggregate_totals
                .as_ref()
                .unwrap()
                .album(10)
                .unwrap()
                .playcount_sum,
            7
        );
        assert_eq!(
            provider
                .connection
                .as_ref()
                .unwrap()
                .query_row(
                    "SELECT playCount FROM tracks_persistent WHERE urlmd5='one'",
                    [],
                    |row| row.get::<_, i64>(0)
                )
                .unwrap(),
            3
        );
        provider.reset();
        assert!(provider.aggregate_totals.is_none());
        provider.prepare_with_options(&serde_json::json!({"aggregate_identity_mode":"shared_artist", "omit_artist_aggregates":1}), &[artifact], &[persist_resource(&persist), catalogue_resource]).unwrap();
        let GuidanceResponse::Scores { signals, .. } =
            provider.score("album-only", &[candidate("candidate-one", "one")])
        else {
            panic!("expected scores");
        };
        assert!(signals
            .iter()
            .any(|signal| signal.channel == "album_playcount"));
        assert!(!signals
            .iter()
            .any(|signal| signal.channel.starts_with("artist_")));
    }

    #[test]
    fn version_metadata_identifies_library_signals_provider_and_spi() {
        let metadata = version_metadata_json();
        assert!(metadata.contains("\"program\":\"bliss-guidance-library-signals\""));
        assert!(metadata.contains("\"provider_id\":\"library-signals-guidance\""));
        assert!(metadata.contains("\"spi_version\":"));
    }
    fn fixture_path(extension: &str) -> PathBuf {
        let sequence = FIXTURE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock is after the Unix epoch")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "bliss-guidance-library-signals-{}-{timestamp}-{sequence}.{extension}",
            std::process::id()
        ))
    }
    fn sha256(path: &Path) -> String {
        format!("{:x}", Sha256::digest(fs::read(path).unwrap()))
    }
    fn candidate(id: &str, urlmd5: &str) -> Candidate {
        Candidate {
            candidate_id: id.to_owned(),
            lms_urlmd5: Some(urlmd5.to_owned()),
            database_file: None,
            title: None,
            artist: None,
            album: None,
            recording_mbid: None,
            artist_mbids: vec![],
        }
    }
    fn fixture_database(rows: &[(&str, u64)]) -> PathBuf {
        let path = fixture_path("sqlite");
        let connection = Connection::open(&path).unwrap();
        connection.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE tracks_persistent (urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER, added INTEGER);").unwrap();
        for (urlmd5, playcount) in rows {
            connection
                .execute(
                    "INSERT INTO tracks_persistent(urlmd5, playCount) VALUES (?1, ?2)",
                    params![urlmd5, playcount],
                )
                .unwrap();
        }
        path
    }
    fn library_signal_fixture_database(rows: &[(&str, u64, Option<u64>, Option<u64>)]) -> PathBuf {
        let path = fixture_path("sqlite");
        let connection = Connection::open(&path).unwrap();
        connection.execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE tracks_persistent (urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER, added INTEGER);",
        ).unwrap();
        for (urlmd5, playcount, last_played, added) in rows {
            connection
                .execute(
                    "INSERT INTO tracks_persistent(urlmd5, playCount, lastPlayed, added) VALUES (?1, ?2, ?3, ?4)",
                    params![urlmd5, playcount, last_played, added],
                )
                .unwrap();
        }
        path
    }
    fn identity_artifact(identities: &[(&str, &str)]) -> (PathBuf, ArtifactDescriptor) {
        let path = fixture_path("json");
        let payload = serde_json::json!({"schema_version":1,"schema_identity":"eligible-candidate-identities-v1","candidates": identities.iter().map(|(candidate_id,lms_urlmd5)| serde_json::json!({"candidate_id":candidate_id,"lms_urlmd5":lms_urlmd5})).collect::<Vec<_>>()});
        fs::write(&path, serde_json::to_vec(&payload).unwrap()).unwrap();
        let descriptor = ArtifactDescriptor {
            kind: "eligible-candidate-identities-v1".to_owned(),
            path: path.display().to_string(),
            sha256: sha256(&path),
        };
        (path, descriptor)
    }
    fn large_identity_artifact(count: usize) -> (PathBuf, ArtifactDescriptor) {
        let path = fixture_path("json");
        let candidates = (0..count)
            .map(|index| {
                serde_json::json!({
                    "candidate_id": format!("candidate-{index:06}"),
                    "lms_urlmd5": format!("url-{index:06}"),
                })
            })
            .collect::<Vec<_>>();
        let payload = serde_json::json!({
            "schema_version": 1,
            "schema_identity": "eligible-candidate-identities-v1",
            "candidates": candidates,
        });
        fs::write(&path, serde_json::to_vec(&payload).unwrap()).unwrap();
        let descriptor = ArtifactDescriptor {
            kind: "eligible-candidate-identities-v1".to_owned(),
            path: path.display().to_string(),
            sha256: sha256(&path),
        };
        (path, descriptor)
    }
    fn persist_resource(path: &Path) -> ResourceDescriptor {
        ResourceDescriptor {
            kind: "lms-persist-sqlite-v1".to_owned(),
            path: path.display().to_string(),
            access: ResourceAccess::ReadOnly,
        }
    }
    fn score(provider: &mut LibrarySignalsState, candidate_id: &str, urlmd5: &str) -> f64 {
        match provider.score("score", &[candidate(candidate_id, urlmd5)]) {
            GuidanceResponse::Scores { signals, .. } => {
                signals
                    .into_iter()
                    .find(|signal| signal.candidate_id == candidate_id)
                    .expect("candidate receives a signal")
                    .score
            }
            other => panic!("expected score response, got {other:?}"),
        }
    }
    #[test]
    fn manifest_identifies_library_signals_provider() {
        let manifest = LibrarySignalsState::manifest();
        assert_eq!(manifest.provider_id, "library-signals-guidance");
        assert_eq!(manifest.protocol, PROTOCOL_NAME);
        assert_eq!(
            manifest.capabilities,
            vec![Capability::GlobalCandidateGuidance]
        );
        assert!(manifest
            .channels
            .iter()
            .all(|channel| channel.scopes == vec![GuidanceScope::Global]));
    }
    #[test]
    fn manifest_identifies_library_signals_provider_and_all_lyrion_channels() {
        let manifest = LibrarySignalsState::manifest();
        assert_eq!(manifest.provider_id, "library-signals-guidance");
        assert_eq!(
            manifest
                .channels
                .iter()
                .map(|channel| channel.channel.as_str())
                .collect::<Vec<_>>(),
            vec![
                "playcount",
                "last_played",
                "library_age",
                "album_playcount",
                "artist_playcount",
                "album_last_played",
                "artist_last_played"
            ],
        );
        assert_eq!(
            manifest.configuration_schema.as_ref().unwrap()["properties"]
                ["listening_history_source"]["enum"],
            serde_json::json!(["lyrion", "alternative_play_count"]),
        );
    }

    #[test]
    fn apc_track_history_does_not_require_a_lyrion_persistent_row() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE tracks_persistent (urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER, added INTEGER); CREATE TABLE alternativeplaycount (urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER); INSERT INTO alternativeplaycount VALUES ('apc-only', 4, 123);").unwrap();
        let values = query_local_signals(
            &db,
            &["apc-only".into()],
            ListeningHistorySource::AlternativePlayCount,
        )
        .unwrap();
        assert_eq!(values["apc-only"].playcount, Some(4));
        assert_eq!(values["apc-only"].last_played, Some(123));
        assert_eq!(values["apc-only"].library_age, None);
    }

    #[test]
    fn alternative_play_count_replaces_listening_history_but_not_library_age() {
        let database = fixture_path("sqlite");
        let connection = Connection::open(&database).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE tracks_persistent (urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER, added INTEGER);
                 CREATE TABLE alternativeplaycount (urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER);
                 INSERT INTO tracks_persistent(urlmd5, playCount, lastPlayed, added) VALUES
                    ('low-native', 1, 100, 1000),
                    ('high-native', 20, 900, 9000),
                    ('missing-apc', 7, 700, 7000);
                 INSERT INTO alternativeplaycount(urlmd5, playCount, lastPlayed) VALUES
                    ('low-native', 30, 950),
                    ('high-native', 2, 200);",
            )
            .unwrap();
        let (artifact, descriptor) = identity_artifact(&[
            ("low-native", "low-native"),
            ("high-native", "high-native"),
            ("missing-apc", "missing-apc"),
        ]);
        let mut provider = LibrarySignalsState::default();
        let (_, diagnostics) = provider
            .prepare_with_options(
                &serde_json::json!({
                    "as_of_unix_seconds": 10_000,
                    "last_played_horizon_days": 30,
                    "library_age_horizon_days": 30,
                    "listening_history_source": "alternative_play_count",
                    "diagnostic_level": "debug",
                }),
                &[descriptor],
                &[persist_resource(&database)],
            )
            .unwrap();
        assert_eq!(
            diagnostics.details.as_ref().unwrap()["listening_history_source"],
            "alternative_play_count",
        );
        let prepare_events = diagnostics.details.as_ref().unwrap()["log_events_v1"]
            .as_array()
            .expect("prepare log events");
        assert!(prepare_events
            .iter()
            .any(|event| event["event"] == "library_signals_prepare_started"));
        assert!(prepare_events
            .iter()
            .any(|event| event["event"] == "library_signals_prepared"));
        assert!(prepare_events
            .iter()
            .any(|event| event["event"] == "library_signals_result_json"));
        assert_eq!(
            diagnostics.details.as_ref().unwrap()["source_by_channel"],
            serde_json::json!({
                "playcount": "alternative_play_count",
                "last_played": "alternative_play_count",
                "library_age": "lyrion",
            }),
            "provider diagnostics expose the effective source for every channel",
        );
        let GuidanceResponse::Scores {
            signals,
            diagnostics: score_diagnostics,
            ..
        } = provider.score(
            "score",
            &[
                candidate("low-native", "low-native"),
                candidate("high-native", "high-native"),
                candidate("missing-apc", "missing-apc"),
            ],
        )
        else {
            panic!("expected score response");
        };
        assert_eq!(
            score_diagnostics.details.as_ref().unwrap()["source_by_channel"],
            serde_json::json!({
                "playcount": "alternative_play_count",
                "last_played": "alternative_play_count",
                "library_age": "lyrion",
            }),
            "score diagnostics preserve the per-channel source provenance",
        );
        assert!(score_diagnostics.details.as_ref().unwrap()["log_events_v1"]
            .as_array()
            .expect("score log events")
            .iter()
            .any(|event| event["event"] == "library_signals_scored"));
        let observations = signals
            .iter()
            .map(|signal| {
                (
                    (signal.candidate_id.as_str(), signal.channel.as_str()),
                    signal.observation.as_ref(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            observations[&("low-native", "playcount")]
                .and_then(|value| value["playcount"].as_u64()),
            Some(30),
        );
        assert_eq!(
            observations[&("high-native", "playcount")]
                .and_then(|value| value["playcount"].as_u64()),
            Some(2),
        );
        assert_eq!(
            observations[&("low-native", "library_age")].and_then(|value| value["added"].as_u64()),
            Some(1000),
            "library age remains sourced from Lyrion",
        );
        assert!(
            !observations.contains_key(&("missing-apc", "playcount")),
            "a missing APC row is unknown rather than zero plays",
        );
        assert!(
            observations.contains_key(&("missing-apc", "library_age")),
            "a missing APC row does not discard native library age",
        );
        assert_eq!(
            signals
                .iter()
                .find(|signal| signal.candidate_id == "low-native" && signal.channel == "playcount")
                .and_then(|signal| signal.rationale.as_deref()),
            Some("Alternative Play Count play-count percentile 1.000"),
        );

        let _ = fs::remove_file(artifact);
        let _ = fs::remove_file(database);
    }

    #[test]
    fn alternative_play_count_requires_its_table() {
        let database = fixture_database(&[("song", 1)]);
        let (artifact, descriptor) = identity_artifact(&[("song", "song")]);
        let error = LibrarySignalsState::default()
            .prepare_with_options(
                &serde_json::json!({"listening_history_source": "alternative_play_count"}),
                &[descriptor],
                &[persist_resource(&database)],
            )
            .unwrap_err();
        assert!(error.contains("alternativeplaycount"));
        let _ = fs::remove_file(artifact);
        let _ = fs::remove_file(database);
    }

    #[test]
    fn listening_history_source_rejects_non_string_values() {
        let database = fixture_database(&[("song", 1)]);
        let (artifact, descriptor) = identity_artifact(&[("song", "song")]);
        let error = LibrarySignalsState::default()
            .prepare_with_options(
                &serde_json::json!({"listening_history_source": 1}),
                &[descriptor],
                &[persist_resource(&database)],
            )
            .unwrap_err();
        assert!(error.contains("listening_history_source"));
        let _ = fs::remove_file(artifact);
        let _ = fs::remove_file(database);
    }
    #[test]
    fn scores_last_played_and_library_age_monotonically_and_leaves_missing_rows_neutral() {
        let database = library_signal_fixture_database(&[
            ("old-unplayed", 0, None, Some(100)),
            ("recent-new", 12, Some(9_000), Some(9_000)),
        ]);
        let (artifact, descriptor) = identity_artifact(&[
            ("old-unplayed", "old-unplayed"),
            ("recent-new", "recent-new"),
            ("missing", "missing"),
        ]);
        let mut provider = LibrarySignalsState::default();
        provider
            .prepare_with_options(
                &serde_json::json!({
                    "as_of_unix_seconds": 10_000,
                    "last_played_horizon_days": 30,
                    "library_age_horizon_days": 30,
                }),
                &[descriptor],
                &[persist_resource(&database)],
            )
            .unwrap();
        let GuidanceResponse::Scores { signals, .. } = provider.score(
            "score",
            &[
                candidate("old-unplayed", "old-unplayed"),
                candidate("recent-new", "recent-new"),
                candidate("missing", "missing"),
            ],
        ) else {
            panic!("expected score response");
        };
        assert_eq!(
            signals
                .iter()
                .find(|signal| signal.candidate_id == "old-unplayed"
                    && signal.channel == "last_played")
                .and_then(|signal| signal.rationale.as_deref()),
            Some("Lyrion last-played signal (30-day horizon)"),
            "human-facing provenance omits the internal frozen reference timestamp",
        );
        assert_eq!(
            signals
                .iter()
                .find(|signal| signal.candidate_id == "recent-new" && signal.channel == "playcount")
                .and_then(|signal| signal.observation.as_ref())
                .and_then(|observation| observation.get("playcount"))
                .and_then(|value| value.as_u64()),
            Some(12),
            "play-count signal retains the raw observation for host presentation",
        );
        assert_eq!(
            signals
                .iter()
                .find(|signal| signal.candidate_id == "old-unplayed"
                    && signal.channel == "library_age")
                .and_then(|signal| signal.rationale.as_deref()),
            Some("Lyrion library-age signal (30-day horizon)"),
            "human-facing provenance omits the internal frozen reference timestamp",
        );
        for (channel, family) in [
            ("playcount", "listening_playcount"),
            ("last_played", "listening_last_played"),
        ] {
            let observation = signals
                .iter()
                .find(|signal| signal.candidate_id == "recent-new" && signal.channel == channel)
                .and_then(|signal| signal.observation.as_ref())
                .unwrap();
            assert_eq!(
                observation["guidance_family_v1"], family,
                "track-only signals declare the same family as aggregated signals"
            );
        }
        let values = signals
            .into_iter()
            .map(|signal| ((signal.candidate_id, signal.channel), signal.score))
            .collect::<BTreeMap<_, _>>();
        assert!(
            values[&("old-unplayed".to_owned(), "last_played".to_owned())]
                < values[&("recent-new".to_owned(), "last_played".to_owned())]
        );
        assert!(
            values[&("old-unplayed".to_owned(), "library_age".to_owned())]
                < values[&("recent-new".to_owned(), "library_age".to_owned())]
        );
        assert!(!values.contains_key(&("missing".to_owned(), "playcount".to_owned())));
        let _ = fs::remove_file(artifact);
        let _ = fs::remove_file(database);
    }

    #[test]
    fn frozen_time_options_match_lab_semantics_and_keep_the_sqlite_snapshot() {
        let as_of = 10_000_000_u64;
        let stale = as_of - (60 * 86_400);
        let database = library_signal_fixture_database(&[
            ("never", 0, Some(0), Some(0)),
            ("future", 4, Some(as_of + 60), Some(as_of + 60)),
            ("later", 7, Some(stale), Some(stale)),
        ]);
        let (artifact, descriptor) = identity_artifact(&[
            ("never", "never"),
            ("future", "future"),
            ("later", "later"),
            ("missing", "missing"),
        ]);
        let mut provider = LibrarySignalsState::default();
        provider
            .prepare_with_options(
                &serde_json::json!({
                    "as_of_unix_seconds": as_of,
                    "last_played_horizon_days": 30,
                    "library_age_horizon_days": 30,
                }),
                &[descriptor],
                &[persist_resource(&database)],
            )
            .unwrap();

        Connection::open(&database)
            .unwrap()
            .execute(
                "UPDATE tracks_persistent SET lastPlayed = ?1, added = ?1 WHERE urlmd5 = 'later'",
                params![as_of],
            )
            .unwrap();

        let GuidanceResponse::Scores { signals, .. } = provider.score(
            "score",
            &[
                candidate("never", "never"),
                candidate("future", "future"),
                candidate("later", "later"),
                candidate("missing", "missing"),
            ],
        ) else {
            panic!("expected score response");
        };
        let values = signals
            .into_iter()
            .map(|signal| ((signal.candidate_id, signal.channel), signal.score))
            .collect::<BTreeMap<_, _>>();

        assert_eq!(values[&("never".into(), "last_played".into())], -1.0);
        assert!(!values.contains_key(&("never".into(), "library_age".into())));
        assert_eq!(values[&("future".into(), "last_played".into())], 1.0);
        assert_eq!(values[&("future".into(), "library_age".into())], 1.0);
        assert!(values[&("later".into(), "last_played".into())] < 0.0);
        assert!(values[&("later".into(), "library_age".into())] < 0.0);
        assert!(!values.contains_key(&("missing".into(), "playcount".into())));

        let _ = fs::remove_file(artifact);
        let _ = fs::remove_file(database);
    }
    #[test]
    fn sqlite_snapshot_scores_known_zero_and_leaves_absent_rows_neutral() {
        let database = fixture_database(&[("zero", 0), ("favorite", 10)]);
        let (artifact, descriptor) = identity_artifact(&[
            ("zero", "zero"),
            ("missing", "missing"),
            ("favorite", "favorite"),
        ]);
        let mut provider = LibrarySignalsState::default();
        provider
            .prepare(&[descriptor], &[persist_resource(&database)])
            .unwrap();
        assert!(
            score(&mut provider, "zero", "zero") < score(&mut provider, "favorite", "favorite")
        );
        let GuidanceResponse::Scores { signals, .. } =
            provider.score("missing", &[candidate("missing", "missing")])
        else {
            panic!("expected score response");
        };
        assert!(signals.is_empty());
        let _ = fs::remove_file(artifact);
        let _ = fs::remove_file(database);
    }

    #[test]
    fn accepts_lyrion_camel_case_play_count_column() {
        let database = fixture_path("sqlite");
        let connection = Connection::open(&database).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE tracks_persistent (urlmd5 TEXT PRIMARY KEY, playCount INTEGER, lastPlayed INTEGER, added INTEGER);",
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO tracks_persistent(urlmd5, playCount) VALUES (?1, ?2)",
                params!["favorite", 10],
            )
            .unwrap();
        let (artifact, descriptor) = identity_artifact(&[("favorite", "favorite")]);
        let mut provider = LibrarySignalsState::default();

        provider
            .prepare(&[descriptor], &[persist_resource(&database)])
            .expect("Lyrion's playCount column must be accepted");
        assert_eq!(score(&mut provider, "favorite", "favorite"), -1.0);

        let _ = fs::remove_file(artifact);
        let _ = fs::remove_file(database);
    }
    #[test]
    fn equal_counts_use_the_same_average_rank_across_score_batches() {
        let database = fixture_database(&[("same-a", 5), ("same-b", 5), ("high", 20)]);
        let (artifact, descriptor) =
            identity_artifact(&[("same-a", "same-a"), ("same-b", "same-b"), ("high", "high")]);
        let mut provider = LibrarySignalsState::default();
        provider
            .prepare(&[descriptor], &[persist_resource(&database)])
            .unwrap();
        assert_eq!(
            score(&mut provider, "same-a", "same-a"),
            score(&mut provider, "same-b", "same-b")
        );
        assert!(score(&mut provider, "same-a", "same-a") < score(&mut provider, "high", "high"));
        let _ = fs::remove_file(artifact);
        let _ = fs::remove_file(database);
    }
    #[test]
    fn prepared_snapshot_ignores_a_later_external_database_update() {
        let database = fixture_database(&[("song", 1), ("other", 10)]);
        let (artifact, descriptor) = identity_artifact(&[("song", "song"), ("other", "other")]);
        let mut provider = LibrarySignalsState::default();
        provider
            .prepare(&[descriptor], &[persist_resource(&database)])
            .unwrap();
        // Establish the snapshot through a different candidate, leaving
        // `song` uncached when the concurrent write happens.
        assert_eq!(score(&mut provider, "other", "other"), 1.0);
        Connection::open(&database)
            .unwrap()
            .execute(
                "UPDATE tracks_persistent SET playcount = 999 WHERE urlmd5 = 'song'",
                [],
            )
            .unwrap();
        assert_eq!(score(&mut provider, "song", "song"), -1.0);
        let _ = fs::remove_file(artifact);
        let _ = fs::remove_file(database);
    }
    #[test]
    fn missing_persistent_schema_is_rejected_during_prepare() {
        let database = fixture_path("sqlite");
        Connection::open(&database).unwrap();
        let (artifact, descriptor) = identity_artifact(&[("song", "song")]);
        let error = LibrarySignalsState::default()
            .prepare(&[descriptor], &[persist_resource(&database)])
            .unwrap_err();
        assert!(error.contains("tracks_persistent"));
        let _ = fs::remove_file(artifact);
        let _ = fs::remove_file(database);
    }

    #[test]
    fn small_prepared_pool_reuses_known_and_missing_lookups_when_scoring() {
        let database = fixture_database(&[("known", 5), ("outside", 8)]);
        let (artifact, descriptor) =
            identity_artifact(&[("known", "known"), ("missing", "missing")]);
        let mut provider = LibrarySignalsState::default();
        provider
            .prepare(&[descriptor], &[persist_resource(&database)])
            .unwrap();
        let GuidanceResponse::Scores {
            signals,
            diagnostics,
            ..
        } = provider.score(
            "pool",
            &[candidate("known", "known"), candidate("missing", "missing")],
        )
        else {
            panic!("expected scores")
        };
        assert!(signals.iter().any(|signal| signal.candidate_id == "known"));
        assert!(!signals
            .iter()
            .any(|signal| signal.candidate_id == "missing"));
        assert_eq!(
            diagnostics.details.unwrap()["query_batches"].as_u64(),
            Some(0)
        );
        let GuidanceResponse::Scores {
            signals,
            diagnostics,
            ..
        } = provider.score("outside", &[candidate("outside", "outside")])
        else {
            panic!("expected scores")
        };
        assert!(signals
            .iter()
            .any(|signal| signal.candidate_id == "outside"));
        assert_eq!(
            diagnostics.details.unwrap()["query_batches"].as_u64(),
            Some(1)
        );
        let _ = fs::remove_file(artifact);
        let _ = fs::remove_file(database);
    }

    #[test]
    fn preparation_streams_a_200k_identity_population_in_bounded_batches() {
        let database = fixture_database(&[("url-000000", 0)]);
        let (artifact, descriptor) = large_identity_artifact(200_000);
        let mut provider = LibrarySignalsState::default();
        let (_, diagnostics) = provider
            .prepare(&[descriptor], &[persist_resource(&database)])
            .unwrap();
        let details = diagnostics.details.expect("preparation diagnostics");
        assert_eq!(details["eligible_candidates"].as_u64(), Some(200_000));
        assert!(
            details["max_prepare_lookup_batch"]
                .as_u64()
                .expect("bounded batch telemetry")
                <= SQLITE_BATCH_LIMIT as u64
        );
        assert!(provider.cached_signals.is_empty());

        let first = provider.score("first", &[candidate("candidate-000000", "url-000000")]);
        let second = provider.score("second", &[candidate("candidate-000000", "url-000000")]);
        assert!(matches!(first, GuidanceResponse::Scores { signals, .. } if signals.len() == 2));
        let GuidanceResponse::Scores { diagnostics, .. } = second else {
            panic!("expected cached score response");
        };
        assert_eq!(
            diagnostics.details.expect("score diagnostics")["cache_hits"].as_u64(),
            Some(1),
        );

        let _ = fs::remove_file(artifact);
        let _ = fs::remove_file(database);
    }
}
