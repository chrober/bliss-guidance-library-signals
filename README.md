# bliss-guidance-library-signals

`bliss-guidance-library-signals` is an optional
[Bliss guidance SPI](https://github.com/chrober/bliss-playlist-guidance-spi)
provider for Lyrion's own listening and library history. It supplies
normalized signals while leaving Bliss as the authority for acoustic
similarity, eligibility, repeat windows, and route validity.

| Channel | Source in Lyrion `persist.db` | What its signed host policy can prefer |
| --- | --- | --- |
| `playcount` | `tracks_persistent.playCount` | less- or more-played tracks |
| `last_played` | `tracks_persistent.lastPlayed` | longer-unheard or recently played tracks |
| `library_age` | `tracks_persistent.added` | older or newer library additions |
| `album_playcount`, `artist_playcount` | sums of track play counts grouped by Lyrion album or artist identity | albums or artists with fewer or more track plays |
| `album_last_played`, `artist_last_played` | most recent known track play in each album or artist group | longer-unheard or recently played albums and artists |

Album and artist play counts sum track plays, not complete listening sessions.
The host combines enabled track, album and artist influences within bounded
play-count and last-played families. The Lyrion provider resolves the selected
artist identity policy. Exact Bliss-credit artist aggregation requires extra
trusted identity inputs and remains neutral in time-limited Lab sessions; see
the [provider design](https://github.com/chrober/lms-guidance-library-signals/blob/main/LISTENING_HISTORY_AGGREGATES_DESIGN.md).

When the separately installed Alternative Play Count plugin is enabled, the
Lyrion provider can explicitly select `alternativeplaycount.playCount` and
`alternativeplaycount.lastPlayed` for track and aggregate listening channels. Library age
always remains sourced from `tracks_persistent.added`. Missing APC rows are
neutral for APC-derived signals rather than being treated as zero plays.
Prepare and score diagnostics expose the effective source for each channel in
`source_by_channel`, allowing hosts to report provenance without changing
their established selection-log formats.

The provider is started by a compatible native guidance host such as
[bliss-playlist-optimizer](https://github.com/chrober/bliss-playlist-optimizer),
not by Lyrion directly. The separately installed
[Lyrion provider plugin](https://github.com/chrober/lms-guidance-library-signals)
supplies trusted, read-only database descriptors; the host supplies frozen
eligible candidate identities. The provider does not require Alternative Play Count
(APC). APC-specific skip, last-skipped, DPSV, and detailed-history guidance
remains separate future work.

```mermaid
flowchart LR
    L[Lyrion provider plugin] -->|source option + trusted resources| H[Compatible native guidance host]
    H -->|prepare and bounded score requests| P[Library signals provider]
    D[(persist.db)] -->|tracks_persistent + optional alternativeplaycount| P
    C[(Lyrion catalog)] -->|album and artist identities| P
    P -->|track, album, artist and library-age signals| H
```

At preparation, the provider verifies the identity artifact, opens one
read-only SQLite snapshot, freezes `as_of_unix_seconds` plus the configured
last-played and library-age horizons, and retains only the play-count
distribution. Date channels use BlissMixerLab's exponential saturation curve:
never played is distinct from an unknown row, future dates are treated as new,
and ages beyond a horizon taper rather than growing without limit. At scoring,
the provider queries only the host's already-admitted candidate batch and caches
those job-local results. Rows missing from `tracks_persistent`, and missing or
zero `added` values, remain neutral rather than receiving invented ranks.

See the [SPI contract](https://github.com/chrober/bliss-playlist-guidance-spi)
for the host-neutral JSONL protocol and the optimizer repository for the
host-side orchestration.

## Diagnostics

The trusted `diagnostic_level` prepare option selects `warning`, `info`, or
`debug` event production. Information events report candidate counts,
effective per-channel sources, and known-value coverage. Debug events add the
sanitized prepare request, read-only database query/cache statistics, the
prepared result summary, and score-batch counts.

These are bounded `guidance_log_event_v1` objects in ordinary SPI diagnostics,
not free-form native output. The owning Lyrion provider renders them; scoring
remains network-free and a logging failure is always neutral.

## Source snapshots

The release workflow builds a source snapshot from its exact Git commit and
vendors the locked Cargo dependencies. After unpacking, run
`cargo build --locked --offline` from `source/` with the required Rust and platform build
tools installed. `SOURCE_MANIFEST.json` lists dependency metadata and available
notice files; it is not a legal review. Existing releases may predate this step.
The release also includes a checksummed ZIP of collected dependency license and notice material.
