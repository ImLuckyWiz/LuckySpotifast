//! Lyrics for the playing track, from a local file, Spicy Lyrics, AMLL TTML,
//! NetEase Cloud Music, Spotify, or LRCLIB.
//!
//! Matching starts with exact Spotify track ID lookups (Spicy Lyrics, AMLL)
//! when available, then falls back through NetEase, Spotify `color-lyrics`,
//! and LRCLIB (supporting Enhanced LRC word timestamps).

pub mod romanize;
pub mod spicy;
pub mod ttml;
pub mod waterfall;
pub mod yrc;

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};

pub use romanize::populate_romanization;
pub use spicy::from_spicy_json;
pub use ttml::parse_ttml;
pub use waterfall::{WaterfallEndpoints, fetch_for_source, run_waterfall};
pub use yrc::parse_yrc;

const API: &str = "https://lrclib.net/api";
/// Lyrics do not change; a cached answer is good for this long.
const CACHE_LIFETIME: Duration = Duration::from_secs(30 * 24 * 60 * 60);
/// A cached "none" is good for this long. Spotify's may be wrong and costs a
/// look at LRCLIB every time; LRCLIB's changes as people upload new songs.
const NONE_LIFETIME: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// A candidate this far from the playing track's length is another
/// recording, however well the names match.
const MAX_DRIFT_SECS: f64 = 30.0;
/// LRCLIB answers about one request a second and says how long to wait.
/// A search right after a missed exact lookup often lands in that second.
const RATE_LIMIT_RETRIES: u32 = 3;
const SERVICE_RETRIES: u32 = 1;
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(20);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// Any longer and the song may have moved on; the error shows instead,
/// and a click on it asks again.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(5);

/// Track metadata used for lyrics lookup.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Query {
    pub artist: String,
    pub title: String,
    pub album: String,
    pub duration_ms: u32,
    /// Spotify track ID extracted from `spotify:track:<id>`, when known.
    pub spotify_track_id: Option<String>,
}

/// Which provider supplied a `Lyrics` document.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LyricsSource {
    Local,
    SpicyLyrics,
    Amll,
    Spotify,
    NetEase,
    LrcLib,
}

impl LyricsSource {
    pub const ALL_REMOTE: [Self; 5] = [
        Self::SpicyLyrics,
        Self::Amll,
        Self::NetEase,
        Self::Spotify,
        Self::LrcLib,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::Local => "Local",
            Self::SpicyLyrics => "Spicy",
            Self::Amll => "AMLL",
            Self::Spotify => "Spotify",
            Self::NetEase => "NetEase",
            Self::LrcLib => "LRCLIB",
        }
    }

    pub fn full_label(self) -> &'static str {
        match self {
            Self::Local => "Local file",
            Self::SpicyLyrics => "Spicy Lyrics",
            Self::Amll => "AMLL TTML",
            Self::Spotify => "Spotify",
            Self::NetEase => "NetEase",
            Self::LrcLib => "LRCLIB",
        }
    }

    pub fn cache_slug(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::SpicyLyrics => "spicy",
            Self::Amll => "amll",
            Self::Spotify => "spotify",
            Self::NetEase => "netease",
            Self::LrcLib => "lrclib",
        }
    }
}

/// Granularity of a lyrics document's timing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LyricsKind {
    Syllable,
    #[default]
    Line,
    Plain,
}

impl LyricsKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Syllable => "Syllable",
            Self::Line => "Line",
            Self::Plain => "Plain",
        }
    }
}

/// Where an active Spicy Lyrics API key came from (never exposes the key).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpicyKeyOrigin {
    Settings,
    EnvVar,
    LuckyMatchConfig,
}

/// Resolves the Spicy Lyrics API key with precedence:
/// 1. Non-empty Spotifast setting
/// 2. `SPICY_LYRICS_API_KEY` environment variable
/// 3. Local LuckyMatch `config.json` (`spicyLyricsApiKey`) fallback
///
/// Never logs or prints the secret value.
pub fn resolve_spicy_api_key(setting: &str) -> Option<(String, SpicyKeyOrigin)> {
    resolve_spicy_api_key_with(
        setting,
        std::env::var("SPICY_LYRICS_API_KEY").ok().as_deref(),
        &luckymatch_config_candidates(),
    )
}

pub(crate) fn resolve_spicy_api_key_with(
    setting: &str,
    env_var: Option<&str>,
    config_candidates: &[PathBuf],
) -> Option<(String, SpicyKeyOrigin)> {
    let trimmed = setting.trim();
    if !trimmed.is_empty() {
        return Some((trimmed.to_string(), SpicyKeyOrigin::Settings));
    }
    if let Some(val) = env_var.map(str::trim).filter(|s| !s.is_empty()) {
        return Some((val.to_string(), SpicyKeyOrigin::EnvVar));
    }
    for path in config_candidates {
        if let Some(key) = read_spicy_key_from_luckymatch_config(path) {
            return Some((key, SpicyKeyOrigin::LuckyMatchConfig));
        }
    }
    None
}

fn luckymatch_config_candidates() -> Vec<PathBuf> {
    let mut paths = vec![PathBuf::from("/mnt/STORAGE/Lucky/Coding/LuckyMatch/config.json")];
    if let Some(base) = directories::BaseDirs::new() {
        paths.push(base.config_dir().join("LuckyMatch").join("config.json"));
    }
    #[cfg(windows)]
    if let Ok(appdata) = std::env::var("APPDATA")
        && !appdata.trim().is_empty()
    {
        paths.push(PathBuf::from(appdata).join("LuckyMatch").join("config.json"));
    }
    paths
}

fn read_spicy_key_from_luckymatch_config(path: &Path) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    let json: serde_json::Value = serde_json::from_str(&text).ok()?;
    json.get("spicyLyricsApiKey")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Line {
    /// When the line starts; `None` in lyrics that carry no timing.
    pub at_ms: Option<u32>,
    pub text: String,
    /// When each of the line's words starts, in order, with the byte offset
    /// the word takes in `text`. Empty when the lyrics time whole lines only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub words: Vec<Word>,
    /// True for duet / opposite-aligned lines (`OppositeAligned` or `ttm:agent="v2"`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub opposite_aligned: bool,
    /// Background vocal sub-lines attached to this line.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background: Vec<Line>,
    /// Transliteration or romanization of `text`, if supplied or computed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transliterated: Option<String>,
}

/// A word or syllable of a line that the lyrics time on its own.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Word {
    pub at_ms: u32,
    /// Where the word starts in its line's `text`, in bytes.
    pub start: usize,
    /// Explicit end time in milliseconds when supplied by Spicy/AMLL/YRC.
    /// `None` for Enhanced LRC (falls back to next word's `at_ms` / 1.5s cap).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_ms: Option<u32>,
    /// True when this syllable continues into the next without a space.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_part_of_word: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lyrics {
    pub lines: Vec<Line>,
    /// Every line has a time, so the panel can follow the song.
    pub synced: bool,
    /// The database knows there are no words.
    pub instrumental: bool,
    /// Provider that supplied these lyrics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<LyricsSource>,
    /// Timing granularity of these lyrics.
    #[serde(default)]
    pub kind: LyricsKind,
}

/// Intermediate syllable representation shared by `spicy`, `ttml`, and `yrc`.
#[derive(Clone, Debug)]
pub(crate) struct RawSyllable {
    pub text: String,
    pub transliterated: Option<String>,
    pub at_ms: u32,
    pub end_ms: u32,
    pub is_part_of_word: bool,
}

pub(crate) fn secs_to_ms(secs: f64) -> Option<u32> {
    if !secs.is_finite() || secs < 0.0 {
        return None;
    }
    Some((secs * 1000.0).round().clamp(0.0, f64::from(u32::MAX)) as u32)
}

pub(crate) fn build_line_from_syllables(
    syllables: Vec<RawSyllable>,
    opposite_aligned: bool,
    item_transliterated: Option<String>,
    background: Vec<Line>,
) -> Option<Line> {
    if syllables.is_empty() {
        return None;
    }
    let at_ms = syllables[0].at_ms;
    let count = syllables.len();
    let mut text = String::new();
    let mut words = Vec::with_capacity(count);
    let has_syl_tr = syllables.iter().any(|s| s.transliterated.is_some());
    let mut tr_buf = String::new();

    for (i, syl) in syllables.into_iter().enumerate() {
        let start = text.len();
        text.push_str(&syl.text);
        let is_last = i + 1 == count;
        if !is_last && !syl.is_part_of_word {
            text.push(' ');
        }
        if has_syl_tr {
            let piece = syl.transliterated.as_deref().unwrap_or(&syl.text);
            tr_buf.push_str(piece);
            if !is_last && !syl.is_part_of_word && !piece.ends_with(char::is_whitespace) {
                tr_buf.push(' ');
            }
        }
        words.push(Word {
            at_ms: syl.at_ms,
            start,
            end_ms: Some(syl.end_ms.max(syl.at_ms)),
            is_part_of_word: if is_last { false } else { syl.is_part_of_word },
        });
    }

    let transliterated = item_transliterated.or_else(|| {
        let trimmed = tr_buf.trim();
        (has_syl_tr && !trimmed.is_empty()).then(|| trimmed.to_string())
    });

    Some(Line {
        at_ms: Some(at_ms),
        text,
        words,
        opposite_aligned,
        background,
        transliterated,
    })
}

impl Line {
    /// Where the word at `index` ends: the next word's start, so the last
    /// word runs to the end of the line.
    pub fn word_end(&self, index: usize) -> usize {
        self.words
            .get(index + 1)
            .map_or(self.text.len(), |word| word.start)
    }
}

impl Lyrics {
    /// The line being sung at `position_ms`, or `None` before the first one
    /// starts and for lyrics without timing.
    pub fn active_line(&self, position_ms: u32) -> Option<usize> {
        if !self.synced {
            return None;
        }
        let started = self
            .lines
            .partition_point(|line| line.at_ms.is_some_and(|at| at <= position_ms));
        started.checked_sub(1)
    }

    /// Ranks lyrics quality so syllable-accurate providers upgrade lower tiers.
    pub fn quality_score(&self) -> u8 {
        let kind = match self.kind {
            LyricsKind::Syllable => LyricsKind::Syllable,
            LyricsKind::Line if self.lines.iter().any(|l| !l.words.is_empty()) => {
                LyricsKind::Syllable
            }
            LyricsKind::Line if self.synced => LyricsKind::Line,
            LyricsKind::Line => LyricsKind::Plain,
            LyricsKind::Plain => LyricsKind::Plain,
        };
        match (kind, self.source) {
            (_, Some(LyricsSource::Local)) => 100,
            (LyricsKind::Syllable, Some(LyricsSource::SpicyLyrics)) => 90,
            (LyricsKind::Syllable, Some(LyricsSource::Amll)) => 85,
            (LyricsKind::Syllable, Some(LyricsSource::Spotify)) => 80,
            (LyricsKind::Syllable, Some(LyricsSource::NetEase)) => 75,
            (LyricsKind::Syllable, Some(LyricsSource::LrcLib)) => 70,
            (LyricsKind::Line, Some(LyricsSource::Spotify)) => 65,
            (LyricsKind::Line, Some(LyricsSource::SpicyLyrics)) => 60,
            (LyricsKind::Line, Some(LyricsSource::Amll)) => 55,
            (LyricsKind::Line, Some(LyricsSource::NetEase)) => 50,
            (LyricsKind::Line, Some(LyricsSource::LrcLib)) => 45,
            (LyricsKind::Plain, _) => 10,
            (LyricsKind::Syllable, None) => 70,
            (LyricsKind::Line, None) => 45,
        }
    }

    /// Short display label combining source and granularity, e.g. `Spicy · Syllable`.
    pub fn badge_label(&self) -> String {
        let kind_label = match self.kind {
            LyricsKind::Syllable if self.source == Some(LyricsSource::LrcLib) => "Word",
            other => other.label(),
        };
        match self.source {
            Some(LyricsSource::Local) => LyricsSource::Local.label().to_string(),
            Some(source) => format!("{} · {}", source.label(), kind_label),
            None => kind_label.to_string(),
        }
    }
}

/// Parses Spotify's `color-lyrics` response.
pub fn from_spotify(json: &serde_json::Value) -> Option<Lyrics> {
    let lyrics = json.get("lyrics")?;
    let synced = lyrics.get("syncType").and_then(|value| value.as_str()) == Some("LINE_SYNCED");
    let lines: Vec<Line> = lyrics
        .get("lines")?
        .as_array()?
        .iter()
        .filter_map(|line| {
            let text = line.get("words")?.as_str()?.trim();
            if text.is_empty() || text == "\u{266a}" {
                return None;
            }
            let at_ms = line
                .get("startTimeMs")
                .and_then(|value| {
                    value
                        .as_str()
                        .and_then(|text| text.parse().ok())
                        .or_else(|| value.as_u64().and_then(|n| u32::try_from(n).ok()))
                })
                .filter(|_| synced);
            Some(Line {
                at_ms,
                text: text.to_string(),
                ..Line::default()
            })
        })
        .collect();
    if lines.is_empty() {
        return None;
    }
    let synced = synced && lines.iter().all(|line| line.at_ms.is_some());
    Some(Lyrics {
        lines,
        synced,
        instrumental: false,
        source: Some(LyricsSource::Spotify),
        kind: if synced {
            LyricsKind::Line
        } else {
            LyricsKind::Plain
        },
    })
}

/// The cached answer at `path`, while it is fresh.
pub fn cached(path: &Path) -> Option<Option<Lyrics>> {
    let answer = read_cache(&path.to_path_buf())?;
    if answer.is_none() && older_than(path, NONE_LIFETIME) {
        return None;
    }
    Some(answer)
}

/// Whether the file at `path` was written over `age` ago.
fn older_than(path: &Path, age: Duration) -> bool {
    std::fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .ok()
        .and_then(|modified| modified.elapsed().ok())
        .is_none_or(|elapsed| elapsed > age)
}

/// Remember an answer at `path`, `None` included.
pub fn store(path: &Path, found: &Option<Lyrics>) {
    write_cache(path, found);
}

/// A previously found transcription still helps during an outage. An old
/// negative answer must never turn a failed request into "no lyrics".
pub fn previously_found(path: &Path) -> Option<Lyrics> {
    read_cache_contents(path).flatten()
}

/// Fetches lyrics from LRCLIB for `query`, using the disk cache when available.
pub async fn fetch(
    http: &reqwest::Client,
    cache_dir: &Path,
    query: &Query,
) -> Result<Option<Lyrics>> {
    fetch_from(http, API, cache_dir, query).await
}

pub(crate) async fn fetch_from(
    http: &reqwest::Client,
    api: &str,
    cache_dir: &Path,
    query: &Query,
) -> Result<Option<Lyrics>> {
    let cache_path = cache_dir.join(format!("{}.json", cache_key(query)));
    if let Some(cached) = cached(&cache_path) {
        return Ok(cached);
    }
    let result = tokio::time::timeout(LOOKUP_TIMEOUT, lookup(http, api, query))
        .await
        .context("lyrics service did not respond in time")
        .and_then(|result| result);
    let found = match result {
        Ok(found) => found,
        Err(error) => return previously_found(&cache_path).map(Some).ok_or(error),
    };
    write_cache(&cache_path, &found);
    Ok(found)
}

pub(crate) async fn lookup(
    http: &reqwest::Client,
    api: &str,
    query: &Query,
) -> Result<Option<Lyrics>> {
    let title = clean_title(&query.title);
    let artist = clean_artist(&query.artist);
    if title.is_empty() || artist.is_empty() {
        return Ok(None);
    }
    let duration = (query.duration_ms / 1000).to_string();
    let mut exact = vec![
        ("artist_name", artist.as_str()),
        ("track_name", title.as_str()),
    ];
    if !query.album.trim().is_empty() {
        exact.push(("album_name", query.album.trim()));
    }
    if query.duration_ms > 0 {
        exact.push(("duration", duration.as_str()));
    }
    let exact_error = match get_from::<Record>(http, api, "/get", &exact).await {
        Ok(Some(record)) => {
            if let Some(lyrics) = record.lyrics() {
                return Ok(Some(lyrics));
            }
            None
        }
        Ok(None) => None,
        Err(error) => {
            let Some(wait) = search_after(&error) else {
                return Err(error);
            };
            tokio::time::sleep(wait).await;
            Some(error)
        }
    };
    let candidates = get_from::<Vec<Record>>(
        http,
        api,
        "/search",
        &[
            ("artist_name", artist.as_str()),
            ("track_name", title.as_str()),
        ],
    )
    .await?
    .unwrap_or_default();
    let found = pick(candidates, query).and_then(|record| record.lyrics());
    match (found, exact_error) {
        (None, Some(error)) => Err(error),
        (found, _) => Ok(found),
    }
}

#[derive(Debug)]
struct RequestFailure {
    status: reqwest::StatusCode,
    wait: Duration,
}

impl std::fmt::Display for RequestFailure {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "LRCLIB answered {}", self.status)
    }
}

impl std::error::Error for RequestFailure {}

fn service_busy(status: reqwest::StatusCode) -> bool {
    matches!(status.as_u16(), 502..=504)
}

fn search_after(error: &anyhow::Error) -> Option<Duration> {
    if let Some(failure) = error.downcast_ref::<RequestFailure>() {
        return (service_busy(failure.status) && failure.wait <= MAX_RETRY_AFTER)
            .then_some(failure.wait);
    }
    error
        .downcast_ref::<reqwest::Error>()
        .filter(|error| error.is_connect() || error.is_timeout())
        .map(|_| Duration::from_secs(1))
}

fn retry_after(headers: &reqwest::header::HeaderMap) -> Duration {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .map_or(Duration::from_secs(1), |value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .map_or(Duration::MAX, Duration::from_secs)
        })
}

async fn get_from<T: DeserializeOwned>(
    http: &reqwest::Client,
    api: &str,
    path: &str,
    params: &[(&str, &str)],
) -> Result<Option<T>> {
    let mut attempt = 0;
    let response = loop {
        let response = http
            .get(format!("{api}{path}"))
            .query(params)
            .header("Accept", "application/json")
            .timeout(REQUEST_TIMEOUT)
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .context("cannot reach LRCLIB")?;
        let retries = if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            RATE_LIMIT_RETRIES
        } else if service_busy(response.status()) {
            SERVICE_RETRIES
        } else {
            0
        };
        let wait = retry_after(response.headers());
        if attempt >= retries || wait > MAX_RETRY_AFTER {
            break response;
        }
        attempt += 1;
        tokio::time::sleep(wait).await;
    };
    let status = response.status();
    if status == reqwest::StatusCode::NOT_FOUND || status == reqwest::StatusCode::BAD_REQUEST {
        return Ok(None);
    }
    if !status.is_success() {
        return Err(RequestFailure {
            status,
            wait: retry_after(response.headers()),
        }
        .into());
    }
    Ok(Some(
        response
            .json()
            .await
            .context("unexpected answer from LRCLIB")?,
    ))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Record {
    track_name: String,
    artist_name: String,
    duration: Option<f64>,
    instrumental: bool,
    synced_lyrics: Option<String>,
    plain_lyrics: Option<String>,
}

impl Record {
    fn synced(&self) -> Option<&str> {
        self.synced_lyrics
            .as_deref()
            .filter(|text| !text.trim().is_empty())
    }

    fn plain(&self) -> Option<&str> {
        self.plain_lyrics
            .as_deref()
            .filter(|text| !text.trim().is_empty())
    }

    fn lyrics(&self) -> Option<Lyrics> {
        if self.instrumental {
            return Some(Lyrics {
                instrumental: true,
                source: Some(LyricsSource::LrcLib),
                kind: LyricsKind::Plain,
                ..Lyrics::default()
            });
        }
        if let Some(synced) = self.synced() {
            let lines = parse_lrc(synced);
            if !lines.is_empty() {
                let kind = if lines.iter().any(|l| !l.words.is_empty()) {
                    LyricsKind::Syllable
                } else {
                    LyricsKind::Line
                };
                return Some(Lyrics {
                    lines,
                    synced: true,
                    instrumental: false,
                    source: Some(LyricsSource::LrcLib),
                    kind,
                });
            }
        }
        let plain = self.plain()?;
        Some(Lyrics {
            lines: plain
                .lines()
                .map(|line| Line {
                    at_ms: None,
                    text: line.trim_end().to_string(),
                    ..Line::default()
                })
                .collect(),
            synced: false,
            instrumental: false,
            source: Some(LyricsSource::LrcLib),
            kind: LyricsKind::Plain,
        })
    }
}

fn score(record: &Record, query: &Query) -> Option<i64> {
    if !loose_match(&record.track_name, &clean_title(&query.title)) {
        return None;
    }
    let mut score = 0;
    if loose_match(&record.artist_name, &clean_artist(&query.artist)) {
        score += 1000;
    }
    if query.duration_ms > 0
        && let Some(duration) = record.duration.filter(|duration| *duration > 0.0)
    {
        let drift = (duration - f64::from(query.duration_ms) / 1000.0).abs();
        if drift > MAX_DRIFT_SECS {
            return None;
        }
        score += ((MAX_DRIFT_SECS - drift) * 10.0) as i64;
    }
    if record.synced().is_some() {
        score += 200;
    } else if record.plain().is_some() {
        score += 50;
    }
    Some(score)
}

fn pick(records: Vec<Record>, query: &Query) -> Option<Record> {
    let mut best: Option<(i64, Record)> = None;
    for record in records {
        let Some(score) = score(&record, query) else {
            continue;
        };
        if best.as_ref().is_none_or(|(held, _)| score > *held) {
            best = Some((score, record));
        }
    }
    best.map(|(_, record)| record)
}

// ---- names ----------------------------------------------------------------

const BRACKET_NOISE: &[&str] = &[
    "remaster",
    "remastered",
    "remix",
    "live",
    "acoustic",
    "version",
    "edit",
    "mix",
    "mono",
    "stereo",
    "deluxe",
    "bonus",
    "expanded",
    "explicit",
    "anniversary",
    "feat",
    "featuring",
    "with",
];

const SUFFIX_NOISE: &[&str] = &[
    "remaster",
    "remastered",
    "radio edit",
    "single version",
    "album version",
    "live",
    "mono",
    "stereo",
    "rerecorded",
    "re-recorded",
];

fn is_disposable(c: char) -> bool {
    matches!(c, '\u{200b}' | '\u{2060}'..='\u{2064}' | '\u{feff}')
}

fn has_phrase(text: &str, phrase: &str) -> bool {
    let words: Vec<String> = text
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric() && c != '-')
        .filter(|word| !word.is_empty())
        .map(|word| word.trim_matches('-').to_string())
        .collect();
    let wanted: Vec<&str> = phrase.split(' ').collect();
    words
        .windows(wanted.len())
        .any(|window| window.iter().zip(&wanted).all(|(a, b)| a == b))
}

/// Strips what a player adds to a title and a database leaves out:
/// "(Remastered 2011)", " - Live at Wembley", "feat. Someone".
pub fn clean_title(title: &str) -> String {
    let original: String = title.chars().filter(|c| !is_disposable(*c)).collect();
    let mut cleaned = String::with_capacity(original.len());
    let mut rest = original.as_str();
    while let Some(open) = rest.find(['(', '[']) {
        let closer = if rest[open..].starts_with('(') {
            ')'
        } else {
            ']'
        };
        let Some(close) = rest[open..].find(closer) else {
            break;
        };
        let inner = &rest[open + 1..open + close];
        let noisy = BRACKET_NOISE.iter().any(|word| has_phrase(inner, word));
        if noisy {
            cleaned.push_str(rest[..open].trim_end());
        } else {
            cleaned.push_str(&rest[..open + close + 1]);
        }
        rest = &rest[open + close + 1..];
    }
    cleaned.push_str(rest);
    let mut cleaned = cleaned.trim().to_string();
    let mut cut = None;
    for (index, _) in cleaned.match_indices(" - ") {
        let tail = &cleaned[index + 3..];
        if SUFFIX_NOISE.iter().any(|phrase| has_phrase(tail, phrase))
            || tail
                .split_whitespace()
                .next()
                .is_some_and(|word| word.len() == 4 && word.chars().all(|c| c.is_ascii_digit()))
                && has_phrase(tail, "version")
        {
            cut = Some(index);
            break;
        }
    }
    if let Some(index) = cut {
        cleaned.truncate(index);
    }
    let cleaned = strip_featuring(cleaned.trim());
    if cleaned.is_empty() {
        original.trim().to_string()
    } else {
        cleaned
    }
}

fn strip_featuring(text: &str) -> String {
    let mut lower = String::with_capacity(text.len());
    let mut starts: Vec<usize> = Vec::with_capacity(text.len() + 1);
    for (at, character) in text.char_indices() {
        for lowered in character.to_lowercase() {
            for _ in 0..lowered.len_utf8() {
                starts.push(at);
            }
            lower.push(lowered);
        }
    }
    starts.push(text.len());
    let mut cut = None;
    for marker in ["featuring", "feat", "ft"] {
        let mut from = 0;
        while let Some(found) = lower[from..].find(marker) {
            let start = from + found;
            let end = start + marker.len();
            let before = lower[..start]
                .trim_end()
                .trim_end_matches(['-', '('])
                .trim_end();
            let preceded = before.len() < start && !before.is_empty();
            let followed = lower[end..]
                .strip_prefix('.')
                .unwrap_or(&lower[end..])
                .starts_with(' ');
            if preceded && followed {
                let at = before.len();
                cut = Some(cut.map_or(at, |held: usize| held.min(at)));
                break;
            }
            from = end;
        }
    }
    match cut {
        Some(at) => text[..starts[at]].trim().to_string(),
        None => text.trim().to_string(),
    }
}

pub fn clean_artist(artist: &str) -> String {
    let original: String = artist.chars().filter(|c| !is_disposable(*c)).collect();
    let cleaned = strip_featuring(&original);
    let cleaned = cleaned.split(';').next().unwrap_or_default().trim();
    if cleaned.is_empty() {
        original.trim().to_string()
    } else {
        cleaned.to_string()
    }
}

fn normalize(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut space = false;
    for c in text.chars() {
        let folded = fold(c);
        if folded == '\'' || folded == '’' || folded == '`' {
            continue;
        }
        if folded == '&' {
            for word in [' ', 'a', 'n', 'd', ' '] {
                push_normalized(&mut out, &mut space, word);
            }
            continue;
        }
        push_normalized(&mut out, &mut space, folded);
    }
    out.trim().to_string()
}

fn push_normalized(out: &mut String, space: &mut bool, c: char) {
    if c.is_alphanumeric() {
        out.extend(c.to_lowercase());
        *space = false;
    } else if !*space {
        out.push(' ');
        *space = true;
    }
}

fn fold(c: char) -> char {
    match c {
        'À'..='Å' | 'à'..='å' => 'a',
        'Ç' | 'ç' => 'c',
        'È'..='Ë' | 'è'..='ë' => 'e',
        'Ì'..='Ï' | 'ì'..='ï' => 'i',
        'Ñ' | 'ñ' => 'n',
        'Ò'..='Ö' | 'Ø' | 'ò'..='ö' | 'ø' => 'o',
        'Ù'..='Ü' | 'ù'..='ü' => 'u',
        'Ý' | 'ý' | 'ÿ' => 'y',
        'ß' => 's',
        _ => c,
    }
}

fn loose_match(left: &str, right: &str) -> bool {
    let a = normalize(left);
    let b = normalize(right);
    if a.is_empty() || b.is_empty() {
        return false;
    }
    a == b || a.contains(&b) || b.contains(&a)
}

/// Lyrics from text a file holds: timed when its lines carry LRC stamps,
/// plain lines otherwise. `None` for text without words.
pub fn from_text(text: &str) -> Option<Lyrics> {
    if text.trim().is_empty() {
        return None;
    }
    let timed = parse_lrc(text);
    if !timed.is_empty() {
        let kind = if timed.iter().any(|l| !l.words.is_empty()) {
            LyricsKind::Syllable
        } else {
            LyricsKind::Line
        };
        return Some(Lyrics {
            lines: timed,
            synced: true,
            instrumental: false,
            source: Some(LyricsSource::Local),
            kind,
        });
    }
    Some(Lyrics {
        lines: text
            .trim()
            .lines()
            .map(|line| Line {
                at_ms: None,
                text: line.trim_end().to_string(),
                ..Line::default()
            })
            .collect(),
        synced: false,
        instrumental: false,
        source: Some(LyricsSource::Local),
        kind: LyricsKind::Plain,
    })
}

// ---- LRC ------------------------------------------------------------------

pub fn parse_lrc(text: &str) -> Vec<Line> {
    let mut lines = Vec::new();
    for raw in text.lines() {
        let mut rest = raw.trim_start();
        let mut times = Vec::new();
        while let Some(stamp) = leading_stamp(rest) {
            times.push(stamp.0);
            rest = &rest[stamp.1..];
        }
        let (mut body, mut words) = words_without_stamps(rest);
        if times.is_empty() {
            match words.first() {
                Some(first) => times.push(first.at_ms),
                None => continue,
            }
        }
        if words.first().is_some_and(|word| word.start > 0) {
            words.insert(
                0,
                Word {
                    at_ms: times[0],
                    start: 0,
                    end_ms: None,
                    is_part_of_word: false,
                },
            );
        }
        if body.trim().is_empty() {
            body.clear();
            words.clear();
        }
        for at_ms in &times {
            let shift = i64::from(*at_ms) - i64::from(times[0]);
            lines.push(Line {
                at_ms: Some(*at_ms),
                text: body.clone(),
                words: words
                    .iter()
                    .map(|word| Word {
                        at_ms: (i64::from(word.at_ms) + shift).clamp(0, i64::from(u32::MAX)) as u32,
                        start: word.start,
                        end_ms: word.end_ms,
                        is_part_of_word: word.is_part_of_word,
                    })
                    .collect(),
                ..Line::default()
            });
        }
    }
    lines.sort_by_key(|line| line.at_ms);
    lines
}

fn words_without_stamps(text: &str) -> (String, Vec<Word>) {
    let mut words = String::with_capacity(text.len());
    let mut timed = Vec::new();
    let mut rest = text.trim();
    while let Some(open) = rest.find('<') {
        words.push_str(&rest[..open]);
        let after = &rest[open + 1..];
        let candidate = after
            .find(['<', '>'])
            .filter(|at| after[*at..].starts_with('>'))
            .map(|at| &rest[open..open + at + 2]);
        let Some((at_ms, len)) = candidate.and_then(|text| stamp(text, '<', '>')) else {
            words.push('<');
            rest = after;
            continue;
        };
        rest = &rest[open + len..];
        if words.ends_with(' ') && rest.starts_with(' ') {
            rest = &rest[1..];
        }
        timed.push(Word {
            at_ms,
            start: words.len(),
            end_ms: None,
            is_part_of_word: false,
        });
    }
    words.push_str(rest);
    (words, timed)
}

pub(crate) fn leading_stamp(text: &str) -> Option<(u32, usize)> {
    stamp(text, '[', ']')
}

fn stamp(text: &str, open: char, close: char) -> Option<(u32, usize)> {
    let inner = text.strip_prefix(open)?;
    let end = inner.find(close)?;
    let body = &inner[..end];
    let (minutes, seconds) = body.split_once(':')?;
    let (seconds, fraction) = match seconds.find(['.', ':']) {
        Some(dot) => (&seconds[..dot], Some(&seconds[dot + 1..])),
        None => (seconds, None),
    };
    let minutes: u32 = minutes.parse().ok()?;
    let seconds: u32 = seconds.parse().ok()?;
    let fraction_ms = match fraction {
        Some(digits) if !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit()) => {
            let value: u32 = digits.chars().take(3).collect::<String>().parse().ok()?;
            value * 10u32.pow(3u32.saturating_sub(digits.len().min(3) as u32))
        }
        Some(_) => return None,
        None => 0,
    };
    let at_ms = minutes
        .checked_mul(60_000)?
        .checked_add(seconds.checked_mul(1_000)?)?
        .checked_add(fraction_ms)?;
    let len = end + open.len_utf8() + close.len_utf8();
    Some((at_ms, len))
}

// ---- cache ------------------------------------------------------------------

/// The shape of a cached answer. One written by another shape is read again,
/// so a cache never serves lyrics the parser no longer makes.
const CACHE_VERSION: u32 = 3;

#[derive(Serialize, Deserialize)]
struct Cached {
    #[serde(default)]
    version: u32,
    found: Option<Lyrics>,
}

fn cache_key(query: &Query) -> String {
    let digest = Sha1::digest(
        format!(
            "{}|{}|{}|{}",
            query.artist, query.title, query.album, query.duration_ms
        )
        .as_bytes(),
    );
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Per-source cache path, keyed by Spotify track ID when present so alternate
/// metadata formatting still hits the same cache entry.
pub fn source_cache_path(cache_dir: &Path, query: &Query, source: LyricsSource) -> PathBuf {
    let key = match query
        .spotify_track_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(id) => format!("id-{id}"),
        None => cache_key(query),
    };
    cache_dir.join(format!("{key}-{}.json", source.cache_slug()))
}

fn read_cache(path: &PathBuf) -> Option<Option<Lyrics>> {
    let modified = std::fs::metadata(path).ok()?.modified().ok()?;
    if modified.elapsed().unwrap_or(CACHE_LIFETIME) >= CACHE_LIFETIME {
        return None;
    }
    read_cache_contents(path)
}

fn read_cache_contents(path: &Path) -> Option<Option<Lyrics>> {
    let text = std::fs::read_to_string(path).ok()?;
    let cached = serde_json::from_str::<Cached>(&text).ok()?;
    (cached.version == CACHE_VERSION).then_some(cached.found)
}

fn write_cache(path: &Path, found: &Option<Lyrics>) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(text) = serde_json::to_string(&Cached {
        version: CACHE_VERSION,
        found: found.clone(),
    }) {
        let _ = std::fs::write(path, text);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn lrclib(
        answers: Vec<impl Into<String>>,
    ) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let answers: Vec<String> = answers.into_iter().map(Into::into).collect();
        let server = tokio::spawn(async move {
            let mut paths = Vec::new();
            for answer in answers {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = [0u8; 4096];
                let len = socket.read(&mut bytes).await.unwrap();
                assert!(len > 0);
                paths.push(
                    String::from_utf8_lossy(&bytes[..len])
                        .split_whitespace()
                        .nth(1)
                        .unwrap()
                        .split('?')
                        .next()
                        .unwrap()
                        .to_owned(),
                );
                socket.write_all(answer.as_bytes()).await.unwrap();
            }
            paths
        });
        (format!("http://{address}"), server)
    }

    const LIMITED: &str = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const UNAVAILABLE: &str = "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

    fn answer(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    fn outage_query() -> Query {
        Query {
            artist: "Artist".into(),
            title: "Song".into(),
            album: "Album".into(),
            duration_ms: 120_000,
            spotify_track_id: None,
        }
    }

    #[test]
    fn quality_scores_follow_waterfall_ranking() {
        let make = |kind, source| Lyrics {
            kind,
            source: Some(source),
            synced: kind != LyricsKind::Plain,
            ..Lyrics::default()
        };
        assert_eq!(make(LyricsKind::Line, LyricsSource::Local).quality_score(), 100);
        assert!(
            make(LyricsKind::Syllable, LyricsSource::SpicyLyrics).quality_score()
                > make(LyricsKind::Syllable, LyricsSource::Amll).quality_score()
        );
        assert!(
            make(LyricsKind::Syllable, LyricsSource::Amll).quality_score()
                > make(LyricsKind::Syllable, LyricsSource::NetEase).quality_score()
        );
        assert!(
            make(LyricsKind::Syllable, LyricsSource::NetEase).quality_score()
                > make(LyricsKind::Syllable, LyricsSource::LrcLib).quality_score()
        );
        assert!(
            make(LyricsKind::Syllable, LyricsSource::LrcLib).quality_score()
                > make(LyricsKind::Line, LyricsSource::Spotify).quality_score()
        );
        assert!(
            make(LyricsKind::Line, LyricsSource::Spotify).quality_score()
                > make(LyricsKind::Line, LyricsSource::SpicyLyrics).quality_score()
        );
        assert!(
            make(LyricsKind::Line, LyricsSource::SpicyLyrics).quality_score()
                > make(LyricsKind::Line, LyricsSource::Amll).quality_score()
        );
        assert!(
            make(LyricsKind::Line, LyricsSource::Amll).quality_score()
                > make(LyricsKind::Line, LyricsSource::NetEase).quality_score()
        );
        assert!(
            make(LyricsKind::Line, LyricsSource::NetEase).quality_score()
                > make(LyricsKind::Line, LyricsSource::LrcLib).quality_score()
        );
        assert_eq!(make(LyricsKind::Plain, LyricsSource::LrcLib).quality_score(), 10);
    }

    #[test]
    fn spicy_key_resolution_precedence() {
        let root = std::env::temp_dir().join(format!("spotifast-spicy-key-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let cfg = root.join("config.json");
        std::fs::write(&cfg, r#"{"spicyLyricsApiKey":"from-file"}"#).unwrap();

        assert_eq!(
            resolve_spicy_api_key_with("from-setting", Some("from-env"), &[cfg.clone()]),
            Some(("from-setting".into(), SpicyKeyOrigin::Settings))
        );
        assert_eq!(
            resolve_spicy_api_key_with("   ", Some("from-env"), &[cfg.clone()]),
            Some(("from-env".into(), SpicyKeyOrigin::EnvVar))
        );
        assert_eq!(
            resolve_spicy_api_key_with("", None, &[cfg]),
            Some(("from-file".into(), SpicyKeyOrigin::LuckyMatchConfig))
        );
        assert_eq!(resolve_spicy_api_key_with("", None, &[]), None);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn search_recovers_when_the_exact_lookup_stays_unavailable() {
        let found = answer(
            r#"[{"trackName":"Song","artistName":"Artist","duration":120,"syncedLyrics":"[00:01.00] A test line"}]"#,
        );
        let (api, server) =
            lrclib(vec![UNAVAILABLE.to_owned(), UNAVAILABLE.to_owned(), found]).await;
        let http = crate::http::plain_builder().no_proxy().build().unwrap();
        let lyrics = lookup(&http, &api, &outage_query()).await.unwrap().unwrap();
        assert!(lyrics.synced);
        assert_eq!(lyrics.lines[0].text, "A test line");
        assert_eq!(server.await.unwrap(), ["/get", "/get", "/search"]);
    }

    #[tokio::test]
    async fn a_short_503_is_retried_before_search() {
        let found = answer(r#"{"plainLyrics":"A test line"}"#);
        let (api, server) = lrclib(vec![UNAVAILABLE.to_owned(), found]).await;
        let http = crate::http::plain_builder().no_proxy().build().unwrap();
        assert!(
            lookup(&http, &api, &outage_query())
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(server.await.unwrap(), ["/get", "/get"]);
    }

    #[tokio::test]
    async fn an_empty_search_after_a_failed_exact_lookup_is_not_a_cached_miss() {
        let (api, server) = lrclib(vec![
            UNAVAILABLE.to_owned(),
            UNAVAILABLE.to_owned(),
            answer("[]"),
        ])
        .await;
        let root =
            std::env::temp_dir().join(format!("spotifast-lyrics-miss-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let http = crate::http::plain_builder().no_proxy().build().unwrap();
        assert!(
            fetch_from(&http, &api, &root, &outage_query())
                .await
                .is_err()
        );
        assert!(
            !root
                .join(format!("{}.json", cache_key(&outage_query())))
                .exists()
        );
        assert_eq!(server.await.unwrap(), ["/get", "/get", "/search"]);
    }

    #[tokio::test]
    async fn outages_keep_old_lyrics_without_renewing_their_cache_or_reusing_old_misses() {
        let http = crate::http::plain_builder().no_proxy().build().unwrap();
        let root =
            std::env::temp_dir().join(format!("spotifast-lyrics-stale-{}", std::process::id()));
        let path = root.join(format!("{}.json", cache_key(&outage_query())));
        for found in [from_text("[00:01.00] A test line"), None] {
            write_cache(&path, &found);
            let stale = std::time::SystemTime::now() - CACHE_LIFETIME - Duration::from_secs(60);
            std::fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_times(std::fs::FileTimes::new().set_modified(stale))
                .unwrap();
            assert!(read_cache(&path).is_none());
            let (api, server) = lrclib(vec![UNAVAILABLE; 4]).await;
            let result = fetch_from(&http, &api, &root, &outage_query()).await;
            if found.is_some() {
                assert_eq!(result.unwrap().unwrap().lines[0].text, "A test line");
            } else {
                assert!(result.is_err());
            }
            assert!(
                std::fs::metadata(&path)
                    .unwrap()
                    .modified()
                    .unwrap()
                    .elapsed()
                    .unwrap()
                    > CACHE_LIFETIME
            );
            assert_eq!(
                server.await.unwrap(),
                ["/get", "/get", "/search", "/search"]
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn a_miss_is_asked_again_after_a_week() {
        let http = crate::http::plain_builder().no_proxy().build().unwrap();
        let root =
            std::env::temp_dir().join(format!("spotifast-lyrics-week-{}", std::process::id()));
        let path = root.join(format!("{}.json", cache_key(&outage_query())));
        let eight_days = std::time::SystemTime::now() - Duration::from_secs(60 * 60 * 24 * 8);
        let age = |path: &Path| {
            std::fs::File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_times(std::fs::FileTimes::new().set_modified(eight_days))
                .unwrap();
        };

        write_cache(&path, &from_text("[00:01.00] Kept"));
        age(&path);
        let (api, _server) = lrclib(Vec::<String>::new()).await;
        let kept = fetch_from(&http, &api, &root, &outage_query()).await;
        assert_eq!(kept.unwrap().unwrap().lines[0].text, "Kept");

        write_cache(&path, &None);
        let (api, _server) = lrclib(Vec::<String>::new()).await;
        assert_eq!(
            fetch_from(&http, &api, &root, &outage_query())
                .await
                .unwrap(),
            None,
            "a fresh miss needs no request"
        );

        age(&path);
        let found = answer(r#"{"plainLyrics":"Uploaded since"}"#);
        let (api, server) = lrclib(vec![found]).await;
        let lyrics = fetch_from(&http, &api, &root, &outage_query())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lyrics.lines[0].text, "Uploaded since");
        assert_eq!(lyrics.source, Some(LyricsSource::LrcLib));
        assert_eq!(server.await.unwrap(), ["/get"]);
        assert_eq!(read_cache(&path), Some(Some(lyrics)));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn a_long_retry_after_is_not_shortened_or_bypassed_by_search() {
        let http = crate::http::plain_builder().no_proxy().build().unwrap();
        for wait in ["60", "Thu, 29 Oct 2099 12:00:00 GMT"] {
            let response = format!(
                "HTTP/1.1 503 Service Unavailable\r\nRetry-After: {wait}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let (api, server) = lrclib(vec![response]).await;
            let result =
                tokio::time::timeout(Duration::from_secs(1), lookup(&http, &api, &outage_query()))
                    .await
                    .unwrap();
            assert!(result.unwrap_err().to_string().contains("503"));
            assert_eq!(server.await.unwrap(), ["/get"]);
        }
    }

    #[tokio::test]
    async fn a_busy_lrclib_is_asked_again_when_it_says() {
        let found = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]";
        let (api, server) = lrclib(vec![LIMITED, LIMITED, found]).await;
        let http = crate::http::plain_builder().no_proxy().build().unwrap();
        let answer = get_from::<Vec<Record>>(&http, &api, "/search", &[]).await;
        assert!(matches!(answer, Ok(Some(records)) if records.is_empty()));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn a_lrclib_that_stays_busy_is_an_error() {
        let answers = vec![LIMITED; RATE_LIMIT_RETRIES as usize + 1];
        let (api, server) = lrclib(answers).await;
        let http = crate::http::plain_builder().no_proxy().build().unwrap();
        let answer = get_from::<Vec<Record>>(&http, &api, "/search", &[]).await;
        let error = answer.expect_err("still limited");
        assert!(error.to_string().contains("429"), "{error}");
        server.await.unwrap();
    }

    #[test]
    fn a_featuring_is_cut_where_it_starts_whatever_the_case_costs() {
        assert_eq!(
            clean_title("\u{130}\u{130} feat. Someone"),
            "\u{130}\u{130}"
        );
        assert_eq!(clean_artist("\u{130}zel feat. Someone"), "\u{130}zel");
        assert_eq!(
            clean_title("\u{1e9e} caf\u{e9} feat. Someone"),
            "\u{1e9e} caf\u{e9}"
        );
        assert_eq!(clean_title("Song feat. Someone"), "Song");
        assert_eq!(clean_title("Song ft. Someone"), "Song");
        assert_eq!(clean_artist("Artist featuring Other"), "Artist");
    }

    #[test]
    fn titles_lose_what_a_database_leaves_out() {
        assert_eq!(clean_title("Song (Remastered 2011)"), "Song");
        assert_eq!(clean_title("Song - Live at Wembley"), "Song");
        assert_eq!(clean_title("Song - 2009 Remaster"), "Song");
        assert_eq!(clean_title("Song (feat. Someone)"), "Song");
        assert_eq!(clean_title("Song feat. Someone"), "Song");
        assert_eq!(clean_title("Song ft. Someone"), "Song");
        assert_eq!(clean_title("Song (Part One)"), "Song (Part One)");
        assert_eq!(clean_title("Hyphen - Ated"), "Hyphen - Ated");
        assert_eq!(clean_title("(Remastered)"), "(Remastered)", "never empty");
        assert_eq!(clean_title("Feat\u{200b}ure"), "Feature");
    }

    #[test]
    fn a_featuring_after_a_dash_takes_the_dash_with_it() {
        assert_eq!(clean_title("Song - feat. Someone"), "Song");
        assert_eq!(clean_title("Song - ft. Someone"), "Song");
        assert_eq!(clean_title("Song - featuring Someone"), "Song");
        assert_eq!(clean_artist("Artist - feat. Guest"), "Artist");
        assert_eq!(clean_title("Hyphen - Ated feat. Someone"), "Hyphen - Ated");
    }

    #[test]
    fn artists_keep_their_first_name() {
        assert_eq!(clean_artist("TOOL;Tool"), "TOOL");
        assert_eq!(clean_artist("Artist feat. Guest"), "Artist");
        assert_eq!(clean_artist("Artist (feat. Guest)"), "Artist");
        assert_eq!(clean_artist("Beyoncé"), "Beyoncé");
    }

    #[test]
    fn matching_is_loose_about_case_accents_and_punctuation() {
        assert!(loose_match("Beyoncé", "beyonce"));
        assert!(loose_match("Rock & Roll", "rock and roll"));
        assert!(loose_match("Don't Stop", "dont stop"));
        assert!(loose_match("Song (Live)", "Song"));
        assert!(!loose_match("Something", "Else"));
        assert!(!loose_match("", "Else"));
    }

    fn record(track: &str, artist: &str, duration: f64, synced: bool) -> Record {
        Record {
            track_name: track.into(),
            artist_name: artist.into(),
            duration: Some(duration),
            instrumental: false,
            synced_lyrics: synced.then(|| "[00:01.00] a".to_string()),
            plain_lyrics: Some("a".to_string()),
        }
    }

    #[test]
    fn the_closest_length_wins_and_synced_breaks_ties() {
        let query = Query {
            artist: "Artist".into(),
            title: "Song".into(),
            album: String::new(),
            duration_ms: 200_000,
            spotify_track_id: None,
        };
        let picked = pick(
            vec![
                record("Song", "Artist", 260.0, true),
                record("Song", "Artist", 201.0, false),
                record("Song", "Artist", 202.0, true),
                record("Other", "Artist", 200.0, true),
            ],
            &query,
        )
        .unwrap();
        assert_eq!(picked.duration, Some(202.0));
        assert!(pick(vec![record("Song", "Artist", 400.0, true)], &query).is_none());
    }

    #[test]
    fn lrc_lines_parse_and_sort() {
        let lines = parse_lrc(
            "[ar:Someone]\n[00:12.50]First\n[00:05]Early\n[01:00.1][02:00.123]Twice\n\nNo stamp\n",
        );
        let times: Vec<u32> = lines.iter().filter_map(|line| line.at_ms).collect();
        assert_eq!(times, vec![5_000, 12_500, 60_100, 120_123]);
        assert_eq!(lines[0].text, "Early");
        assert_eq!(lines[2].text, "Twice");
        assert_eq!(lines[3].text, "Twice");
    }

    #[test]
    fn word_stamps_time_their_words_and_stay_out_of_them() {
        let lines = parse_lrc(
            "[00:18.89] <00:18.89>We're <00:19.25>no <00:19.53>strangers
             <00:22.82>You <00:23.23>know
             [00:30.00]Plain <00:30.40>line
             ",
        );
        let texts: Vec<&str> = lines.iter().map(|line| line.text.as_str()).collect();
        assert_eq!(texts, ["We're no strangers", "You know", "Plain line"]);
        let times: Vec<u32> = lines.iter().filter_map(|line| line.at_ms).collect();
        assert_eq!(times, vec![18_890, 22_820, 30_000]);
        let words: Vec<(u32, &str)> = lines[0]
            .words
            .iter()
            .enumerate()
            .map(|(index, word)| {
                (
                    word.at_ms,
                    lines[0].text[word.start..lines[0].word_end(index)].trim(),
                )
            })
            .collect();
        assert_eq!(
            words,
            [(18_890, "We're"), (19_250, "no"), (19_530, "strangers")]
        );
        assert_eq!(lines[2].words[0].at_ms, 30_000);
        assert_eq!(&lines[2].text[..lines[2].word_end(0)].trim(), &"Plain");
    }

    #[test]
    fn a_repeated_line_sings_its_words_again_from_its_own_start() {
        let lines = parse_lrc("[00:10][01:10]<00:10>one <00:11>two");
        assert_eq!(lines.len(), 2);
        let times =
            |line: &Line| -> Vec<u32> { line.words.iter().map(|word| word.at_ms).collect() };
        assert_eq!(times(&lines[0]), vec![10_000, 11_000]);
        assert_eq!(times(&lines[1]), vec![70_000, 71_000]);
        let lines = parse_lrc("[01:10][00:10]<01:10>one <01:11>two");
        assert_eq!(times(&lines[0]), vec![10_000, 11_000]);
        assert_eq!(times(&lines[1]), vec![70_000, 71_000]);
    }

    #[test]
    fn a_timed_line_with_no_words_keeps_its_note() {
        let lines = parse_lrc("[00:10]<00:10>");
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].text, "");
        assert!(lines[0].words.is_empty());
        let lines = parse_lrc("[00:10] <00:10>  <00:11>");
        assert_eq!(lines[0].text, "");
        assert!(lines[0].words.is_empty());
    }

    #[test]
    fn an_opener_that_never_closes_costs_one_pass() {
        let text = format!("{}>", "<".repeat(50_000));
        let lines = parse_lrc(&format!("[00:01]{text}"));
        assert_eq!(lines[0].text, text);
        assert!(lines[0].words.is_empty());
    }

    #[test]
    fn a_stamp_past_the_millisecond_range_is_text() {
        let lines = parse_lrc("[00:01]one <71583:00>two");
        assert_eq!(lines[0].text, "one <71583:00>two");
        assert!(lines[0].words.is_empty());
        assert!(parse_lrc("[71583:00]Huge").is_empty());
    }

    #[test]
    fn a_word_stamp_that_is_not_one_is_a_word() {
        let lines = parse_lrc("[00:05.00]I <3 <00:05.50>you");
        assert_eq!(lines[0].text, "I <3 you");
        assert_eq!(lines[0].words.len(), 2);
        assert_eq!(&lines[0].text[..lines[0].word_end(0)], "I <3 ");
    }

    #[test]
    fn cache_entries_from_another_shape_are_read_again() {
        let root =
            std::env::temp_dir().join(format!("spotifast-lyrics-shape-{}", std::process::id()));
        let path = root.join("old.json");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            &path,
            r#"{"version":2,"found":{"lines":[],"synced":false,"instrumental":false}}"#,
        )
        .unwrap();
        assert!(read_cache_contents(&path).is_none());
        std::fs::write(
            &path,
            format!(
                r#"{{"version":{CACHE_VERSION},"found":{{"lines":[],"synced":false,"instrumental":false}}}}"#
            ),
        )
        .unwrap();
        assert!(read_cache_contents(&path).is_some());
        write_cache(&path, &from_text("[00:01.00] A test line"));
        assert!(read_cache_contents(&path).is_some());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn the_active_line_is_the_last_one_started() {
        let lyrics = Lyrics {
            lines: parse_lrc("[00:05]a\n[00:10]b\n[00:15]c"),
            synced: true,
            instrumental: false,
            ..Lyrics::default()
        };
        assert_eq!(lyrics.active_line(0), None);
        assert_eq!(lyrics.active_line(5_000), Some(0));
        assert_eq!(lyrics.active_line(12_000), Some(1));
        assert_eq!(lyrics.active_line(99_000), Some(2));
        let plain = Lyrics {
            lines: vec![Line::default()],
            synced: false,
            instrumental: false,
            ..Lyrics::default()
        };
        assert_eq!(plain.active_line(5_000), None);
    }

    #[test]
    fn records_turn_into_lyrics() {
        let mut instrumental = record("Song", "Artist", 100.0, false);
        instrumental.instrumental = true;
        assert!(instrumental.lyrics().unwrap().instrumental);
        let synced = record("Song", "Artist", 100.0, true).lyrics().unwrap();
        assert!(synced.synced);
        let plain = record("Song", "Artist", 100.0, false).lyrics().unwrap();
        assert!(!plain.synced);
        assert_eq!(plain.lines.len(), 1);
        let nothing = Record::default();
        assert!(nothing.lyrics().is_none());
    }
}
