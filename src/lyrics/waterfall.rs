//! Multi-source streaming lyrics waterfall (Spicy Lyrics, AMLL TTML, NetEase,
//! Spotify `color-lyrics`, and LRCLIB).

use std::future::Future;
use std::path::Path;
use std::time::Duration;

use anyhow::Result;
use serde_json::Value;
use tokio::sync::mpsc;

use super::romanize::populate_romanization;
use super::spicy::from_spicy_json;
use super::ttml::parse_ttml;
use super::yrc::parse_yrc;
use super::{
    API as DEFAULT_LRCLIB_API, Lyrics, LyricsKind, LyricsSource, Query, cached, clean_artist,
    clean_title, fetch_from, parse_lrc, source_cache_path, store,
};

const FAST_TIMEOUT: Duration = Duration::from_millis(3500);
const SPICY_TIMEOUT: Duration = Duration::from_secs(35);
const SPICY_HEAD_START: Duration = Duration::from_millis(2200);

const DEFAULT_SPICY_BASE_URL: &str = "https://api.spicylyrics.org";
const DEFAULT_AMLL_BASE_URL: &str =
    "https://raw.githubusercontent.com/amll-dev/amll-ttml-db/main/spotify-lyrics";
const DEFAULT_NETEASE_BASE_URL: &str = "https://music.163.com";

#[derive(Clone, Debug)]
pub struct WaterfallEndpoints {
    pub spicy_base_url: String,
    pub amll_base_url: String,
    pub netease_base_url: String,
    pub lrclib_api: String,
    pub spicy_head_start: Duration,
}

impl Default for WaterfallEndpoints {
    fn default() -> Self {
        Self {
            spicy_base_url: DEFAULT_SPICY_BASE_URL.to_string(),
            amll_base_url: DEFAULT_AMLL_BASE_URL.to_string(),
            netease_base_url: DEFAULT_NETEASE_BASE_URL.to_string(),
            lrclib_api: DEFAULT_LRCLIB_API.to_string(),
            spicy_head_start: SPICY_HEAD_START,
        }
    }
}

/// Runs the multi-source lyrics waterfall and streams discovered results to `tx`.
/// Returns an `Err` message only when nothing was found and at least one
/// provider failed with an error.
pub async fn run_waterfall<F, Fut>(
    http: &reqwest::Client,
    endpoints: &WaterfallEndpoints,
    cache_dir: &Path,
    query: &Query,
    spicy_api_key: Option<&str>,
    force_refresh: bool,
    spotify_fn: F,
    tx: mpsc::UnboundedSender<Lyrics>,
) -> Result<(), String>
where
    F: FnOnce(bool) -> Fut,
    Fut: Future<Output = Option<Lyrics>>,
{
    let mut best_score = 0u8;
    let mut first_error: Option<String> = None;

    // 1. Check fresh per-source cache entries first.
    if !force_refresh {
        for source in [
            LyricsSource::SpicyLyrics,
            LyricsSource::Amll,
            LyricsSource::NetEase,
            LyricsSource::Spotify,
            LyricsSource::LrcLib,
        ] {
            let path = source_cache_path(cache_dir, query, source);
            if let Some(Some(mut found)) = cached(&path) {
                found.source = Some(source);
                populate_romanization(&mut found);
                best_score = best_score.max(found.quality_score());
                let _ = tx.send(found);
            }
        }
        if best_score >= 85 {
            return Ok(());
        }
    }

    let spotify_id = query
        .spotify_track_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    // 2. Spicy Lyrics Official API (spawned with a head start so it never stalls faster tiers).
    let mut spicy_handle = match (
        spotify_id.clone(),
        spicy_api_key.map(str::trim).filter(|s| !s.is_empty()),
    ) {
        (Some(track_id), Some(key)) => {
            let http_c = http.clone();
            let endpoints_c = endpoints.clone();
            let key = key.to_string();
            Some(tokio::spawn(async move {
                fetch_spicy(&http_c, &endpoints_c, &track_id, &key).await
            }))
        }
        _ => None,
    };

    if let Some(handle) = spicy_handle.as_mut() {
        tokio::select! {
            res = handle => {
                spicy_handle = None;
                if let Ok(Some(mut found)) = res {
                    populate_romanization(&mut found);
                    let path = source_cache_path(cache_dir, query, LyricsSource::SpicyLyrics);
                    store(&path, &Some(found.clone()));
                    best_score = best_score.max(found.quality_score());
                    let _ = tx.send(found);
                    if best_score >= 90 {
                        return Ok(());
                    }
                }
            }
            _ = tokio::time::sleep(endpoints.spicy_head_start) => {}
        }
    }

    // 3. AMLL TTML DB.
    if let Some(track_id) = spotify_id.as_deref()
        && let Some(mut found) = fetch_amll(http, endpoints, track_id).await
    {
        populate_romanization(&mut found);
        let path = source_cache_path(cache_dir, query, LyricsSource::Amll);
        store(&path, &Some(found.clone()));
        best_score = best_score.max(found.quality_score());
        let _ = tx.send(found);
        if best_score >= 85 {
            return Ok(());
        }
    }

    // 4. NetEase Cloud Music (YRC syllable or LRC line) + Spotify `color-lyrics`.
    if let Some(mut found) = fetch_netease(http, endpoints, query).await {
        populate_romanization(&mut found);
        let path = source_cache_path(cache_dir, query, LyricsSource::NetEase);
        store(&path, &Some(found.clone()));
        best_score = best_score.max(found.quality_score());
        let _ = tx.send(found);
    }

    if let Some(mut found) = spotify_fn(force_refresh).await {
        found.source = Some(LyricsSource::Spotify);
        populate_romanization(&mut found);
        let path = source_cache_path(cache_dir, query, LyricsSource::Spotify);
        store(&path, &Some(found.clone()));
        best_score = best_score.max(found.quality_score());
        let _ = tx.send(found);
    }

    // 5. LRCLIB fallback (with Enhanced LRC word timestamps).
    if best_score < 70 {
        let lrclib_res = if force_refresh {
            super::lookup(http, &endpoints.lrclib_api, query)
                .await
                .map(|found| {
                    let path = source_cache_path(cache_dir, query, LyricsSource::LrcLib);
                    store(&path, &found);
                    found
                })
        } else {
            let path = source_cache_path(cache_dir, query, LyricsSource::LrcLib);
            match cached(&path) {
                Some(hit) => Ok(hit),
                None => fetch_from(http, &endpoints.lrclib_api, cache_dir, query)
                    .await
                    .inspect(|found| store(&path, found)),
            }
        };
        match lrclib_res {
            Ok(Some(mut found)) => {
                found.source = Some(LyricsSource::LrcLib);
                populate_romanization(&mut found);
                best_score = best_score.max(found.quality_score());
                let _ = tx.send(found);
            }
            Ok(None) => {}
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(format!("{error:#}"));
                }
            }
        }
    }

    // 6. Wait for a still-running Spicy Lyrics task so it can upgrade lower tiers.
    if best_score < 90
        && let Some(handle) = spicy_handle
        && let Ok(Some(mut found)) = handle.await
    {
        populate_romanization(&mut found);
        let path = source_cache_path(cache_dir, query, LyricsSource::SpicyLyrics);
        store(&path, &Some(found.clone()));
        best_score = best_score.max(found.quality_score());
        let _ = tx.send(found);
    }

    if best_score == 0
        && let Some(error) = first_error
    {
        return Err(error);
    }
    Ok(())
}

/// Fetches lyrics from a single requested provider (bypassing `best_score`
/// short-circuits). Uses the per-source cache unless `force_refresh` is true.
pub async fn fetch_for_source(
    http: &reqwest::Client,
    endpoints: &WaterfallEndpoints,
    cache_dir: &Path,
    query: &Query,
    source: LyricsSource,
    spicy_api_key: Option<&str>,
    force_refresh: bool,
) -> Result<Option<Lyrics>> {
    let path = source_cache_path(cache_dir, query, source);
    if !force_refresh && let Some(Some(mut found)) = cached(&path) {
        found.source = Some(source);
        populate_romanization(&mut found);
        return Ok(Some(found));
    }

    let result = match source {
        LyricsSource::SpicyLyrics => {
            let (Some(track_id), Some(key)) = (
                query
                    .spotify_track_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
                spicy_api_key.map(str::trim).filter(|s| !s.is_empty()),
            ) else {
                return Ok(None);
            };
            Ok(fetch_spicy(http, endpoints, track_id, key).await)
        }
        LyricsSource::Amll => {
            let Some(track_id) = query
                .spotify_track_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return Ok(None);
            };
            Ok(fetch_amll(http, endpoints, track_id).await)
        }
        LyricsSource::NetEase => Ok(fetch_netease(http, endpoints, query).await),
        LyricsSource::LrcLib => {
            if force_refresh {
                super::lookup(http, &endpoints.lrclib_api, query).await
            } else {
                fetch_from(http, &endpoints.lrclib_api, cache_dir, query).await
            }
        }
        LyricsSource::Local | LyricsSource::Spotify => return Ok(None),
    };

    match result {
        Ok(Some(mut found)) => {
            found.source = Some(source);
            populate_romanization(&mut found);
            store(&path, &Some(found.clone()));
            Ok(Some(found))
        }
        Ok(None) => Ok(None),
        Err(error) => Err(error),
    }
}

async fn fetch_spicy(
    http: &reqwest::Client,
    endpoints: &WaterfallEndpoints,
    track_id: &str,
    api_key: &str,
) -> Option<Lyrics> {
    let base = endpoints.spicy_base_url.trim_end_matches('/');
    let url = format!("{base}/v1/lyrics/{}", urlencoding::encode(track_id));
    let resp = http
        .get(&url)
        .timeout(SPICY_TIMEOUT)
        .bearer_auth(api_key)
        .header(reqwest::header::USER_AGENT, "LuckySpotifast/0.19")
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let json: Value = resp.json().await.ok()?;
    from_spicy_json(&json)
}

async fn fetch_amll(
    http: &reqwest::Client,
    endpoints: &WaterfallEndpoints,
    track_id: &str,
) -> Option<Lyrics> {
    let base = endpoints.amll_base_url.trim_end_matches('/');
    let url = format!("{base}/{}.ttml", urlencoding::encode(track_id));
    let resp = http.get(&url).timeout(FAST_TIMEOUT).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let text = resp.text().await.ok()?;
    parse_ttml(&text)
}

async fn fetch_netease(
    http: &reqwest::Client,
    endpoints: &WaterfallEndpoints,
    query: &Query,
) -> Option<Lyrics> {
    let title = clean_title(&query.title);
    let artist = clean_artist(&query.artist);
    let search_q = format!("{title} {artist}");
    if search_q.trim().is_empty() {
        return None;
    }

    let base = endpoints.netease_base_url.trim_end_matches('/');
    let search_url = format!(
        "{base}/api/cloudsearch/pc?type=1&limit=5&s={}",
        urlencoding::encode(&search_q)
    );
    let ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36";

    let search_resp = http
        .get(&search_url)
        .timeout(FAST_TIMEOUT)
        .header(reqwest::header::USER_AGENT, ua)
        .send()
        .await
        .ok()?;
    if !search_resp.status().is_success() {
        return None;
    }
    let search_json: Value = search_resp.json().await.ok()?;
    let songs = search_json.pointer("/result/songs")?.as_array()?;
    if songs.is_empty() {
        return None;
    }

    let dur_ms = u64::from(query.duration_ms);
    let candidate = if dur_ms > 0 {
        songs
            .iter()
            .find(|s| {
                s.get("dt")
                    .and_then(Value::as_u64)
                    .is_some_and(|dt| dt.abs_diff(dur_ms) <= 4500)
            })
            .unwrap_or(&songs[0])
    } else {
        &songs[0]
    };
    let song_id = candidate.get("id")?.as_u64()?;
    let lyric_url = format!("{base}/api/song/lyric?id={song_id}&lv=-1&tv=-1&rv=-1&yv=-1");
    let lyric_resp = http
        .get(&lyric_url)
        .timeout(FAST_TIMEOUT)
        .header(reqwest::header::USER_AGENT, ua)
        .send()
        .await
        .ok()?;
    if !lyric_resp.status().is_success() {
        return None;
    }

    let lyric_json: Value = lyric_resp.json().await.ok()?;
    if let Some(yrc) = lyric_json.pointer("/yrc/lyric").and_then(Value::as_str)
        && let Some(lyrics) = parse_yrc(yrc)
    {
        return Some(lyrics);
    }
    if let Some(lrc) = lyric_json.pointer("/lrc/lyric").and_then(Value::as_str) {
        let lines = parse_lrc(lrc);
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
                source: Some(LyricsSource::NetEase),
                kind,
            });
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    fn temp_cache_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "spotifast-waterfall-{tag}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn spicy_syllable(text: &str) -> String {
        json!({
            "Body": {
                "Type": "Syllable",
                "Content": [{
                    "Type": "Vocal",
                    "Lead": {
                        "StartTime": 1.0,
                        "EndTime": 2.0,
                        "Syllables": [{ "Text": text, "StartTime": 1.0, "EndTime": 2.0, "IsPartOfWord": false }]
                    }
                }]
            }
        })
        .to_string()
    }

    async fn mock_server(
        handler: impl Fn(&str) -> (u16, &'static str, String, Duration) + Send + Sync + 'static,
    ) -> WaterfallEndpoints {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handler = Arc::new(handler);
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let handler = handler.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let target = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let (status, ct, body, delay) = handler(target);
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    let reason = if status == 200 { "OK" } else { "Not Found" };
                    let resp = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                });
            }
        });
        let base = format!("http://{addr}");
        WaterfallEndpoints {
            spicy_base_url: format!("{base}/spicy"),
            amll_base_url: format!("{base}/amll"),
            netease_base_url: format!("{base}/netease"),
            lrclib_api: format!("{base}/lrclib"),
            spicy_head_start: Duration::from_millis(60),
        }
    }

    #[tokio::test]
    async fn fast_spicy_short_circuits_lower_tiers() {
        let cache_dir = temp_cache_dir("fast-spicy");
        let endpoints = mock_server(|path| {
            if path.starts_with("/spicy/v1/lyrics/abc") {
                (200, "application/json", spicy_syllable("Fast"), Duration::ZERO)
            } else {
                panic!("lower tier should not be queried: {path}");
            }
        })
        .await;
        let query = Query {
            artist: "A".into(),
            title: "T".into(),
            album: String::new(),
            duration_ms: 120_000,
            spotify_track_id: Some("abc".into()),
        };
        let http = crate::http::plain_builder().no_proxy().build().unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        run_waterfall(
            &http,
            &endpoints,
            &cache_dir,
            &query,
            Some("fake-key"),
            true,
            |_| async { None },
            tx,
        )
        .await
        .unwrap();
        let first = rx.recv().await.unwrap();
        assert_eq!(first.source, Some(LyricsSource::SpicyLyrics));
        assert_eq!(first.lines[0].text, "Fast");
        let _ = std::fs::remove_dir_all(&cache_dir);
    }

    #[tokio::test]
    async fn slow_spicy_lets_netease_stream_first_then_upgrades() {
        let cache_dir = temp_cache_dir("slow-spicy");
        let endpoints = mock_server(|path| {
            if path.starts_with("/spicy/v1/lyrics/slow") {
                (
                    200,
                    "application/json",
                    spicy_syllable("Upgraded"),
                    Duration::from_millis(180),
                )
            } else if path.starts_with("/netease/api/cloudsearch/pc") {
                (
                    200,
                    "application/json",
                    r#"{"result":{"songs":[{"id":42,"dt":120000}]}}"#.into(),
                    Duration::ZERO,
                )
            } else if path.starts_with("/netease/api/song/lyric") {
                (
                    200,
                    "application/json",
                    r#"{"yrc":{"lyric":"[1000,1000](1000,500,0)Quick"}}"#.into(),
                    Duration::ZERO,
                )
            } else {
                (404, "text/plain", String::new(), Duration::ZERO)
            }
        })
        .await;
        let query = Query {
            artist: "A".into(),
            title: "T".into(),
            album: String::new(),
            duration_ms: 120_000,
            spotify_track_id: Some("slow".into()),
        };
        let http = crate::http::plain_builder().no_proxy().build().unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        run_waterfall(
            &http,
            &endpoints,
            &cache_dir,
            &query,
            Some("fake-key"),
            true,
            |_| async { None },
            tx,
        )
        .await
        .unwrap();
        let first = rx.recv().await.unwrap();
        let second = rx.recv().await.unwrap();
        assert_eq!(first.source, Some(LyricsSource::NetEase));
        assert_eq!(second.source, Some(LyricsSource::SpicyLyrics));
        assert!(second.quality_score() > first.quality_score());
        let _ = std::fs::remove_dir_all(&cache_dir);
    }

    #[tokio::test]
    async fn manual_fetch_for_source_returns_requested_provider() {
        let cache_dir = temp_cache_dir("manual");
        let endpoints = mock_server(|path| {
            if path.starts_with("/spicy/v1/lyrics/m1") {
                (
                    200,
                    "application/json",
                    r#"{"Body":{"Type":"Line","Content":[{"StartTime":1.0,"EndTime":2.0,"Text":"Manual line"}]}}"#.into(),
                    Duration::ZERO,
                )
            } else {
                (404, "text/plain", String::new(), Duration::ZERO)
            }
        })
        .await;
        let query = Query {
            artist: "A".into(),
            title: "T".into(),
            album: String::new(),
            duration_ms: 120_000,
            spotify_track_id: Some("m1".into()),
        };
        let http = crate::http::plain_builder().no_proxy().build().unwrap();
        let found = fetch_for_source(
            &http,
            &endpoints,
            &cache_dir,
            &query,
            LyricsSource::SpicyLyrics,
            Some("fake-key"),
            false,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(found.source, Some(LyricsSource::SpicyLyrics));
        assert_eq!(found.kind, LyricsKind::Line);
        assert_eq!(found.lines[0].text, "Manual line");
        let _ = std::fs::remove_dir_all(&cache_dir);
    }
}
