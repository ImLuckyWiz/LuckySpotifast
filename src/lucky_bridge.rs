//! lucky_bridge.rs - Servidor HTTP REST y WebSocket integrado para control remoto y streaming.
//!
//! 1. Servidor de control LAN (por defecto en `0.0.0.0:8766` o `SPOTIFAST_LISTEN_ADDR` / `SPOTIFAST_PORT`):
//!    Permite a agentes y servicios en la red local (ej. Hermes) consultar estado, letras,
//!    cola, buscar y reproducir música, saltar pistas, ajustar volumen, etc. tanto por HTTP
//!    REST como por WebSocket bidireccional con eventos en tiempo real.
//!
//! 2. Cliente WebSocket saliente:
//!    Se conecta automáticamente en segundo plano a `ws://127.0.0.1:8765/spotifast`
//!    (o `SPOTIFAST_WS_URL` / `SPOTIFAST_HUB_URL`) para sincronizar con herramientas de streaming.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc as std_mpsc};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{broadcast, mpsc, oneshot, RwLock};
use tokio_tungstenite::tungstenite::Message;

/// Representación simplificada de una canción para el bridge y la API REST/WS.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SimplifiedTrack {
    pub uri: String,
    pub name: String,
    pub artists: String,
    pub cover: String,
    pub duration_ms: u32,
    pub explicit: bool,
}

impl From<&crate::api::models::Track> for SimplifiedTrack {
    fn from(t: &crate::api::models::Track) -> Self {
        let cover = t
            .album
            .as_ref()
            .and_then(|a| a.images.get(1).or_else(|| a.images.first()))
            .map(|img| img.url.clone())
            .unwrap_or_default();
        Self {
            uri: t.uri.clone(),
            name: t.name.clone(),
            artists: t.artist_names(),
            cover,
            duration_ms: t.duration_ms,
            explicit: t.explicit,
        }
    }
}

/// Contenido individual de una línea de letra formateada para el hub.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct HubLyricsContent {
    pub text: String,
    pub start_time: f64,
    pub end_time: f64,
}

/// Payload completo de letras que espera el bridge WebSocket / overlay de letras.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct HubLyricsPayload {
    pub r#type: String,
    pub content: Vec<HubLyricsContent>,
}

/// Convierte la estructura de letras de Spotifast al formato Line del bridge WebSocket.
pub fn format_lyrics_for_hub(
    lyrics: &crate::lyrics::Lyrics,
    duration_ms: u32,
) -> Option<HubLyricsPayload> {
    if !lyrics.synced || lyrics.lines.is_empty() {
        return None;
    }
    let mut content = Vec::new();
    for (i, line) in lyrics.lines.iter().enumerate() {
        let Some(at_ms) = line.at_ms else { continue };
        let start_time = at_ms as f64 / 1000.0;
        let end_time = lyrics
            .lines
            .get(i + 1)
            .and_then(|next| next.at_ms)
            .map(|next_ms| next_ms as f64 / 1000.0)
            .unwrap_or_else(|| (duration_ms as f64 / 1000.0).max(start_time + 5.0));

        content.push(HubLyricsContent {
            text: line.text.clone(),
            start_time,
            end_time,
        });
    }
    if content.is_empty() {
        return None;
    }
    Some(HubLyricsPayload {
        r#type: "Line".to_string(),
        content,
    })
}

/// Petición de catálogo resuelta por el Worker del backend de Spotifast.
pub enum CatalogRequest {
    TrackByUri {
        id: String,
        reply: oneshot::Sender<Result<SimplifiedTrack, String>>,
    },
    SearchTracks {
        query: String,
        limit: Option<usize>,
        reply: oneshot::Sender<Result<Vec<SimplifiedTrack>, String>>,
    },
    ArtistById {
        id: String,
        reply: oneshot::Sender<Result<(String, String), String>>,
    },
    ArtistGenres {
        id: String,
        reply: oneshot::Sender<Result<Vec<String>, String>>,
    },
}

/// Comando de UI/reproductor procesado en el frame principal de Spotifast.
pub enum UiCommand {
    Enqueue {
        uri: String,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Dequeue {
        uri: String,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    QueueUris {
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Skip {
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Previous {
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Play {
        reply: oneshot::Sender<Result<Value, String>>,
    },
    PlayUri {
        uri: String,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Pause {
        reply: oneshot::Sender<Result<Value, String>>,
    },
    TogglePlay {
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Seek {
        position_ms: u32,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    GetVolume {
        reply: oneshot::Sender<Result<Value, String>>,
    },
    SetVolume {
        volume: f64,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    ClearQueue {
        reply: oneshot::Sender<Result<Value, String>>,
    },
    GetNowPlaying {
        reply: oneshot::Sender<Result<Value, String>>,
    },
    GetQueue {
        reply: oneshot::Sender<Result<Value, String>>,
    },
}

/// Eventos salientes desde Spotifast hacia los clientes WebSocket.
#[derive(Clone, Debug)]
pub enum BridgeEvent {
    Track(Value),
    Progress(Value),
    Lyrics(Value),
    Log(String),
}

/// Estado en memoria compartido para respuestas rápidas de la API.
#[derive(Default, Clone, Debug)]
pub struct BridgeState {
    pub last_track: Option<Value>,
    pub last_progress: Option<Value>,
    pub last_lyrics: Option<Value>,
}

/// Handle mantenido por App para interactuar con la tarea de WebSocket en segundo plano.
pub struct AppBridgeHandle {
    ui_cmd_rx: std_mpsc::Receiver<UiCommand>,
    event_tx: mpsc::UnboundedSender<BridgeEvent>,
    connect_generation: Arc<AtomicU64>,
    #[cfg(target_os = "linux")]
    pcm: Arc<PcmController>,
}

#[cfg(target_os = "linux")]
pub fn bridge_socket_path() -> std::path::PathBuf {
    if let Ok(dir) = std::env::var("XDG_RUNTIME_DIR") {
        if !dir.is_empty() {
            return std::path::PathBuf::from(dir).join("luckyspotifast-bridge.sock");
        }
    }
    let uid = unsafe { libc::geteuid() };
    std::env::temp_dir().join(format!("luckyspotifast-bridge-{uid}.sock"))
}

#[cfg(target_os = "linux")]
impl Drop for AppBridgeHandle {
    fn drop(&mut self) {
        self.pcm.close();
        let _ = std::fs::remove_file(bridge_socket_path());
    }
}

#[cfg(target_os = "linux")]
#[derive(Clone)]
struct PcmController {
    tap: Arc<crate::vis::AudioTap>,
    ring: Arc<std::sync::Mutex<Option<Arc<crate::radio_pcm::Ring>>>>,
}

#[cfg(target_os = "linux")]
impl PcmController {
    fn new(tap: Arc<crate::vis::AudioTap>) -> Arc<Self> {
        Arc::new(Self {
            tap,
            ring: Arc::new(std::sync::Mutex::new(None)),
        })
    }

    fn open(&self) -> Result<Value, String> {
        let mut guard = self.ring.lock().unwrap_or_else(|p| p.into_inner());
        let ring = match guard.as_ref() {
            Some(existing) if existing.path().exists() => Arc::clone(existing),
            _ => {
                // Drop old ring before recreating the same path so Drop doesn't unlink the new file.
                self.tap.set_radio_shm(None);
                *guard = None;
                let created = Arc::new(
                    crate::radio_pcm::Ring::create(crate::radio_pcm::default_path())
                        .map_err(|e| format!("failed to create PCM SHM ring: {e}"))?,
                );
                self.tap.set_radio_shm(Some(Arc::clone(&created)));
                *guard = Some(Arc::clone(&created));
                created
            }
        };
        Ok(serde_json::json!({
            "ok": true,
            "path": ring.path().to_string_lossy(),
            "magic": std::str::from_utf8(&crate::radio_pcm::MAGIC).unwrap_or("LSFPCM01"),
            "sampleRate": crate::radio_pcm::SAMPLE_RATE,
            "channels": crate::radio_pcm::CHANNELS,
            "capacityFrames": crate::radio_pcm::CAPACITY_FRAMES,
            "format": "f32le",
            "pid": std::process::id(),
        }))
    }

    fn mute(&self, muted: bool, lease_ms: u64) -> Value {
        crate::radio_pcm::set_mute_lease(muted, lease_ms);
        serde_json::json!({
            "ok": true,
            "muted": crate::radio_pcm::is_muted(),
        })
    }

    fn close(&self) -> Value {
        crate::radio_pcm::clear_mute();
        self.tap.set_radio_shm(None);
        *self.ring.lock().unwrap_or_else(|p| p.into_inner()) = None;
        serde_json::json!({
            "ok": true,
            "closed": true,
        })
    }
}

impl AppBridgeHandle {
    /// Drena el siguiente comando de UI pendiente (no bloqueante).
    pub fn try_recv_ui_cmd(&self) -> Option<UiCommand> {
        self.ui_cmd_rx.try_recv().ok()
    }

    /// Drena todos los comandos de UI pendientes.
    pub fn drain_ui_commands(&self) -> Vec<UiCommand> {
        let mut cmds = Vec::new();
        while let Ok(cmd) = self.ui_cmd_rx.try_recv() {
            cmds.push(cmd);
        }
        cmds
    }

    /// Envía un evento hacia el hub y los clientes conectados.
    pub fn send_event(&self, event: BridgeEvent) {
        let _ = self.event_tx.send(event);
    }

    /// Retorna un clon del sender de eventos para enviar eventos sin retener un préstamo de AppBridgeHandle.
    pub fn event_sender(&self) -> mpsc::UnboundedSender<BridgeEvent> {
        self.event_tx.clone()
    }

    /// Retorna el contador de conexiones exitosas para detectar reconexiones.
    pub fn connect_generation(&self) -> u64 {
        self.connect_generation.load(Ordering::Relaxed)
    }
}

// ---------- Algoritmo de normalización y ranking de canciones ----------

/// Detecta links y URIs de Spotify en el texto.
pub fn extract_uri(text: &str) -> Option<String> {
    if let Some(pos) = text.find("open.spotify.com/") {
        let rest = &text[pos..];
        if let Some(track_pos) = rest.find("/track/") {
            let after_track = &rest[track_pos + 7..];
            let id: String = after_track
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric())
                .collect();
            if !id.is_empty() {
                return Some(format!("spotify:track:{id}"));
            }
        }
    }
    if let Some(pos) = text.find("spotify:track:") {
        let after_prefix = &text[pos + 14..];
        let id: String = after_prefix
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric())
            .collect();
        if !id.is_empty() {
            return Some(format!("spotify:track:{id}"));
        }
    }
    None
}

/// Normaliza texto a minúsculas, elimina diacríticos comunes, apóstrofes y signos.
pub fn norm(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c.to_ascii_lowercase() {
            'á' | 'à' | 'ä' | 'â' | 'ã' | 'å' => out.push('a'),
            'é' | 'è' | 'ë' | 'ê' => out.push('e'),
            'í' | 'ì' | 'ï' | 'î' => out.push('i'),
            'ó' | 'ò' | 'ö' | 'ô' | 'õ' => out.push('o'),
            'ú' | 'ù' | 'ü' | 'û' => out.push('u'),
            'ñ' => out.push('n'),
            'ç' => out.push('c'),
            '\'' | '’' | '`' => {}
            c if c.is_ascii_alphanumeric() => out.push(c),
            _ => out.push(' '),
        }
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn words_of(q: &str) -> Vec<String> {
    norm(q)
        .split_whitespace()
        .map(|s| s.to_string())
        .collect()
}

pub fn matched(t: &SimplifiedTrack, words: &[String]) -> usize {
    let combined = format!("{} {}", t.name, t.artists);
    let have: HashSet<String> = words_of(&combined).into_iter().collect();
    words.iter().filter(|w| have.contains(*w)).count()
}

pub fn best_match(list: &[SimplifiedTrack], query: &str) -> Option<SimplifiedTrack> {
    if list.is_empty() {
        return None;
    }
    let words = words_of(query);
    let mut best_idx = 0;
    let mut best_score = f64::NEG_INFINITY;
    for (i, t) in list.iter().enumerate() {
        let score = (matched(t, &words) as f64) - (i as f64 * 0.01);
        if score > best_score {
            best_score = score;
            best_idx = i;
        }
    }
    Some(list[best_idx].clone())
}

pub fn rank_list(pool: Vec<SimplifiedTrack>, query: &str, limit: usize) -> Vec<SimplifiedTrack> {
    let words = words_of(query);
    let mut scored: Vec<(SimplifiedTrack, f64)> = pool
        .into_iter()
        .enumerate()
        .map(|(i, t)| {
            let score = (matched(&t, &words) as f64) - (i as f64 * 0.01);
            (t, score)
        })
        .collect();

    scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for (t, _) in scored {
        let k = format!("{}|{}", norm(&t.name), norm(&t.artists));
        if seen.contains(&k) {
            continue;
        }
        seen.insert(k);
        out.push(t);
        if out.len() >= limit {
            break;
        }
    }
    out
}

fn dedupe_into(pool: &mut Vec<SimplifiedTrack>, extra: Vec<SimplifiedTrack>) {
    let mut seen: HashSet<String> = pool.iter().map(|t| t.uri.clone()).collect();
    for item in extra {
        if !seen.contains(&item.uri) {
            seen.insert(item.uri.clone());
            pool.push(item);
        }
    }
}

/// Ejecuta la búsqueda de catálogo con pool extendido si la cobertura es baja.
pub async fn execute_catalog_search(
    api: Arc<crate::api::gateway::ApiGateway>,
    query: String,
    limit: Option<usize>,
) -> Result<Vec<SimplifiedTrack>, String> {
    let client = api
        .client_for(crate::api::gateway::Operation::CatalogSearch)
        .await
        .map_err(|e| format!("Error de cliente de API: {e}"))?;

    let search_res = client
        .search(&query, &["track"])
        .await
        .map_err(|e| format!("Fallo en búsqueda: {e}"))?;

    let items = search_res
        .tracks
        .map(|page| page.items)
        .unwrap_or_default();

    let mut pool: Vec<SimplifiedTrack> = items.iter().map(SimplifiedTrack::from).collect();

    let words = words_of(&query);
    let cover = pool.iter().map(|t| matched(t, &words)).max().unwrap_or(0);

    if !pool.is_empty() && words.len() >= 3 && (cover as f64) < (words.len() as f64 * 0.75) {
        let mut artist_words = HashSet::new();
        for t in pool.iter().take(5) {
            for w in words_of(&t.artists) {
                artist_words.insert(w);
            }
        }
        let reduced: Vec<String> = words
            .iter()
            .filter(|w| !artist_words.contains(*w))
            .cloned()
            .collect();

        if reduced.len() >= 2 && reduced.len() < words.len() {
            let q2 = reduced.join(" ");
            log::info!("[lucky_bridge] Búsqueda reducida alternativa: \"{q2}\"");
            if let Ok(search2) = client.search(&q2, &["track"]).await {
                let items2 = search2.tracks.map(|p| p.items).unwrap_or_default();
                let extra: Vec<SimplifiedTrack> = items2.iter().map(SimplifiedTrack::from).collect();
                dedupe_into(&mut pool, extra);
            }
        }
    }

    match limit {
        Some(lim) => Ok(rank_list(pool, &query, lim)),
        None => {
            if let Some(best) = best_match(&pool, &query) {
                Ok(vec![best])
            } else {
                Ok(Vec::new())
            }
        }
    }
}

// ---------- Inicialización del Bridge ----------

/// Inicia las tareas del bridge dentro del runtime Tokio dedicado.
pub fn start(
    waker: fastframe_shell::Waker,
    backend_sender: mpsc::UnboundedSender<crate::backend::Command>,
    tap: Arc<crate::vis::AudioTap>,
) -> AppBridgeHandle {
    let (ui_cmd_tx, ui_cmd_rx) = std_mpsc::channel::<UiCommand>();
    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<BridgeEvent>();
    let connect_generation = Arc::new(AtomicU64::new(0));
    #[cfg(target_os = "linux")]
    let pcm = PcmController::new(tap);
    #[cfg(not(target_os = "linux"))]
    let _ = tap;

    let gen_clone = Arc::clone(&connect_generation);
    let state = Arc::new(RwLock::new(BridgeState::default()));
    let (server_broadcast_tx, _) = broadcast::channel::<String>(128);
    let (hub_event_tx, hub_event_rx) = mpsc::channel::<BridgeEvent>(256);

    let waker_clone = waker.clone();
    let backend_clone = backend_sender.clone();
    let ui_cmd_clone = ui_cmd_tx.clone();
    let state_clone = Arc::clone(&state);
    let bcast_clone = server_broadcast_tx.clone();
    #[cfg(target_os = "linux")]
    let pcm_for_thread = Arc::clone(&pcm);

    if let Err(err) = std::thread::Builder::new()
        .name("spotifast-bridge".to_string())
        .spawn(move || {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => {
                    // Tarea 1: Enrutador de eventos y caché en memoria
                    let state_disp = Arc::clone(&state_clone);
                    let bcast_disp = bcast_clone.clone();
                    let backend_disp = backend_clone.clone();
                    let genre_cache: Arc<RwLock<HashMap<String, Vec<String>>>> =
                        Arc::new(RwLock::new(HashMap::new()));
                    rt.spawn(async move {
                        while let Some(mut event) = event_rx.recv().await {
                            let mut pending_genres: Option<(String, Vec<String>, Vec<String>)> = None;

                            if let BridgeEvent::Track(ref mut data) = event {
                                let uri = data
                                    .get("uri")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or_default()
                                    .to_string();
                                let artist_ids: Vec<String> = data
                                    .get("artistIds")
                                    .and_then(|v| v.as_array())
                                    .map(|arr| {
                                        arr.iter()
                                            .filter_map(|v| v.as_str())
                                            .filter(|s| !s.is_empty())
                                            .take(2)
                                            .map(|s| s.to_string())
                                            .collect()
                                    })
                                    .unwrap_or_default();

                                if !artist_ids.is_empty() {
                                    let cache = genre_cache.read().await;
                                    let mut cached_genres: Vec<String> = Vec::new();
                                    let mut missing_ids: Vec<String> = Vec::new();
                                    for id in &artist_ids {
                                        if let Some(gs) = cache.get(id) {
                                            for g in gs {
                                                if !cached_genres.contains(g) {
                                                    cached_genres.push(g.clone());
                                                }
                                            }
                                        } else if !missing_ids.contains(id) {
                                            missing_ids.push(id.clone());
                                        }
                                    }
                                    drop(cache);

                                    if !cached_genres.is_empty() {
                                        if let Some(obj) = data.as_object_mut() {
                                            obj.insert(
                                                "genres".to_string(),
                                                serde_json::json!(cached_genres),
                                            );
                                        }
                                    }
                                    if !missing_ids.is_empty() && !uri.is_empty() {
                                        pending_genres = Some((uri, artist_ids, missing_ids));
                                    }
                                }
                            }

                            let (is_track, is_prog, is_lyr) = match &event {
                                BridgeEvent::Track(data) => (Some(data.clone()), None, None),
                                BridgeEvent::Progress(data) => (None, Some(data.clone()), None),
                                BridgeEvent::Lyrics(data) => (None, None, Some(data.clone())),
                                BridgeEvent::Log(_) => (None, None, None),
                            };

                            // Actualiza estado en memoria
                            if is_track.is_some() || is_prog.is_some() || is_lyr.is_some() {
                                let mut s = state_disp.write().await;
                                if let Some(t) = is_track {
                                    s.last_track = Some(t);
                                }
                                if let Some(p) = is_prog {
                                    s.last_progress = Some(p);
                                }
                                if let Some(l) = is_lyr {
                                    s.last_lyrics = Some(l);
                                }
                            }

                            // Transmite a clientes conectados al servidor LAN
                            if bcast_disp.receiver_count() > 0 {
                                let json_str = match &event {
                                    BridgeEvent::Track(data) => {
                                        serde_json::json!({ "event": "track", "data": data }).to_string()
                                    }
                                    BridgeEvent::Progress(data) => {
                                        serde_json::json!({ "event": "progress", "data": data }).to_string()
                                    }
                                    BridgeEvent::Lyrics(data) => {
                                        serde_json::json!({ "event": "lyrics", "data": data }).to_string()
                                    }
                                    BridgeEvent::Log(data) => {
                                        serde_json::json!({ "event": "log", "data": data }).to_string()
                                    }
                                };
                                let _ = bcast_disp.send(json_str);
                            }

                            // Reenvía al cliente saliente de streaming (descarta si el hub está desconectado/lento)
                            let _ = hub_event_tx.try_send(event);

                            if let Some((uri, artist_ids, missing_ids)) = pending_genres {
                                let cache_bg = Arc::clone(&genre_cache);
                                let backend_bg = backend_disp.clone();
                                let state_bg = Arc::clone(&state_disp);
                                let bcast_bg = bcast_disp.clone();
                                tokio::spawn(async move {
                                    for id in missing_ids {
                                        let (reply_tx, reply_rx) = oneshot::channel();
                                        if backend_bg
                                            .send(crate::backend::Command::LuckyBridge(
                                                CatalogRequest::ArtistGenres {
                                                    id: id.clone(),
                                                    reply: reply_tx,
                                                },
                                            ))
                                            .is_err()
                                        {
                                            break;
                                        }
                                        let genres = match tokio::time::timeout(
                                            Duration::from_secs(3),
                                            reply_rx,
                                        )
                                        .await
                                        {
                                            Ok(Ok(Ok(g))) => g,
                                            _ => Vec::new(),
                                        };
                                        let mut cache = cache_bg.write().await;
                                        if cache.len() >= 512 {
                                            cache.clear();
                                        }
                                        cache.insert(id, genres);
                                    }

                                    let merged = {
                                        let cache = cache_bg.read().await;
                                        let mut out: Vec<String> = Vec::new();
                                        for id in &artist_ids {
                                            if let Some(gs) = cache.get(id) {
                                                for g in gs {
                                                    if !out.contains(g) {
                                                        out.push(g.clone());
                                                    }
                                                }
                                            }
                                        }
                                        out
                                    };

                                    let updated = {
                                        let mut s = state_bg.write().await;
                                        if let Some(ref mut lt) = s.last_track {
                                            let same_uri = lt
                                                .get("uri")
                                                .and_then(|v| v.as_str())
                                                == Some(uri.as_str());
                                            let has_genres = lt
                                                .get("genres")
                                                .and_then(|v| v.as_array())
                                                .is_some_and(|a| !a.is_empty());
                                            if same_uri && (!merged.is_empty() || !has_genres) {
                                                if let Some(obj) = lt.as_object_mut() {
                                                    obj.insert(
                                                        "genres".to_string(),
                                                        serde_json::json!(merged),
                                                    );
                                                }
                                                Some(lt.clone())
                                            } else {
                                                None
                                            }
                                        } else {
                                            None
                                        }
                                    };

                                    if let Some(data) = updated {
                                        if bcast_bg.receiver_count() > 0 {
                                            let msg = serde_json::json!({
                                                "event": "track",
                                                "data": data,
                                            })
                                            .to_string();
                                            let _ = bcast_bg.send(msg);
                                        }
                                    }
                                });
                            }
                        }
                    });

                    // Tarea 2: Servidor LAN HTTP REST + WebSocket
                    let srv_backend = backend_clone.clone();
                    let srv_uicmd = ui_cmd_clone.clone();
                    let srv_waker = waker_clone.clone();
                    let srv_state = Arc::clone(&state_clone);
                    let srv_bcast = bcast_clone.clone();
                    #[cfg(target_os = "linux")]
                    let srv_pcm = Arc::clone(&pcm_for_thread);
                    #[cfg(target_os = "linux")]
                    let cli_pcm = Some(Arc::clone(&pcm_for_thread));
                    #[cfg(not(target_os = "linux"))]
                    let cli_pcm: Option<()> = None;
                    rt.spawn(async move {
                        run_server(
                            srv_state,
                            srv_bcast,
                            srv_backend,
                            srv_uicmd,
                            srv_waker,
                            #[cfg(target_os = "linux")]
                            srv_pcm,
                        )
                        .await;
                    });

                    // Tarea 3: Cliente saliente de streaming
                    rt.block_on(run_client(
                        waker_clone,
                        backend_clone,
                        ui_cmd_clone,
                        hub_event_rx,
                        gen_clone,
                        cli_pcm,
                    ));
                }
                Err(err) => {
                    log::error!("Failed to create Tokio runtime for bridge: {err}");
                }
            }
        })
    {
        log::error!("Failed to spawn bridge thread: {err}");
    }

    AppBridgeHandle {
        ui_cmd_rx,
        event_tx,
        connect_generation,
        #[cfg(target_os = "linux")]
        pcm,
    }
}

// ---------- Servidor LAN HTTP REST + WebSocket ----------

async fn run_server(
    state: Arc<RwLock<BridgeState>>,
    broadcast_tx: broadcast::Sender<String>,
    backend_sender: mpsc::UnboundedSender<crate::backend::Command>,
    ui_cmd_tx: std_mpsc::Sender<UiCommand>,
    waker: fastframe_shell::Waker,
    #[cfg(target_os = "linux")] pcm: Arc<PcmController>,
) {
    #[cfg(target_os = "linux")]
    {
        let sock_path = bridge_socket_path();
        let _ = std::fs::remove_file(&sock_path);
        match tokio::net::UnixListener::bind(&sock_path) {
            Ok(unix_listener) => {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o600));
                log::info!("[lucky_bridge] Servidor Unix socket iniciado en {}", sock_path.display());
                let u_state = Arc::clone(&state);
                let u_bcast = broadcast_tx.clone();
                let u_backend = backend_sender.clone();
                let u_uicmd = ui_cmd_tx.clone();
                let u_waker = waker.clone();
                let u_pcm = Arc::clone(&pcm);
                tokio::spawn(async move {
                    loop {
                        match unix_listener.accept().await {
                            Ok((stream, _addr)) => {
                                let s_state = Arc::clone(&u_state);
                                let s_bcast = u_bcast.clone();
                                let s_backend = u_backend.clone();
                                let s_uicmd = u_uicmd.clone();
                                let s_waker = u_waker.clone();
                                let s_pcm = Arc::clone(&u_pcm);
                                tokio::spawn(async move {
                                    handle_incoming_unix(
                                        stream,
                                        s_bcast,
                                        s_state,
                                        s_backend,
                                        s_uicmd,
                                        s_waker,
                                        s_pcm,
                                    )
                                    .await;
                                });
                            }
                            Err(e) => {
                                log::debug!("[lucky_bridge] Error aceptando conexion unix: {e}");
                            }
                        }
                    }
                });
            }
            Err(e) => {
                log::warn!("[lucky_bridge] No se pudo iniciar Unix socket {}: {e}", sock_path.display());
            }
        }
    }

    let listen_addr = std::env::var("SPOTIFAST_LISTEN_ADDR").unwrap_or_else(|_| {
        let port = std::env::var("SPOTIFAST_PORT").unwrap_or_else(|_| "8766".to_string());
        format!("0.0.0.0:{port}")
    });

    let listener = match tokio::net::TcpListener::bind(&listen_addr).await {
        Ok(l) => {
            log::info!("[lucky_bridge] Servidor HTTP/WS iniciado en http://{listen_addr}");
            l
        }
        Err(e) => {
            log::warn!("[lucky_bridge] No se pudo iniciar el servidor en {listen_addr}: {e}");
            return;
        }
    };

    loop {
        match listener.accept().await {
            Ok((stream, _peer)) => {
                let s_state = Arc::clone(&state);
                let s_bcast = broadcast_tx.clone();
                let s_backend = backend_sender.clone();
                let s_uicmd = ui_cmd_tx.clone();
                let s_waker = waker.clone();
                #[cfg(target_os = "linux")]
                let s_pcm = Arc::clone(&pcm);
                tokio::spawn(async move {
                    handle_incoming_connection(
                        stream,
                        s_bcast,
                        s_state,
                        s_backend,
                        s_uicmd,
                        s_waker,
                        #[cfg(target_os = "linux")]
                        s_pcm,
                    )
                    .await;
                });
            }
            Err(e) => {
                log::debug!("[lucky_bridge] Error aceptando conexion: {e}");
            }
        }
    }
}

async fn handle_incoming_connection(
    stream: tokio::net::TcpStream,
    broadcast_tx: broadcast::Sender<String>,
    state: Arc<RwLock<BridgeState>>,
    backend_sender: mpsc::UnboundedSender<crate::backend::Command>,
    ui_cmd_tx: std_mpsc::Sender<UiCommand>,
    waker: fastframe_shell::Waker,
    #[cfg(target_os = "linux")] pcm: Arc<PcmController>,
) {
    let mut buf = [0u8; 4096];
    let n = match stream.peek(&mut buf).await {
        Ok(n) if n > 0 => n,
        _ => return,
    };
    let is_ws = String::from_utf8_lossy(&buf[..n])
        .to_ascii_lowercase()
        .contains("upgrade: websocket");
    handle_incoming_stream(
        stream,
        is_ws,
        broadcast_tx,
        state,
        backend_sender,
        ui_cmd_tx,
        waker,
        #[cfg(target_os = "linux")]
        pcm,
    )
    .await;
}

#[cfg(target_os = "linux")]
async fn handle_incoming_unix(
    stream: tokio::net::UnixStream,
    broadcast_tx: broadcast::Sender<String>,
    state: Arc<RwLock<BridgeState>>,
    backend_sender: mpsc::UnboundedSender<crate::backend::Command>,
    ui_cmd_tx: std_mpsc::Sender<UiCommand>,
    waker: fastframe_shell::Waker,
    pcm: Arc<PcmController>,
) {
    use std::os::unix::io::AsRawFd;
    let mut buf = [0u8; 4096];
    let n = loop {
        if stream.readable().await.is_err() {
            return;
        }
        match stream.try_io(tokio::io::Interest::READABLE, || {
            let fd = stream.as_raw_fd();
            let rc = unsafe {
                libc::recv(
                    fd,
                    buf.as_mut_ptr() as *mut libc::c_void,
                    buf.len(),
                    libc::MSG_PEEK,
                )
            };
            if rc < 0 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(rc as usize)
            }
        }) {
            Ok(0) => return,
            Ok(n) => break n,
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(_) => return,
        }
    };
    let is_ws = String::from_utf8_lossy(&buf[..n])
        .to_ascii_lowercase()
        .contains("upgrade: websocket");
    handle_incoming_stream(
        stream,
        is_ws,
        broadcast_tx,
        state,
        backend_sender,
        ui_cmd_tx,
        waker,
        pcm,
    )
    .await;
}

async fn handle_incoming_stream<S>(
    stream: S,
    is_ws: bool,
    broadcast_tx: broadcast::Sender<String>,
    state: Arc<RwLock<BridgeState>>,
    backend_sender: mpsc::UnboundedSender<crate::backend::Command>,
    ui_cmd_tx: std_mpsc::Sender<UiCommand>,
    waker: fastframe_shell::Waker,
    #[cfg(target_os = "linux")] pcm: Arc<PcmController>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    if is_ws {
        match tokio_tungstenite::accept_async(stream).await {
            Ok(ws_stream) => {
                #[cfg(target_os = "linux")]
                let pcm_opt = Some(pcm);
                #[cfg(not(target_os = "linux"))]
                let pcm_opt: Option<()> = None;
                handle_server_websocket(
                    ws_stream,
                    broadcast_tx,
                    backend_sender,
                    ui_cmd_tx,
                    waker,
                    pcm_opt,
                )
                .await;
            }
            Err(e) => {
                log::debug!("[lucky_bridge] Error en handshake WebSocket: {e}");
            }
        }
    } else {
        handle_http_connection(
            stream,
            state,
            backend_sender,
            ui_cmd_tx,
            waker,
            #[cfg(target_os = "linux")]
            pcm,
        )
        .await;
    }
}

#[cfg(target_os = "linux")]
type RpcPcmHandle = Arc<PcmController>;
#[cfg(not(target_os = "linux"))]
type RpcPcmHandle = ();

async fn handle_server_websocket<S>(
    ws_stream: tokio_tungstenite::WebSocketStream<S>,
    broadcast_tx: broadcast::Sender<String>,
    backend_sender: mpsc::UnboundedSender<crate::backend::Command>,
    ui_cmd_tx: std_mpsc::Sender<UiCommand>,
    waker: fastframe_shell::Waker,
    pcm: Option<RpcPcmHandle>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (mut ws_write, mut ws_read) = ws_stream.split();
    let mut bcast_rx = broadcast_tx.subscribe();

    loop {
        tokio::select! {
            res = bcast_rx.recv() => {
                match res {
                    Ok(msg) => {
                        if ws_write.send(Message::Text(msg.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                }
            }
            msg_opt = ws_read.next() => {
                let Some(msg_res) = msg_opt else { break };
                match msg_res {
                    Ok(Message::Text(text)) => {
                        handle_rpc_message(&text, &mut ws_write, &backend_sender, &ui_cmd_tx, &waker, pcm.as_ref()).await;
                    }
                    Ok(Message::Ping(_)) => {
                        let _ = ws_write.flush().await;
                    }
                    Ok(Message::Close(_)) => break,
                    Err(_) => break,
                    _ => {}
                }
            }
        }
    }
}

async fn handle_http_connection<S>(
    mut stream: S,
    state: Arc<RwLock<BridgeState>>,
    backend_sender: mpsc::UnboundedSender<crate::backend::Command>,
    ui_cmd_tx: std_mpsc::Sender<UiCommand>,
    waker: fastframe_shell::Waker,
    #[cfg(target_os = "linux")] pcm: Arc<PcmController>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let Some((method, full_path, _headers, body_json)) = read_http_request(&mut stream).await else {
        return;
    };

    if method == "OPTIONS" {
        send_http_cors_preflight(&mut stream).await;
        return;
    }

    let (path, query_str) = split_path_query(&full_path);

    match (method.as_str(), path) {
        ("GET", "/") | ("GET", "/api") | ("GET", "/api/help") | ("GET", "/api/status") => {
            let mut endpoints = vec![
                "GET    /api/now",
                "GET    /api/lyrics",
                "GET    /api/queue",
                "GET    /api/queue/uris",
                "GET    /api/search?q=...&limit=...",
                "POST   /api/play (json: { uri?: string, query?: string })",
                "POST   /api/pause",
                "POST   /api/toggle",
                "POST   /api/next",
                "POST   /api/previous",
                "POST   /api/seek (json: { positionMs: number })",
                "GET    /api/volume",
                "POST   /api/volume (json: { volume: 0.0-1.0 })",
                "POST   /api/queue (json: { uri?: string, query?: string })",
                "POST   /api/dequeue (json: { uri: string })",
                "POST   /api/clear",
            ];
            #[cfg(target_os = "linux")]
            endpoints.extend_from_slice(&[
                "POST   /api/pcm/open",
                "POST   /api/pcm/mute (json: { muted: bool, leaseMs?: number })",
                "POST   /api/pcm/close",
            ]);
            let info = serde_json::json!({
                "app": "Spotifast",
                "status": "running",
                "endpoints": endpoints,
            });
            send_http_json(&mut stream, 200, "OK", &info).await;
        }

        ("GET", "/api/now") | ("GET", "/api/current") => {
            let live = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::GetNowPlaying { reply }).await;
            match live {
                Ok(mut val) if !val.is_null() => {
                    if let Some(obj) = val.as_object_mut() {
                        let uri = obj.get("uri").and_then(|v| v.as_str()).map(|s| s.to_string());
                        if let Some(uri) = uri {
                            let cached_genres = state.read().await.last_track.as_ref().and_then(|lt| {
                                if lt.get("uri").and_then(|v| v.as_str()) == Some(uri.as_str()) {
                                    lt.get("genres").filter(|v| v.is_array()).cloned()
                                } else {
                                    None
                                }
                            });
                            if let Some(genres) = cached_genres {
                                obj.insert("genres".to_string(), genres);
                            }
                        }
                    }
                    send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "track": val })).await;
                }
                _ => {
                    let cached = state.read().await.last_track.clone();
                    send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "track": cached })).await;
                }
            }
        }

        ("GET", "/api/lyrics") => {
            let lyrics = state.read().await.last_lyrics.clone();
            send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "lyrics": lyrics })).await;
        }

        ("GET", "/api/queue") => {
            let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::GetQueue { reply }).await;
            match res {
                Ok(q) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "queue": q })).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        ("GET", "/api/queue/uris") => {
            let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::QueueUris { reply }).await;
            match res {
                Ok(uris) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "uris": uris })).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        ("GET", "/api/search") | ("POST", "/api/search") => {
            let q_param = parse_query_param(query_str, "q")
                .or_else(|| parse_query_param(query_str, "query"));
            let q_body = body_json.as_ref().and_then(|b| b.get("query").or_else(|| b.get("q"))).and_then(|v| v.as_str());
            let query = q_param.as_deref().or(q_body).unwrap_or_default().trim().to_string();

            if query.is_empty() {
                send_http_json(&mut stream, 400, "Bad Request", &serde_json::json!({ "ok": false, "error": "Parámetro 'q' o 'query' requerido" })).await;
                return;
            }

            let limit = parse_query_param(query_str, "limit")
                .and_then(|s| s.parse::<usize>().ok())
                .or_else(|| body_json.as_ref().and_then(|b| b.get("limit")).and_then(|v| v.as_u64()).map(|n| n as usize))
                .unwrap_or(5)
                .clamp(1, 20);

            match resolve_search(&backend_sender, query, Some(limit)).await {
                Ok(tracks) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "tracks": tracks })).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        ("POST", "/api/play") | ("GET", "/api/play") => {
            let uri_param = parse_query_param(query_str, "uri");
            let uri_body = body_json.as_ref().and_then(|b| b.get("uri")).and_then(|v| v.as_str());
            let uri = uri_param.as_deref().or(uri_body).map(|s| s.to_string());

            let q_param = parse_query_param(query_str, "q").or_else(|| parse_query_param(query_str, "query"));
            let q_body = body_json.as_ref().and_then(|b| b.get("query").or_else(|| b.get("q"))).and_then(|v| v.as_str());
            let query = q_param.as_deref().or(q_body).map(|s| s.to_string());

            if let Some(track_uri) = uri {
                let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::PlayUri { uri: track_uri.clone(), reply }).await;
                match res {
                    Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "played": track_uri })).await,
                    Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
                }
            } else if let Some(q) = query {
                match resolve_search(&backend_sender, q, None).await {
                    Ok(tracks) if !tracks.is_empty() => {
                        let top = &tracks[0];
                        match send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::PlayUri { uri: top.uri.clone(), reply }).await {
                            Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "played": top })).await,
                            Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
                        }
                    }
                    Ok(_) => {
                        send_http_json(&mut stream, 404, "Not Found", &serde_json::json!({ "ok": false, "error": "No se encontraron resultados" })).await;
                    }
                    Err(e) => {
                        send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await;
                    }
                }
            } else {
                let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::Play { reply }).await;
                match res {
                    Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "resumed": true })).await,
                    Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
                }
            }
        }

        ("POST", "/api/pause") | ("GET", "/api/pause") => {
            let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::Pause { reply }).await;
            match res {
                Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "paused": true })).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        ("POST", "/api/toggle") | ("POST", "/api/playpause") | ("GET", "/api/toggle") => {
            let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::TogglePlay { reply }).await;
            match res {
                Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "toggled": true })).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        ("POST", "/api/next") | ("POST", "/api/skip") | ("GET", "/api/next") | ("GET", "/api/skip") => {
            let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::Skip { reply }).await;
            match res {
                Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "skipped": true })).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        ("POST", "/api/previous") | ("POST", "/api/prev") | ("GET", "/api/previous") | ("GET", "/api/prev") => {
            let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::Previous { reply }).await;
            match res {
                Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "previous": true })).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        ("POST", "/api/seek") | ("GET", "/api/seek") => {
            let pos = parse_query_param(query_str, "ms")
                .or_else(|| parse_query_param(query_str, "positionMs"))
                .or_else(|| parse_query_param(query_str, "pos"))
                .and_then(|s| s.parse::<u32>().ok())
                .or_else(|| {
                    body_json
                        .as_ref()
                        .and_then(|b| b.get("positionMs").or_else(|| b.get("position_ms")).or_else(|| b.get("ms")))
                        .and_then(|v| v.as_u64())
                        .map(|n| n as u32)
                })
                .unwrap_or(0);

            let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::Seek { position_ms: pos, reply }).await;
            match res {
                Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "positionMs": pos })).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        ("GET", "/api/volume") => {
            let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::GetVolume { reply }).await;
            match res {
                Ok(v) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "volume": v })).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        ("POST", "/api/volume") => {
            let vol = parse_query_param(query_str, "volume")
                .and_then(|s| s.parse::<f64>().ok())
                .or_else(|| parse_query_param(query_str, "percent").and_then(|s| s.parse::<f64>().ok()).map(|p| p / 100.0))
                .or_else(|| {
                    body_json.as_ref().and_then(|b| {
                        b.get("volume")
                            .and_then(|v| v.as_f64())
                            .or_else(|| b.get("percent").and_then(|v| v.as_f64()).map(|p| p / 100.0))
                    })
                })
                .unwrap_or(1.0)
                .clamp(0.0, 1.0);

            let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::SetVolume { volume: vol, reply }).await;
            match res {
                Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "volume": vol })).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        ("POST", "/api/queue") => {
            let uri_param = parse_query_param(query_str, "uri");
            let uri_body = body_json.as_ref().and_then(|b| b.get("uri")).and_then(|v| v.as_str());
            let uri = uri_param.as_deref().or(uri_body).map(|s| s.to_string());

            let q_param = parse_query_param(query_str, "q").or_else(|| parse_query_param(query_str, "query"));
            let q_body = body_json.as_ref().and_then(|b| b.get("query").or_else(|| b.get("q"))).and_then(|v| v.as_str());
            let query = q_param.as_deref().or(q_body).map(|s| s.to_string());

            if let Some(track_uri) = uri {
                let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::Enqueue { uri: track_uri.clone(), reply }).await;
                match res {
                    Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "queued": track_uri })).await,
                    Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
                }
            } else if let Some(q) = query {
                match resolve_search(&backend_sender, q, None).await {
                    Ok(tracks) if !tracks.is_empty() => {
                        let top = &tracks[0];
                        match send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::Enqueue { uri: top.uri.clone(), reply }).await {
                            Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "queued": top })).await,
                            Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
                        }
                    }
                    Ok(_) => {
                        send_http_json(&mut stream, 404, "Not Found", &serde_json::json!({ "ok": false, "error": "No se encontraron resultados" })).await;
                    }
                    Err(e) => {
                        send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await;
                    }
                }
            } else {
                send_http_json(&mut stream, 400, "Bad Request", &serde_json::json!({ "ok": false, "error": "Parámetro 'uri' o 'query' requerido" })).await;
            }
        }

        ("POST", "/api/dequeue") | ("DELETE", "/api/queue") => {
            let uri_param = parse_query_param(query_str, "uri");
            let uri_body = body_json.as_ref().and_then(|b| b.get("uri")).and_then(|v| v.as_str());
            let uri = uri_param.as_deref().or(uri_body).unwrap_or_default().to_string();

            if uri.is_empty() {
                send_http_json(&mut stream, 400, "Bad Request", &serde_json::json!({ "ok": false, "error": "Parámetro 'uri' requerido" })).await;
                return;
            }

            let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::Dequeue { uri: uri.clone(), reply }).await;
            match res {
                Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "dequeued": uri })).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        ("POST", "/api/clear") | ("DELETE", "/api/queue/all") => {
            let res = send_ui_cmd(&ui_cmd_tx, &waker, |reply| UiCommand::ClearQueue { reply }).await;
            match res {
                Ok(_) => send_http_json(&mut stream, 200, "OK", &serde_json::json!({ "ok": true, "cleared": true })).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        #[cfg(target_os = "linux")]
        ("POST", "/api/pcm/open") | ("GET", "/api/pcm/open") | ("GET", "/api/pcm") => {
            match pcm.open() {
                Ok(resp) => send_http_json(&mut stream, 200, "OK", &resp).await,
                Err(e) => send_http_json(&mut stream, 500, "Internal Server Error", &serde_json::json!({ "ok": false, "error": e })).await,
            }
        }

        #[cfg(target_os = "linux")]
        ("POST", "/api/pcm/mute") | ("GET", "/api/pcm/mute") => {
            let muted = parse_query_param(query_str, "muted")
                .and_then(|s| parse_bool_str(&s))
                .or_else(|| body_json.as_ref().and_then(|b| b.get("muted")).and_then(|v| v.as_bool()))
                .unwrap_or(true);
            let lease_ms = parse_query_param(query_str, "leaseMs")
                .or_else(|| parse_query_param(query_str, "lease_ms"))
                .and_then(|s| s.parse::<u64>().ok())
                .or_else(|| {
                    body_json
                        .as_ref()
                        .and_then(|b| b.get("leaseMs").or_else(|| b.get("lease_ms")))
                        .and_then(|v| v.as_u64())
                })
                .unwrap_or(5_000);
            let resp = pcm.mute(muted, lease_ms);
            send_http_json(&mut stream, 200, "OK", &resp).await;
        }

        #[cfg(target_os = "linux")]
        ("POST", "/api/pcm/close") => {
            let resp = pcm.close();
            send_http_json(&mut stream, 200, "OK", &resp).await;
        }

        ("GET", "/api/cover") => {
            let cover_url = parse_query_param(query_str, "url").or_else(|| {
                // Avoid blocking read lock across await; clone below.
                None
            });
            let cover_url = match cover_url {
                Some(u) => Some(u),
                None => state
                    .read()
                    .await
                    .last_track
                    .as_ref()
                    .and_then(|t| t.get("cover"))
                    .and_then(|v| v.as_str())
                    .map(String::from),
            };
            match cover_url {
                Some(url) if url.starts_with("https://") => {
                    const MAX_COVER_BYTES: usize = 16 * 1024 * 1024;
                    match cover_http_client().get(&url).send().await {
                        Ok(resp) if resp.status().is_success() => {
                            if resp.content_length().is_some_and(|len| len > MAX_COVER_BYTES as u64) {
                                send_http_json(&mut stream, 502, "Bad Gateway", &serde_json::json!({ "ok": false, "error": "cover too large" })).await;
                                return;
                            }
                            let ctype = resp
                                .headers()
                                .get(reqwest::header::CONTENT_TYPE)
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("image/jpeg")
                                .to_string();
                            match resp.bytes().await {
                                Ok(bytes) if bytes.len() <= MAX_COVER_BYTES => {
                                    send_http_bytes(&mut stream, 200, "OK", &ctype, &bytes).await;
                                }
                                Ok(_) => {
                                    send_http_json(&mut stream, 502, "Bad Gateway", &serde_json::json!({ "ok": false, "error": "cover too large" })).await;
                                }
                                Err(e) => {
                                    send_http_json(&mut stream, 502, "Bad Gateway", &serde_json::json!({ "ok": false, "error": e.to_string() })).await;
                                }
                            }
                        }
                        Ok(resp) => {
                            send_http_json(&mut stream, 502, "Bad Gateway", &serde_json::json!({ "ok": false, "status": resp.status().as_u16() })).await;
                        }
                        Err(e) => {
                            send_http_json(&mut stream, 502, "Bad Gateway", &serde_json::json!({ "ok": false, "error": e.to_string() })).await;
                        }
                    }
                }
                _ => {
                    send_http_json(&mut stream, 404, "Not Found", &serde_json::json!({ "ok": false, "error": "no cover url" })).await;
                }
            }
        }

        _ => {
            send_http_json(
                &mut stream,
                404,
                "Not Found",
                &serde_json::json!({ "ok": false, "error": format!("Ruta desconocida: {method} {path}") }),
            )
            .await;
        }
    }
}

// ---------- Helpers HTTP ----------

fn cover_http_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
    })
}

async fn read_http_request<S>(
    stream: &mut S,
) -> Option<(String, String, String, Option<Value>)>
where
    S: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::AsyncReadExt;
    let mut buf = Vec::with_capacity(4096);
    let mut temp = [0u8; 2048];
    let mut header_end = None;
    let mut content_length = 0usize;

    loop {
        let n = match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut temp)).await {
            Ok(Ok(n)) => n,
            _ => return None,
        };
        if n == 0 {
            if buf.is_empty() {
                return None;
            }
            break;
        }
        buf.extend_from_slice(&temp[..n]);

        if header_end.is_none() {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                header_end = Some(pos + 4);
            } else if let Some(pos) = buf.windows(2).position(|w| w == b"\n\n") {
                header_end = Some(pos + 2);
            }
            if let Some(pos) = header_end {
                let head_str = String::from_utf8_lossy(&buf[..pos]);
                for line in head_str.lines() {
                    if let Some(val) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        content_length = val.trim().parse::<usize>().unwrap_or(0);
                    }
                }
            }
        }

        if let Some(pos) = header_end {
            if buf.len() >= pos + content_length {
                break;
            }
        }
        if buf.len() > 65536 {
            return None;
        }
    }

    let end_headers = header_end.unwrap_or(buf.len());
    let head_str = String::from_utf8_lossy(&buf[..end_headers]).to_string();
    let mut lines = head_str.lines();
    let req_line = lines.next()?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next()?.to_ascii_uppercase();
    let full_path = parts.next()?.to_string();

    let body_bytes = if end_headers < buf.len() {
        &buf[end_headers..]
    } else {
        &[]
    };
    let body_json = if !body_bytes.is_empty() {
        serde_json::from_slice::<Value>(body_bytes).ok()
    } else {
        None
    };

    Some((method, full_path, head_str, body_json))
}

fn split_path_query(full: &str) -> (&str, &str) {
    if let Some(idx) = full.find('?') {
        (&full[..idx], &full[idx + 1..])
    } else {
        (full, "")
    }
}

#[cfg(target_os = "linux")]
fn parse_bool_str(s: &str) -> Option<bool> {
    match s.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" => Some(false),
        _ => None,
    }
}

fn parse_query_param(query_str: &str, key: &str) -> Option<String> {
    for pair in query_str.split('&') {
        let mut kv = pair.splitn(2, '=');
        let k = kv.next()?;
        let v = kv.next().unwrap_or("");
        if k == key {
            return Some(url_decode(v));
        }
    }
    None
}

fn url_decode(s: &str) -> String {
    let mut out = Vec::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(val) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(val);
                i += 3;
                continue;
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

async fn send_http_json<S>(stream: &mut S, status: u16, reason: &str, body: &Value)
where
    S: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;
    let json_bytes = serde_json::to_vec(body).unwrap_or_default();
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\n\
         Content-Type: application/json; charset=utf-8\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Methods: GET, POST, OPTIONS, DELETE\r\n\
         Access-Control-Allow-Headers: Content-Type\r\n\
         Connection: close\r\n\r\n",
        json_bytes.len()
    );
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.write_all(&json_bytes).await;
    let _ = stream.flush().await;
}

async fn send_http_bytes<S>(stream: &mut S, status: u16, reason: &str, content_type: &str, body: &[u8])
where
    S: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.write_all(body).await;
    let _ = stream.flush().await;
}

async fn send_http_cors_preflight<S>(stream: &mut S)
where
    S: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;
    let resp = "HTTP/1.1 204 No Content\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Methods: GET, POST, OPTIONS, DELETE\r\n\
         Access-Control-Allow-Headers: Content-Type\r\n\
         Connection: close\r\n\r\n";
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.flush().await;
}

async fn send_ui_cmd(
    ui_cmd_tx: &std_mpsc::Sender<UiCommand>,
    waker: &fastframe_shell::Waker,
    cmd_ctor: impl FnOnce(oneshot::Sender<Result<Value, String>>) -> UiCommand,
) -> Result<Value, String> {
    let (reply_tx, reply_rx) = oneshot::channel();
    let cmd = cmd_ctor(reply_tx);
    if ui_cmd_tx.send(cmd).is_err() {
        return Err("Canal de UI cerrado".into());
    }
    waker.wake();
    match tokio::time::timeout(Duration::from_secs(5), reply_rx).await {
        Ok(Ok(Ok(val))) => Ok(val),
        Ok(Ok(Err(err))) => Err(err),
        Ok(Err(_)) => Err("UI no respondió".into()),
        Err(_) => Err("Timeout de UI".into()),
    }
}

async fn resolve_search(
    backend_sender: &mpsc::UnboundedSender<crate::backend::Command>,
    query: String,
    limit: Option<usize>,
) -> Result<Vec<SimplifiedTrack>, String> {
    if let Some(uri) = extract_uri(&query) {
        let id = uri.split(':').last().unwrap_or(&uri).to_string();
        let (reply_tx, reply_rx) = oneshot::channel();
        let _ = backend_sender.send(crate::backend::Command::LuckyBridge(
            CatalogRequest::TrackByUri { id, reply: reply_tx },
        ));
        match reply_rx.await {
            Ok(Ok(track)) => Ok(vec![track]),
            Ok(Err(err)) => Err(err),
            Err(_) => Err("Backend desconectado".into()),
        }
    } else {
        let (reply_tx, reply_rx) = oneshot::channel();
        let _ = backend_sender.send(crate::backend::Command::LuckyBridge(
            CatalogRequest::SearchTracks {
                query,
                limit,
                reply: reply_tx,
            },
        ));
        match reply_rx.await {
            Ok(Ok(tracks)) => Ok(tracks),
            Ok(Err(err)) => Err(err),
            Err(_) => Err("Backend desconectado".into()),
        }
    }
}

// ---------- Loop de cliente WebSocket saliente (Streaming) ----------

async fn run_client(
    waker: fastframe_shell::Waker,
    backend_sender: mpsc::UnboundedSender<crate::backend::Command>,
    ui_cmd_tx: std_mpsc::Sender<UiCommand>,
    mut event_rx: mpsc::Receiver<BridgeEvent>,
    connect_generation: Arc<AtomicU64>,
    pcm: Option<RpcPcmHandle>,
) {
    let hub_url = std::env::var("SPOTIFAST_WS_URL")
        .or_else(|_| std::env::var("SPOTIFAST_HUB_URL"))
        .unwrap_or_else(|_| "ws://127.0.0.1:8765/spotifast".to_string());
    let mut retry_ms = 3000u64;

    loop {
        log::debug!("[lucky_bridge] Conectando a {hub_url}...");
        match tokio_tungstenite::connect_async(&hub_url).await {
            Ok((ws_stream, _)) => {
                log::info!("[lucky_bridge] Conectado exitosamente al hub de streaming");
                retry_ms = 3000;
                connect_generation.fetch_add(1, Ordering::SeqCst);
                waker.wake();

                let (mut ws_write, mut ws_read) = ws_stream.split();

                loop {
                    tokio::select! {
                        Some(event) = event_rx.recv() => {
                            let msg_str = match event {
                                BridgeEvent::Track(data) => serde_json::json!({ "event": "track", "data": data }).to_string(),
                                BridgeEvent::Progress(data) => serde_json::json!({ "event": "progress", "data": data }).to_string(),
                                BridgeEvent::Lyrics(data) => serde_json::json!({ "event": "lyrics", "data": data }).to_string(),
                                BridgeEvent::Log(data) => serde_json::json!({ "event": "log", "data": data }).to_string(),
                            };
                            if ws_write.send(Message::Text(msg_str.into())).await.is_err() {
                                log::warn!("[lucky_bridge] Error enviando evento; reconectando...");
                                break;
                            }
                        }
                        msg_opt = ws_read.next() => {
                            let Some(msg_res) = msg_opt else {
                                log::warn!("[lucky_bridge] Socket cerrado por el hub; reconectando...");
                                break;
                            };
                            match msg_res {
                                Ok(Message::Text(text)) => {
                                    handle_rpc_message(
                                        &text,
                                        &mut ws_write,
                                        &backend_sender,
                                        &ui_cmd_tx,
                                        &waker,
                                        pcm.as_ref(),
                                    ).await;
                                }
                                Ok(Message::Close(_)) => {
                                    log::info!("[lucky_bridge] Recibido cierre de WebSocket");
                                    break;
                                }
                                Ok(Message::Ping(_)) => {
                                    let _ = ws_write.flush().await;
                                }
                                Err(e) => {
                                    log::warn!("[lucky_bridge] Error de lectura WS: {e}; reconectando...");
                                    break;
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
            Err(e) => {
                log::debug!("[lucky_bridge] No se pudo conectar a {hub_url}: {e}");
            }
        }

        tokio::time::sleep(Duration::from_millis(retry_ms)).await;
        retry_ms = ((retry_ms as f64 * 1.5) as u64).min(15000);
    }
}

async fn send_rpc_response<S>(
    write: &mut S,
    id: Value,
    ok: bool,
    data: Option<Value>,
    error: Option<String>,
) where
    S: futures_util::Sink<Message> + Unpin,
{
    let resp = if ok {
        serde_json::json!({
            "id": id,
            "ok": true,
            "data": data.unwrap_or(Value::Null)
        })
    } else {
        serde_json::json!({
            "id": id,
            "ok": false,
            "error": error.unwrap_or_else(|| "Error desconocido".into())
        })
    };
    let _ = write.send(Message::Text(resp.to_string().into())).await;
}

async fn handle_rpc_message<S>(
    text: &str,
    write: &mut S,
    backend_sender: &mpsc::UnboundedSender<crate::backend::Command>,
    ui_cmd_tx: &std_mpsc::Sender<UiCommand>,
    waker: &fastframe_shell::Waker,
    pcm: Option<&RpcPcmHandle>,
) where
    S: futures_util::Sink<Message> + Unpin,
{
    #[cfg(not(target_os = "linux"))]
    let _ = pcm;
    let Ok(req): Result<Value, _> = serde_json::from_str(text) else {
        return;
    };
    let id_val = req.get("id").cloned().unwrap_or(Value::Null);
    let Some(action) = req.get("action").and_then(|v| v.as_str()) else {
        send_rpc_response(
            write,
            id_val,
            false,
            None,
            Some("Mensaje sin acción".into()),
        )
        .await;
        return;
    };

    match action {
        "search" => {
            let query = req
                .get("query")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            match resolve_search(backend_sender, query, None).await {
                Ok(mut tracks) => {
                    let data = if tracks.is_empty() {
                        Value::Null
                    } else {
                        serde_json::to_value(tracks.remove(0)).unwrap_or(Value::Null)
                    };
                    send_rpc_response(write, id_val, true, Some(data), None).await;
                }
                Err(err) => {
                    send_rpc_response(write, id_val, false, None, Some(err)).await;
                }
            }
        }
        "searchMany" => {
            let query = req
                .get("query")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let limit = req
                .get("limit")
                .and_then(|v| v.as_u64())
                .map(|n| n as usize)
                .unwrap_or(5)
                .clamp(1, 20);
            match resolve_search(backend_sender, query, Some(limit)).await {
                Ok(tracks) => {
                    send_rpc_response(
                        write,
                        id_val,
                        true,
                        Some(serde_json::to_value(tracks).unwrap_or(Value::Null)),
                        None,
                    )
                    .await;
                }
                Err(err) => {
                    send_rpc_response(write, id_val, false, None, Some(err)).await;
                }
            }
        }
        "artistInfo" => {
            let uri = req
                .get("uri")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let id = uri.split(':').last().unwrap_or(&uri).to_string();
            let (reply_tx, reply_rx) = oneshot::channel();
            let _ = backend_sender.send(crate::backend::Command::LuckyBridge(
                CatalogRequest::ArtistById { id, reply: reply_tx },
            ));
            match reply_rx.await {
                Ok(Ok((artist_uri, artist_name))) => {
                    let data = serde_json::json!({ "uri": artist_uri, "name": artist_name });
                    send_rpc_response(write, id_val, true, Some(data), None).await;
                }
                Ok(Err(err)) => {
                    send_rpc_response(write, id_val, false, None, Some(err)).await;
                }
                Err(_) => {
                    send_rpc_response(
                        write,
                        id_val,
                        false,
                        None,
                        Some("Backend desconectado".into()),
                    )
                    .await;
                }
            }
        }
        "enqueue" => {
            let uri = req
                .get("uri")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::Enqueue { uri, reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "dequeue" => {
            let uri = req
                .get("uri")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::Dequeue { uri, reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "queueUris" => {
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::QueueUris { reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "skip" => {
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::Skip { reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "previous" => {
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::Previous { reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "play" => {
            let uri_opt = req.get("uri").and_then(|v| v.as_str()).map(|s| s.to_string());
            let res = if let Some(uri) = uri_opt {
                send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::PlayUri { uri, reply }).await
            } else {
                send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::Play { reply }).await
            };
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "pause" => {
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::Pause { reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "togglePlay" | "playPause" => {
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::TogglePlay { reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "seek" => {
            let pos = req
                .get("positionMs")
                .or_else(|| req.get("position_ms"))
                .or_else(|| req.get("ms"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as u32;
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::Seek { position_ms: pos, reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "getVolume" => {
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::GetVolume { reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "setVolume" => {
            let vol = req.get("volume").and_then(|v| v.as_f64()).unwrap_or(1.0);
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::SetVolume { volume: vol, reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "clearQueue" => {
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::ClearQueue { reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "nowPlaying" => {
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::GetNowPlaying { reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        "getQueue" => {
            let res = send_ui_cmd(ui_cmd_tx, waker, |reply| UiCommand::GetQueue { reply }).await;
            match res {
                Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
            }
        }
        #[cfg(target_os = "linux")]
        "pcmOpen" => {
            if let Some(p) = pcm {
                match p.open() {
                    Ok(val) => send_rpc_response(write, id_val, true, Some(val), None).await,
                    Err(err) => send_rpc_response(write, id_val, false, None, Some(err)).await,
                }
            } else {
                send_rpc_response(write, id_val, false, None, Some("PCM unavailable".into())).await;
            }
        }
        #[cfg(target_os = "linux")]
        "pcmMute" => {
            if let Some(p) = pcm {
                let muted = req.get("muted").and_then(|v| v.as_bool()).unwrap_or(true);
                let lease_ms = req
                    .get("leaseMs")
                    .or_else(|| req.get("lease_ms"))
                    .and_then(|v| v.as_u64())
                    .unwrap_or(5_000);
                let val = p.mute(muted, lease_ms);
                send_rpc_response(write, id_val, true, Some(val), None).await;
            } else {
                send_rpc_response(write, id_val, false, None, Some("PCM unavailable".into())).await;
            }
        }
        #[cfg(target_os = "linux")]
        "pcmClose" => {
            if let Some(p) = pcm {
                let val = p.close();
                send_rpc_response(write, id_val, true, Some(val), None).await;
            } else {
                send_rpc_response(write, id_val, false, None, Some("PCM unavailable".into())).await;
            }
        }
        unknown => {
            send_rpc_response(
                write,
                id_val,
                false,
                None,
                Some(format!("Acción desconocida: {unknown}")),
            )
            .await;
        }
    }
}
