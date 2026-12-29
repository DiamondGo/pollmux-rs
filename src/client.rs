//! pollmux client: a reliable byte stream over HTTP (conformance levels L0–L4).
//!
//! Batch upload and download (§9) are always available. Streamed download
//! (§11) is used when [`Connector::prefer_stream`] is set and the server
//! offers it, streamed upload (§12) per [`Connector::upload_stream_preference`],
//! WebSocket (§13) when [`Connector::prefer_websocket`] is set, and a
//! resumable session (§14) — which survives its transport breaking — when
//! [`Connector::prefer_resume`] is set. The server decides each (§6).

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::hash::{BuildHasher, Hasher};
use std::io;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use reqwest::StatusCode;
use reqwest::header::{
    AUTHORIZATION, CONNECTION, CONTENT_TYPE, HeaderMap, HeaderValue, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY,
    SEC_WEBSOCKET_VERSION, UPGRADE,
};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf, ReadHalf, WriteHalf};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::client::generate_key;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};

use crate::Error;
use crate::pipe::Pipe;
use crate::protocol::{
    ConnectResponse, FRAME_ACK, FRAME_DATA, FRAME_END, FRAME_GONE, FRAME_HEARTBEAT, FRAME_SEQ_DATA, Frame,
    FrameDecoder, HEADER_LOCAL_HEALTH, HEADER_RECEIVE_ONLY, HEADER_RECV_OFFSET, HEADER_SEND_OFFSET, HEADER_SEND_ONLY,
    HEADER_SEND_STREAM, HEADER_SEND_STREAM_PROBE, Limits, OFFSET_LEN, PROTOCOL_VERSION, TRANSPORT_WEBSOCKET,
    decode_ws_message, encode_frame, encode_ws_message,
};
use crate::reliable::{DEFAULT_MAX_REPLAY_BYTES, Next, RelError, Reliable};

pub const DEFAULT_PATH_PREFIX: &str = "/tunnel";
pub const DEFAULT_COALESCE_WINDOW: Duration = Duration::from_millis(2);
pub const DEFAULT_POLL_GRACE: Duration = Duration::from_secs(10);
pub const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(15);
pub const DEFAULT_DIAL_TIMEOUT: Duration = Duration::from_secs(10);
pub const DEFAULT_DELETE_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_UPLOAD_PROBE_TIMEOUT: Duration = Duration::from_secs(15);
pub const DEFAULT_MAX_SEND_CHUNK: u64 = 512 << 10;
/// Kept for compatibility: the default [`Connector::poll_grace`].
pub const STREAM_IDLE_GRACE: Duration = DEFAULT_POLL_GRACE;

const PIPE_BYTES: usize = 256 << 10;
/// More than a yamux stream window: the probe must push what made
/// buffering proxies hang real traffic (§12.4).
const UPLOAD_PROBE_FILLER_BYTES: usize = (256 << 10) + (4 << 10);
const UPLOAD_PROBE_CHUNK: usize = 32 << 10;
const DRAIN_ON_END: Duration = Duration::from_secs(5);
const RESUME_INITIAL_BACKOFF: Duration = Duration::from_millis(250);
const RESUME_MAX_BACKOFF: Duration = Duration::from_secs(2);
const LEGS_MIN_STABLE: Duration = Duration::from_secs(2);
const MAX_CONSECUTIVE_FAST_RESUMES: u32 = 5;
const MAX_CONSECUTIVE_BODY_TIMEOUTS: u32 = 3;

type HealthFn = Arc<dyn Fn() -> bool + Send + Sync>;
type Ws = WebSocketStream<reqwest::Upgraded>;

/// Whether to stream uploads when the server offers it (§12).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum UploadPreference {
    /// Probe the path once at connect time (§12.4) and stream only if it
    /// passes.
    #[default]
    Auto,
    /// Stream without probing.
    Stream,
    /// Never stream uploads.
    Batch,
}

impl FromStr for UploadPreference {
    type Err = String;

    /// "" (auto), "stream" or "batch", the reference's spellings.
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "" | "auto" => Ok(UploadPreference::Auto),
            "stream" => Ok(UploadPreference::Stream),
            "batch" => Ok(UploadPreference::Batch),
            _ => Err(format!("upload stream preference {s:?}: only \"\", \"stream\" and \"batch\" are valid")),
        }
    }
}

/// Dials a pollmux server and returns a [`Conn`].
///
/// The server's limits override anything here that would be more
/// aggressive than the server allows (§7).
#[derive(Clone)]
pub struct Connector {
    base_url: String,
    path_prefix: String,
    auth_token: Option<String>,
    meta: BTreeMap<String, String>,
    prefer_stream: bool,
    upload_preference: UploadPreference,
    upload_probe_timeout: Duration,
    prefer_websocket: bool,
    prefer_resume: bool,
    max_replay_bytes: usize,
    poll_interval: Duration,
    poll_grace: Duration,
    send_timeout: Duration,
    dial_timeout: Duration,
    coalesce_window: Duration,
    max_send_chunk: u64,
    accept_invalid_certs: bool,
    local_health: Option<HealthFn>,
}

impl fmt::Debug for Connector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connector")
            .field("base_url", &self.base_url)
            .field("path_prefix", &self.path_prefix)
            .field("meta", &self.meta)
            .field("prefer_stream", &self.prefer_stream)
            .field("upload_preference", &self.upload_preference)
            .field("prefer_websocket", &self.prefer_websocket)
            .field("prefer_resume", &self.prefer_resume)
            .finish_non_exhaustive()
    }
}

impl Connector {
    pub fn new(base_url: impl Into<String>) -> Connector {
        Connector {
            base_url: base_url.into(),
            path_prefix: DEFAULT_PATH_PREFIX.to_string(),
            auth_token: None,
            meta: BTreeMap::new(),
            prefer_stream: false,
            upload_preference: UploadPreference::Auto,
            upload_probe_timeout: DEFAULT_UPLOAD_PROBE_TIMEOUT,
            prefer_websocket: false,
            prefer_resume: false,
            max_replay_bytes: DEFAULT_MAX_REPLAY_BYTES,
            poll_interval: Duration::ZERO,
            poll_grace: DEFAULT_POLL_GRACE,
            send_timeout: DEFAULT_SEND_TIMEOUT,
            dial_timeout: DEFAULT_DIAL_TIMEOUT,
            coalesce_window: DEFAULT_COALESCE_WINDOW,
            max_send_chunk: 0,
            accept_invalid_certs: false,
            local_health: None,
        }
    }

    pub fn path_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.path_prefix = prefix.into();
        self
    }

    /// Sent as `Authorization: Bearer <token>` on every request.
    pub fn auth_token(mut self, token: impl Into<String>) -> Self {
        self.auth_token = Some(token.into());
        self
    }

    /// Adds an entry to the connect request's `meta` (§5.1).
    pub fn meta(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.meta.insert(key.into(), value.into());
        self
    }

    /// Asks for streamed download (§11); the server decides.
    pub fn prefer_stream(mut self, prefer: bool) -> Self {
        self.prefer_stream = prefer;
        self
    }

    /// Whether to ask for streamed upload (§12), and whether to probe the
    /// path first. Ignored by a server that offers no streaming.
    pub fn upload_stream_preference(mut self, p: UploadPreference) -> Self {
        self.upload_preference = p;
        self
    }

    /// Bounds the [`UploadPreference::Auto`] probe.
    pub fn upload_probe_timeout(mut self, d: Duration) -> Self {
        self.upload_probe_timeout = if d.is_zero() { DEFAULT_UPLOAD_PROBE_TIMEOUT } else { d };
        self
    }

    /// Asks to attach over one WebSocket (§13) instead of HTTP requests.
    pub fn prefer_websocket(mut self, prefer: bool) -> Self {
        self.prefer_websocket = prefer;
        self
    }

    /// Asks for a resumable session (§14): a transport failure is repaired
    /// by resuming the same session instead of ending it.
    pub fn prefer_resume(mut self, prefer: bool) -> Self {
        self.prefer_resume = prefer;
        self
    }

    /// Unacknowledged bytes a resumable connection retains for replay.
    pub fn max_replay_bytes(mut self, n: usize) -> Self {
        self.max_replay_bytes = if n == 0 { DEFAULT_MAX_REPLAY_BYTES } else { n };
        self
    }

    /// Pause between batch download polls that returned no data.
    pub fn poll_interval(mut self, d: Duration) -> Self {
        self.poll_interval = d;
        self
    }

    /// Added to the server's poll timeout or heartbeat interval before a
    /// silent download is considered dead.
    pub fn poll_grace(mut self, d: Duration) -> Self {
        self.poll_grace = if d.is_zero() { DEFAULT_POLL_GRACE } else { d };
        self
    }

    /// Bounds connect, batch uploads and the resume handshake.
    pub fn send_timeout(mut self, d: Duration) -> Self {
        self.send_timeout = if d.is_zero() { DEFAULT_SEND_TIMEOUT } else { d };
        self
    }

    /// Bounds connection setup and the WebSocket dial.
    pub fn dial_timeout(mut self, d: Duration) -> Self {
        self.dial_timeout = if d.is_zero() { DEFAULT_DIAL_TIMEOUT } else { d };
        self
    }

    /// How long to wait for more bytes before sending an upload (§9.2).
    /// Timers are only accurate to about a millisecond; under 0.1 ms there is
    /// no wait at all, for the lowest latency at the price of more messages.
    pub fn coalesce_window(mut self, d: Duration) -> Self {
        self.coalesce_window = d;
        self
    }

    /// Caps upload requests below the server's `max_send_bytes`.
    pub fn max_send_chunk(mut self, n: u64) -> Self {
        self.max_send_chunk = n;
        self
    }

    pub fn danger_accept_invalid_certs(mut self, accept: bool) -> Self {
        self.accept_invalid_certs = accept;
        self
    }

    /// Reported as `X-Local-Health` on download requests (§9.1).
    pub fn local_health(mut self, f: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        self.local_health = Some(Arc::new(f));
        self
    }

    fn url(&self, path: &str) -> String {
        let base = self.base_url.trim_end_matches('/');
        match self.path_prefix.trim_matches('/') {
            "" => format!("{base}{path}"),
            prefix => format!("{base}/{prefix}{path}"),
        }
    }

    fn headers(&self) -> HeaderMap {
        let mut h = HeaderMap::new();
        if let Some(token) = &self.auth_token
            && let Ok(v) = HeaderValue::from_str(&format!("Bearer {token}"))
        {
            h.insert(AUTHORIZATION, v);
        }
        h
    }

    fn client(&self, http1_only: bool) -> Result<reqwest::Client, Error> {
        let mut b = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(self.dial_timeout)
            .tcp_keepalive(Duration::from_secs(15))
            .tls_danger_accept_invalid_certs(self.accept_invalid_certs);
        if http1_only {
            b = b.http1_only();
        }
        Ok(b.build()?)
    }

    pub async fn connect(&self) -> Result<Conn, Error> {
        let http = self.client(false)?;
        let mut prefer_resume = self.prefer_resume;
        let mut force_batch_upload = false;
        loop {
            let cr = self.do_connect(&http, prefer_resume, force_batch_upload).await?;
            let delete_url = self.url(&format!("/{}", cr.session_id));
            if let Err(e) = self.check(&cr) {
                delete(&http, &delete_url, self.headers()).await;
                return Err(e);
            }
            let ws_http = if cr.transport == TRANSPORT_WEBSOCKET { Some(self.client(true)?) } else { None };
            let mut upload_stream = cr.stream_upload();
            if upload_stream && self.upload_preference == UploadPreference::Auto {
                let url = self.url(&format!("/{}/poll", cr.session_id));
                if !probe_upload_stream(&http, &url, self.headers(), self.upload_probe_timeout).await {
                    if cr.resumable {
                        log::warn!("pollmux: upload-stream probe did not pass; reconnecting with batch uploads");
                        delete(&http, &delete_url, self.headers()).await;
                        prefer_resume = cr.batch_resume;
                        force_batch_upload = true;
                        continue;
                    }
                    log::warn!(
                        "pollmux: upload-stream probe did not pass within {:?}, falling back to batch uploads — \
                         a proxy on this path likely buffers a long-lived request body",
                        self.upload_probe_timeout
                    );
                    upload_stream = false;
                }
            }
            let sh = Shared::new(self.clone(), http, ws_http, cr, upload_stream);
            let ws = if let Some(ws_http) = &sh.ws_http {
                match dial_ws(&sh, ws_http).await {
                    Ok(ws) => Some(ws),
                    Err(e) => {
                        delete(&sh.http, &sh.delete_url, sh.headers()).await;
                        return Err(Error::TransportFailed(format!("websocket dial failed: {e}")));
                    }
                }
            } else {
                None
            };
            return Ok(Conn::start(sh, ws));
        }
    }

    async fn do_connect(
        &self,
        http: &reqwest::Client,
        prefer_resume: bool,
        force_batch_upload: bool,
    ) -> Result<ConnectResponse, Error> {
        let mut body = json!({"protocol_version": PROTOCOL_VERSION, "meta": self.meta});
        let flags = [
            ("prefer_stream_mode", self.prefer_stream),
            ("prefer_stream_upload", !force_batch_upload && self.upload_preference != UploadPreference::Batch),
            ("prefer_websocket", self.prefer_websocket),
            ("prefer_resume", prefer_resume),
            ("batch_resume", prefer_resume),
        ];
        for (k, on) in flags {
            if on {
                body[k] = Value::Bool(true);
            }
        }
        if !self.poll_interval.is_zero() {
            body["poll_interval_ms"] = json!(self.poll_interval.as_millis() as u64);
        }
        let resp = http
            .post(self.url("/connect"))
            .headers(self.headers())
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_string())
            .timeout(self.send_timeout)
            .send()
            .await?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if status == StatusCode::UPGRADE_REQUIRED {
            return Err(Error::ProtocolVersion(text));
        }
        if status == StatusCode::UNAUTHORIZED || status.is_redirection() {
            return Err(Error::Unauthorized { status: status.as_u16(), body: text });
        }
        if status != StatusCode::OK {
            return Err(Error::Connect { status: status.as_u16(), body: text });
        }
        let v: Value = serde_json::from_str(&text).map_err(|e| Error::Protocol(format!("connect response: {e}")))?;
        ConnectResponse::from_json(&v)
    }

    fn check(&self, cr: &ConnectResponse) -> Result<(), Error> {
        cr.validate()?;
        let lim = &cr.limits;
        if cr.transport == TRANSPORT_WEBSOCKET {
            return Ok(());
        }
        if Duration::from_millis(lim.poll_timeout_ms) + self.poll_interval
            >= Duration::from_millis(lim.session_timeout_ms)
        {
            return Err(Error::Protocol("poll_timeout + poll_interval must stay below session_timeout".into()));
        }
        if cr.resumable
            && !cr.stream_download()
            && !cr.stream_upload()
            && self.poll_interval >= Duration::from_millis(lim.resume_grace_ms)
        {
            return Err(Error::Protocol(
                "poll_interval reaches resume_grace: a healthy batch session would expire between polls".into(),
            ));
        }
        Ok(())
    }
}

async fn delete(http: &reqwest::Client, url: &str, headers: HeaderMap) {
    let _ = http.delete(url).headers(headers).timeout(DEFAULT_DELETE_TIMEOUT).send().await;
}

/// The connect-time upload probe (§12.4): a real send-stream request of
/// filler the server discards, which must be answered 200 in time.
async fn probe_upload_stream(http: &reqwest::Client, url: &str, mut headers: HeaderMap, limit: Duration) -> bool {
    headers.insert(HEADER_SEND_STREAM, HeaderValue::from_static("true"));
    headers.insert(HEADER_SEND_STREAM_PROBE, HeaderValue::from_static("true"));
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
    let mut frames: Vec<Bytes> = Vec::new();
    let mut sent = 0;
    while sent < UPLOAD_PROBE_FILLER_BYTES {
        let n = UPLOAD_PROBE_CHUNK.min(UPLOAD_PROBE_FILLER_BYTES - sent);
        frames.push(encode_frame(&Frame::new(FRAME_DATA, vec![0u8; n])).into());
        sent += n;
    }
    frames.push(encode_frame(&Frame::new(FRAME_END, Vec::new())).into());
    let body = reqwest::Body::wrap_stream(futures_util::stream::iter(frames.into_iter().map(Ok::<_, io::Error>)));
    let probe = async {
        let resp = http.post(url).headers(headers).body(body).send().await.ok()?;
        let status = resp.status();
        let _ = resp.bytes().await;
        Some(status == StatusCode::OK)
    };
    matches!(timeout(limit, probe).await, Ok(Some(true)))
}

/// How a session ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// This side closed it (or dropped the [`Conn`]).
    Closed,
    /// For any other reason: the server closed it, or the transport failed
    /// and the session could not be resumed. Callers that reconnect should
    /// back off (§19).
    Failed,
}

/// Watches whether and how a [`Conn`]'s session has ended. Take one before
/// handing the `Conn` to something that owns it, such as a yamux session.
#[derive(Debug, Clone)]
pub struct ConnStatus(watch::Receiver<Option<Ended>>);

impl ConnStatus {
    pub fn ended(&self) -> Option<Ended> {
        *self.0.borrow()
    }

    pub fn transport_failed(&self) -> bool {
        self.ended() == Some(Ended::Failed)
    }

    pub async fn wait(&self) -> Ended {
        let mut rx = self.0.clone();
        match rx.wait_for(Option::is_some).await {
            Ok(e) => e.unwrap_or(Ended::Closed),
            Err(_) => self.ended().unwrap_or(Ended::Closed),
        }
    }
}

struct Shared {
    connector: Connector,
    http: reqwest::Client,
    ws_http: Option<reqwest::Client>,
    response: ConnectResponse,
    poll_url: String,
    delete_url: String,
    resume_url: String,
    ws_url: String,
    /// Bytes per batch upload.
    max_send: usize,
    /// Bytes per downstream response or message, and per upstream frame.
    max_frame: usize,
    upload_stream: bool,
    rl: Reliable,
    ended: watch::Sender<Option<Ended>>,
    closing: AtomicBool,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Shared {
    fn new(
        connector: Connector,
        http: reqwest::Client,
        ws_http: Option<reqwest::Client>,
        response: ConnectResponse,
        upload_stream: bool,
    ) -> Shared {
        let lim = &response.limits;
        let mut max_send = lim.max_send_bytes.min(DEFAULT_MAX_SEND_CHUNK);
        if connector.max_send_chunk > 0 {
            max_send = lim.max_send_bytes.min(connector.max_send_chunk);
        }
        let max_frame = response.poll_buffer_bytes().min(lim.max_send_bytes) as usize;
        let (out, inp) = (Arc::new(Pipe::default()), Arc::new(Pipe::default()));
        let rl = if response.resumable {
            let rl = Reliable::new(out, inp, connector.max_replay_bytes);
            if response.transport != TRANSPORT_WEBSOCKET && !response.stream_download() {
                rl.disable_eager_ack();
            }
            rl
        } else {
            Reliable::plain(out, inp)
        };
        let id = response.session_id.clone();
        Shared {
            poll_url: connector.url(&format!("/{id}/poll")),
            delete_url: connector.url(&format!("/{id}")),
            resume_url: connector.url(&format!("/{id}/resume")),
            ws_url: connector.url(&format!("/{id}/ws")),
            connector,
            http,
            ws_http,
            response,
            max_send: max_send.max(1) as usize,
            max_frame: max_frame.max(1),
            upload_stream,
            rl,
            ended: watch::Sender::new(None),
            closing: AtomicBool::new(false),
            task: Mutex::new(None),
        }
    }

    fn end(&self, how: Ended) {
        self.ended.send_if_modified(|e| {
            if e.is_some() {
                return false;
            }
            *e = Some(how);
            true
        });
    }

    fn take_task(&self) -> Option<JoinHandle<()>> {
        self.task.lock().unwrap_or_else(|e| e.into_inner()).take()
    }

    fn headers(&self) -> HeaderMap {
        self.connector.headers()
    }

    fn download_headers(&self) -> HeaderMap {
        let mut h = self.headers();
        h.insert(HEADER_RECEIVE_ONLY, HeaderValue::from_static("true"));
        if let Some(f) = &self.connector.local_health {
            h.insert(HEADER_LOCAL_HEALTH, HeaderValue::from_static(if f() { "ok" } else { "down" }));
        }
        h
    }

    fn lim(&self) -> &Limits {
        &self.response.limits
    }

    fn poll_timeout(&self) -> Duration {
        Duration::from_millis(self.lim().poll_timeout_ms)
    }

    fn heartbeat(&self) -> Duration {
        Duration::from_millis(self.lim().heartbeat_interval_ms)
    }

    /// How long a streamed or WebSocket download may stay silent.
    fn idle(&self) -> Duration {
        self.heartbeat() + self.connector.poll_grace
    }

    fn coalesce(&self) -> Duration {
        self.connector.coalesce_window
    }

    fn websocket(&self) -> bool {
        self.ws_http.is_some()
    }
}

async fn close(shared: Arc<Shared>) {
    if shared.closing.swap(true, Ordering::SeqCst) {
        return;
    }
    if let Some(task) = shared.take_task() {
        task.abort();
        let _ = task.await;
    }
    shared.end(Ended::Closed);
    delete(&shared.http, &shared.delete_url, shared.headers()).await;
}

/// A pollmux session seen from the client: an ordered byte stream.
///
/// Reads return end of stream once the session has ended. pollmux has no
/// half-close, so shutting down the write side ([`AsyncWriteExt::shutdown`],
/// or [`Conn::close`]) ends the whole session and DELETEs it (§15.1).
/// Dropping a `Conn` ends it too, sending the DELETE in the background.
/// A resumable session's reads and writes simply wait out a resume.
pub struct Conn {
    io: DuplexStream,
    shared: Arc<Shared>,
    closing: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
}

impl fmt::Debug for Conn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Conn").field("session_id", &self.session_id()).finish_non_exhaustive()
    }
}

impl Conn {
    fn start(shared: Shared, ws: Option<Ws>) -> Conn {
        let shared = Arc::new(shared);
        let (app, transport) = tokio::io::duplex(PIPE_BYTES);
        let (tr, tw) = tokio::io::split(transport);
        let task = tokio::spawn(run(shared.clone(), ws, tr, tw));
        *shared.task.lock().unwrap() = Some(task);
        Conn { io: app, shared, closing: None }
    }

    pub fn session_id(&self) -> &str {
        &self.shared.response.session_id
    }

    pub fn limits(&self) -> &Limits {
        &self.shared.response.limits
    }

    pub fn meta(&self) -> &BTreeMap<String, String> {
        &self.shared.response.meta
    }

    /// The server's connect response, with what was negotiated.
    pub fn response(&self) -> &ConnectResponse {
        &self.shared.response
    }

    /// Whether uploads are streamed: negotiated, and the probe (if any) passed.
    pub fn upload_streamed(&self) -> bool {
        self.shared.upload_stream
    }

    /// Whether the session negotiated resume.
    pub fn resumable(&self) -> bool {
        self.shared.response.resumable
    }

    /// The negotiated transport in one word: "websocket", or the download
    /// and upload modes, e.g. "stream/batch".
    pub fn transport(&self) -> String {
        let sh = &self.shared;
        if sh.websocket() {
            return TRANSPORT_WEBSOCKET.to_string();
        }
        let mode = |s: bool| if s { "stream" } else { "batch" };
        format!("{}/{}", mode(sh.response.stream_download()), mode(sh.upload_stream))
    }

    pub fn status(&self) -> ConnStatus {
        ConnStatus(self.shared.ended.subscribe())
    }

    pub fn is_closed(&self) -> bool {
        self.shared.ended.borrow().is_some()
    }

    /// Ends the session: stops the transport and DELETEs it (§15.1).
    pub async fn close(&mut self) {
        let _ = AsyncWriteExt::shutdown(self).await;
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        if self.shared.closing.swap(true, Ordering::SeqCst) {
            return;
        }
        if let Some(task) = self.shared.take_task() {
            task.abort();
        }
        self.shared.end(Ended::Closed);
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let shared = self.shared.clone();
            rt.spawn(async move { delete(&shared.http, &shared.delete_url, shared.headers()).await });
        }
    }
}

impl AsyncRead for Conn {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Conn {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        if self.closing.is_some() || self.shared.closing.load(Ordering::SeqCst) || self.shared.ended.borrow().is_some()
        {
            return Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, "pollmux: connection closed")));
        }
        Pin::new(&mut self.io).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let shared = self.shared.clone();
        let fut = self.closing.get_or_insert_with(|| Box::pin(close(shared)));
        match fut.as_mut().poll(cx) {
            Poll::Ready(()) => Pin::new(&mut self.io).poll_shutdown(cx),
            Poll::Pending => Poll::Pending,
        }
    }
}

type PipeRead = ReadHalf<DuplexStream>;
type PipeWrite = WriteHalf<DuplexStream>;

/// Why a set of legs ended.
#[derive(Debug)]
enum LegError {
    /// The server says the session is over (410, a Gone frame, 404).
    Gone(String),
    /// A response status the leg cannot work with.
    Status(u16, String),
    /// The byte layer caught an inconsistency or the session closed.
    Rel(RelError),
    /// A batch download started but did not finish in time.
    BodyTimeout(String),
    Other(String),
}

impl fmt::Display for LegError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LegError::Gone(s) => write!(f, "session gone: {s}"),
            LegError::Status(c, s) if s.is_empty() => write!(f, "status {c}"),
            LegError::Status(c, s) => write!(f, "status {c}: {s}"),
            LegError::Rel(e) => e.fmt(f),
            LegError::BodyTimeout(s) => write!(f, "batch poll response body did not finish in time: {s}"),
            LegError::Other(s) => f.write_str(s),
        }
    }
}

impl LegError {
    fn session_gone(&self) -> bool {
        matches!(self, LegError::Gone(_) | LegError::Rel(RelError::Closed) | LegError::Status(404 | 410, _))
    }
}

fn other(e: impl fmt::Display) -> LegError {
    LegError::Other(e.to_string())
}

fn status_err(status: StatusCode, body: String) -> LegError {
    match status {
        StatusCode::GONE => LegError::Gone(format!("status 410 {}", body.trim())),
        s => LegError::Status(s.as_u16(), body.trim().to_string()),
    }
}

async fn run(shared: Arc<Shared>, ws: Option<Ws>, mut tr: PipeRead, mut tw: PipeWrite) {
    let rl = &shared.rl;
    let from_app = async {
        let mut buf = vec![0u8; 64 << 10];
        loop {
            match tr.read(&mut buf).await {
                Ok(n) if n > 0 && rl.out.write(&buf[..n]) => {}
                _ => break,
            }
        }
        rl.out.close();
        std::future::pending::<()>().await;
    };
    let to_app = async {
        loop {
            let data = rl.inp.read(64 << 10).await;
            if data.is_empty() || tw.write_all(&data).await.is_err() {
                break;
            }
        }
        let _ = tw.shutdown().await;
    };
    tokio::pin!(to_app);
    let how = tokio::select! {
        how = supervise(&shared, ws) => how,
        _ = from_app => Ended::Closed,
        _ = &mut to_app => Ended::Closed,
    };
    rl.inp.close();
    let _ = timeout(DRAIN_ON_END, &mut to_app).await;
    let how = if shared.closing.load(Ordering::SeqCst) { Ended::Closed } else { how };
    shared.end(how);
}

#[derive(Default)]
struct Stability {
    fast: u32,
    body_timeouts: u32,
}

/// Runs one set of legs after another: a resumable session is resumed after
/// a transport failure (§14.5); anything else ends the session.
async fn supervise(sh: &Shared, mut ws: Option<Ws>) -> Ended {
    let rl = &sh.rl;
    let mut stability = Stability::default();
    loop {
        let started = Instant::now();
        let before = rl.progress();
        let err = match run_legs(sh, ws.take()).await {
            Ok(()) => return Ended::Closed,
            Err(e) => e,
        };
        if sh.closing.load(Ordering::SeqCst) {
            return Ended::Closed;
        }
        if !rl.resumable() {
            log::debug!("pollmux: transport of {} ended: {err}", sh.response.session_id);
            return Ended::Failed;
        }
        if err.session_gone() {
            log::debug!("pollmux: session {} ended: {err}", sh.response.session_id);
            return Ended::Failed;
        }
        if matches!(err, LegError::Rel(_)) || rl.is_broken() {
            log::warn!("pollmux: resumable session is no longer consistent, giving up on it: {err}");
            return Ended::Failed;
        }
        let received = rl.progress().1 != before.1;
        if matches!(err, LegError::BodyTimeout(_)) && !received {
            stability.body_timeouts += 1;
            if stability.body_timeouts >= MAX_CONSECUTIVE_BODY_TIMEOUTS {
                log::warn!(
                    "pollmux: batch poll responses keep timing out before they finish arriving, abandoning session; \
                     poll_buffer_bytes={} is likely too large for this link",
                    sh.max_frame
                );
                return Ended::Failed;
            }
        } else {
            stability.body_timeouts = 0;
        }
        log::warn!("pollmux: transport failed, resuming the session: {err}");
        match resume(sh).await {
            Ok(w) => ws = w,
            Err(e) => {
                if e.session_gone() {
                    log::debug!("pollmux: session {} ended: {e}", sh.response.session_id);
                } else {
                    log::warn!("pollmux: could not resume the session: {e}");
                }
                return Ended::Failed;
            }
        }
        if started.elapsed() >= LEGS_MIN_STABLE || rl.progress() != before {
            stability.fast = 0;
        } else {
            stability.fast += 1;
            if stability.fast >= MAX_CONSECUTIVE_FAST_RESUMES {
                log::warn!(
                    "pollmux: replacement legs failed too quickly after consecutive resumes, abandoning session"
                );
                return Ended::Failed;
            }
        }
        log::info!("pollmux: session resumed (recv_offset {}, unacked {} bytes)", rl.recv_offset(), rl.unacked());
    }
}

/// One transport's legs, until the first fails. `Ok` once the application
/// has closed its side.
async fn run_legs(sh: &Shared, ws: Option<Ws>) -> Result<(), LegError> {
    if let Some(ws) = ws {
        let (tx, rx) = ws.split();
        return tokio::select! {
            r = ws_read(sh, rx) => r,
            r = ws_write(sh, tx) => r,
        };
    }
    let down =
        async { if sh.response.stream_download() { stream_download(sh).await } else { batch_download(sh).await } };
    let up = async { if sh.upload_stream { stream_upload(sh).await } else { batch_upload(sh).await } };
    tokio::select! {
        r = down => r,
        r = up => r,
    }
}

fn jitter(d: Duration) -> Duration {
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(d.as_nanos() as u64);
    let f = 0.8 + 0.4 * (h.finish() % 10_000) as f64 / 10_000.0;
    d.mul_f64(f)
}

/// The resume handshake, retried with jittered backoff within the grace; a
/// refusal below 500 is final (§14.5).
async fn resume(sh: &Shared) -> Result<Option<Ws>, LegError> {
    let deadline = Instant::now() + Duration::from_millis(sh.lim().resume_grace_ms);
    let mut backoff = RESUME_INITIAL_BACKOFF;
    loop {
        let err = match do_resume(sh).await {
            Ok(server_recv) => {
                if !sh.rl.resume_out(server_recv) {
                    return Err(other(format!(
                        "server's recv_offset {server_recv} is outside what this side can replay"
                    )));
                }
                let Some(ws_http) = &sh.ws_http else {
                    return Ok(None);
                };
                match dial_ws(sh, ws_http).await {
                    Ok(ws) => return Ok(Some(ws)),
                    Err(e) => e,
                }
            }
            Err(LegError::Status(s, d)) if s < 500 => return Err(LegError::Status(s, d)),
            Err(e @ LegError::Gone(_)) => return Err(e),
            Err(e) => e,
        };
        if Instant::now() >= deadline {
            return Err(other(format!("resume grace exhausted: {err}")));
        }
        log::debug!("pollmux: resume attempt failed, retrying: {err}");
        tokio::time::sleep(jitter(backoff)).await;
        backoff = (backoff * 2).min(RESUME_MAX_BACKOFF);
    }
}

async fn do_resume(sh: &Shared) -> Result<u64, LegError> {
    let body = json!({"protocol_version": PROTOCOL_VERSION, "recv_offset": sh.rl.recv_offset()});
    let resp = sh
        .http
        .post(&sh.resume_url)
        .headers(sh.headers())
        .header(CONTENT_TYPE, "application/json")
        .body(body.to_string())
        .timeout(sh.connector.send_timeout)
        .send()
        .await
        .map_err(other)?;
    let status = resp.status();
    let text = resp.text().await.map_err(other)?;
    if status != StatusCode::OK {
        return Err(LegError::Status(status.as_u16(), text.trim().to_string()));
    }
    let v: Value = serde_json::from_str(&text).map_err(|e| other(format!("resume response: {e}")))?;
    if v.get("resumed").and_then(Value::as_bool) != Some(true) {
        return Err(LegError::Status(409, "server did not resume the session".into()));
    }
    v.get("recv_offset").and_then(Value::as_u64).ok_or_else(|| other("resume response without recv_offset"))
}

fn header_offset(h: &HeaderMap, name: &str) -> Result<u64, LegError> {
    let mut values = h.get_all(name).iter();
    let (Some(v), None) = (values.next(), values.next()) else {
        return Err(other(format!("expected exactly one {name} header")));
    };
    let s = v.to_str().unwrap_or("");
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(other(format!("invalid {name}: {s:?}")));
    }
    s.parse().map_err(|_| other(format!("invalid {name}: {s:?}")))
}

fn deliver(rl: &Reliable, f: &Frame) -> Result<(), LegError> {
    let resumable = rl.resumable();
    match f.kind {
        FRAME_HEARTBEAT => Ok(()),
        FRAME_DATA if !resumable => rl.push_in(&f.data).map_err(LegError::Rel),
        FRAME_DATA => Err(other("server sent an unnumbered data frame on a resumable session")),
        FRAME_SEQ_DATA if resumable => rl.recv_in(f.offset.unwrap_or(0), &f.data).map_err(LegError::Rel),
        FRAME_ACK if resumable => rl.ack(f.offset.unwrap_or(0)).map_err(LegError::Rel),
        k => Err(LegError::Other(format!("unexpected frame type {k:#x} on download"))),
    }
}

async fn batch_download(sh: &Shared) -> Result<(), LegError> {
    let rl = &sh.rl;
    let resumable = rl.resumable();
    let limit = sh.response.poll_buffer_bytes() as usize;
    let mut deadline = sh.poll_timeout() + sh.connector.poll_grace;
    if resumable {
        deadline += sh.connector.dial_timeout;
    }
    loop {
        let mut headers = sh.download_headers();
        if resumable {
            headers.insert(HEADER_RECV_OFFSET, HeaderValue::from(rl.recv_offset()));
        }
        let mut resp = sh.http.post(&sh.poll_url).headers(headers).timeout(deadline).send().await.map_err(other)?;
        let status = resp.status();
        if status != StatusCode::OK && status != StatusCode::NO_CONTENT {
            return Err(status_err(status, resp.text().await.unwrap_or_default()));
        }
        let mut body = Vec::new();
        loop {
            match resp.chunk().await {
                Ok(Some(c)) => {
                    body.extend_from_slice(&c);
                    if body.len() > limit {
                        return Err(other("poll response exceeds poll_buffer_bytes"));
                    }
                }
                Ok(None) => break,
                Err(e) if e.is_timeout() && status == StatusCode::OK => {
                    return Err(LegError::BodyTimeout(e.to_string()));
                }
                Err(e) => return Err(other(format!("reading batch response: {e}"))),
            }
        }
        if resumable {
            if status == StatusCode::OK && body.is_empty() {
                return Err(other("batch response is 200 with an empty body"));
            }
            let ack = header_offset(resp.headers(), HEADER_RECV_OFFSET)?;
            if status == StatusCode::OK {
                let off = header_offset(resp.headers(), HEADER_SEND_OFFSET)?;
                rl.recv_in(off, &body).map_err(LegError::Rel)?;
            }
            rl.ack(ack).map_err(LegError::Rel)?;
        } else {
            rl.push_in(&body).map_err(LegError::Rel)?;
        }
        if body.is_empty() && !sh.connector.poll_interval.is_zero() {
            tokio::time::sleep(sh.connector.poll_interval).await;
        }
    }
}

async fn stream_download(sh: &Shared) -> Result<(), LegError> {
    let idle = sh.idle();
    let idle_err = || other("stream leg idle for longer than heartbeat interval plus grace");
    loop {
        let send = sh.http.post(&sh.poll_url).headers(sh.download_headers()).send();
        let mut resp = timeout(idle, send).await.map_err(|_| idle_err())?.map_err(other)?;
        if resp.status() != StatusCode::OK {
            let status = resp.status();
            return Err(status_err(status, resp.text().await.unwrap_or_default()));
        }
        let mut dec = FrameDecoder::new(sh.response.poll_buffer_bytes());
        let mut ended = false;
        while !ended {
            let Some(chunk) = timeout(idle, resp.chunk()).await.map_err(|_| idle_err())?.map_err(other)? else {
                break;
            };
            for f in dec.feed(&chunk).map_err(other)? {
                match f.kind {
                    FRAME_END => {
                        ended = true;
                        break;
                    }
                    FRAME_GONE => return Err(LegError::Gone("gone frame".into())),
                    _ => deliver(&sh.rl, &f)?,
                }
            }
        }
        if !ended && !dec.at_boundary() {
            return Err(other("stream leg ended mid-frame"));
        }
    }
}

/// Returns Ok once the application side is closed and drained.
async fn batch_upload(sh: &Shared) -> Result<(), LegError> {
    let rl = &sh.rl;
    let resumable = rl.resumable();
    let ack_only = resumable && sh.response.stream_download();
    if resumable {
        rl.reset_ack();
    }
    loop {
        let (off, data) = match rl.next_out(sh.max_send, sh.poll_timeout(), sh.coalesce(), None).await {
            Next::Closed => return Ok(()),
            Next::Data(off, d) => (off, d),
            _ => (0, Vec::new()),
        };
        let due = rl.take_ack().is_some();
        if data.is_empty() && !(due && ack_only) {
            continue;
        }
        let mut headers = sh.headers();
        headers.insert(HEADER_SEND_ONLY, HeaderValue::from_static("true"));
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
        if resumable {
            headers.insert(HEADER_SEND_OFFSET, HeaderValue::from(off));
            headers.insert(HEADER_RECV_OFFSET, HeaderValue::from(rl.recv_offset()));
        }
        let resp = sh
            .http
            .post(&sh.poll_url)
            .headers(headers)
            .body(data)
            .timeout(sh.connector.send_timeout)
            .send()
            .await
            .map_err(other)?;
        let status = resp.status();
        if !resumable {
            if !matches!(status, StatusCode::OK | StatusCode::NO_CONTENT) {
                return Err(status_err(status, resp.text().await.unwrap_or_default()));
            }
            continue;
        }
        if status != StatusCode::OK {
            return Err(status_err(status, resp.text().await.unwrap_or_default()));
        }
        let ack = header_offset(resp.headers(), HEADER_RECV_OFFSET)?;
        let body = resp.bytes().await.map_err(other)?;
        if !body.is_empty() {
            return Err(other("unexpected batch send response body"));
        }
        rl.ack(ack).map_err(LegError::Rel)?;
    }
}

/// One send-stream request after another (§12); Ok once the application
/// side is closed.
async fn stream_upload(sh: &Shared) -> Result<(), LegError> {
    loop {
        if send_stream_once(sh).await? {
            return Ok(());
        }
    }
}

/// One send-stream leg; true if it ended because the application closed.
async fn send_stream_once(sh: &Shared) -> Result<bool, LegError> {
    let (tx, rx) = mpsc::channel::<Bytes>(2);
    let body =
        futures_util::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|b| (Ok::<_, io::Error>(b), rx)) });
    let mut headers = sh.headers();
    headers.insert(HEADER_SEND_STREAM, HeaderValue::from_static("true"));
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
    let limit = Duration::from_millis(sh.lim().stream_max_duration_ms) + sh.heartbeat() + sh.connector.poll_grace;
    let req = sh.http.post(&sh.poll_url).headers(headers).body(reqwest::Body::wrap_stream(body)).timeout(limit).send();
    tokio::pin!(req);
    let feed = feed_send_stream(sh, tx);
    tokio::pin!(feed);
    let mut app_closed = None;
    loop {
        tokio::select! {
            r = &mut req => {
                let resp = r.map_err(other)?;
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                if status != StatusCode::OK {
                    return Err(status_err(status, text));
                }
                return Ok(app_closed.unwrap_or(false));
            }
            f = &mut feed, if app_closed.is_none() => app_closed = Some(f?),
        }
    }
}

async fn feed_send_stream(sh: &Shared, tx: mpsc::Sender<Bytes>) -> Result<bool, LegError> {
    let rl = &sh.rl;
    let deadline = Instant::now() + Duration::from_millis(sh.lim().stream_max_duration_ms);
    let closed = || other("send-stream request ended");
    rl.reset_ack();
    loop {
        let next = rl.next_out(sh.max_frame, sh.heartbeat(), sh.coalesce(), None).await;
        let mut out = Vec::new();
        let interrupted = match next {
            Next::Closed => {
                tx.send(encode_frame(&Frame::new(FRAME_END, Vec::new())).into()).await.map_err(|_| closed())?;
                return Ok(true);
            }
            Next::Interrupted => true,
            _ => false,
        };
        if let Some(ack) = rl.take_ack() {
            out.extend(encode_frame(&Frame::ack(ack)));
        }
        match next {
            Next::Data(off, d) if rl.resumable() => out.extend(encode_frame(&Frame::seq_data(off, d))),
            Next::Data(_, d) => out.extend(encode_frame(&Frame::new(FRAME_DATA, d))),
            _ if !interrupted => out.extend(encode_frame(&Frame::new(FRAME_HEARTBEAT, Vec::new()))),
            _ => {}
        }
        if Instant::now() > deadline {
            out.extend(encode_frame(&Frame::new(FRAME_END, Vec::new())));
            tx.send(out.into()).await.map_err(|_| closed())?;
            return Ok(false);
        }
        if !out.is_empty() {
            tx.send(out.into()).await.map_err(|_| closed())?;
        }
    }
}

/// `GET {prefix}/{id}/ws` over an HTTP/1.1 upgrade (§13.1).
async fn dial_ws(sh: &Shared, ws_http: &reqwest::Client) -> Result<Ws, LegError> {
    let key = generate_key();
    let req = ws_http
        .get(&sh.ws_url)
        .headers(sh.headers())
        .header(CONNECTION, "Upgrade")
        .header(UPGRADE, "websocket")
        .header(SEC_WEBSOCKET_VERSION, "13")
        .header(SEC_WEBSOCKET_KEY, &key)
        .send();
    let resp =
        timeout(sh.connector.dial_timeout, req).await.map_err(|_| other("websocket dial timed out"))?.map_err(other)?;
    let status = resp.status();
    if status != StatusCode::SWITCHING_PROTOCOLS {
        return Err(status_err(status, resp.text().await.unwrap_or_default()));
    }
    let accept = resp.headers().get(SEC_WEBSOCKET_ACCEPT).and_then(|v| v.to_str().ok()).unwrap_or("");
    if accept != derive_accept_key(key.as_bytes()) {
        return Err(other("websocket handshake: bad Sec-WebSocket-Accept"));
    }
    let upgraded = timeout(sh.connector.dial_timeout, resp.upgrade())
        .await
        .map_err(|_| other("websocket upgrade timed out"))?
        .map_err(other)?;
    let mut config = WebSocketConfig::default();
    config.max_message_size = Some(sh.response.poll_buffer_bytes() as usize + 1 + OFFSET_LEN);
    config.max_frame_size = config.max_message_size;
    Ok(WebSocketStream::from_raw_socket(upgraded, Role::Client, Some(config)).await)
}

async fn ws_read(sh: &Shared, mut rx: futures_util::stream::SplitStream<Ws>) -> Result<(), LegError> {
    let idle = sh.idle();
    loop {
        let msg = match timeout(idle, rx.next()).await {
            Err(_) => return Err(other(format!("websocket silent for {idle:?}"))),
            Ok(None) => return Err(other("websocket closed")),
            Ok(Some(Err(e))) => return Err(other(e)),
            Ok(Some(Ok(m))) => m,
        };
        match msg {
            Message::Binary(b) => deliver(&sh.rl, &decode_ws_message(&b).map_err(other)?)?,
            Message::Close(c) => return Err(other(format!("websocket closed by the server: {c:?}"))),
            _ => {}
        }
    }
}

async fn ws_write(sh: &Shared, mut tx: futures_util::stream::SplitSink<Ws, Message>) -> Result<(), LegError> {
    let rl = &sh.rl;
    let idle = sh.idle();
    rl.reset_ack();
    let msg = |f: Frame| Message::Binary(encode_ws_message(&f).unwrap_or_default().into());
    loop {
        let next = rl.next_out(sh.max_frame, sh.heartbeat(), sh.coalesce(), None).await;
        let mut msgs = Vec::new();
        let interrupted = match next {
            Next::Closed => {
                let _ = timeout(Duration::from_secs(1), tx.close()).await;
                return Ok(());
            }
            Next::Interrupted => true,
            _ => false,
        };
        if let Some(ack) = rl.take_ack() {
            msgs.push(msg(Frame::ack(ack)));
        }
        match next {
            Next::Data(off, d) if rl.resumable() => msgs.push(msg(Frame::seq_data(off, d))),
            Next::Data(_, d) => msgs.push(msg(Frame::new(FRAME_DATA, d))),
            _ if !interrupted => msgs.push(msg(Frame::new(FRAME_HEARTBEAT, Vec::new()))),
            _ => {}
        }
        for m in msgs {
            timeout(idle, tx.send(m)).await.map_err(|_| other("websocket write timed out"))?.map_err(other)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_preferences() {
        assert_eq!("".parse(), Ok(UploadPreference::Auto));
        assert_eq!("stream".parse(), Ok(UploadPreference::Stream));
        assert_eq!("batch".parse(), Ok(UploadPreference::Batch));
        assert!("Stream".parse::<UploadPreference>().is_err());
    }

    #[test]
    fn jitter_stays_within_a_fifth() {
        for _ in 0..100 {
            let d = jitter(Duration::from_millis(1000));
            assert!(d >= Duration::from_millis(800) && d <= Duration::from_millis(1200), "{d:?}");
        }
    }
}
