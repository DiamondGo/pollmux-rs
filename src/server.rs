//! pollmux server on axum (conformance levels L0–L4).
//!
//! Serves batch polls (§9), streamed download (§11) and streamed upload with
//! its probe (§12) — one switch, [`PollMode::Stream`], offers both streamed
//! directions, as the reference does — WebSocket attachment (§13,
//! [`ServerConfig::enable_websocket`]) and resumable sessions (§14,
//! [`ServerConfig::enable_resume`]), batch directions included.
//!
//! Each session reaches the application as a [`ServerSession`], a tokio byte
//! stream, so [`crate::yamux::Session`] runs on it like on a client
//! [`crate::Conn`]:
//!
//! ```no_run
//! use pollmux::server::{Application, PollMode, Server, ServerConfig, ServerSession};
//! use pollmux::yamux::Session;
//!
//! struct Echo;
//!
//! impl Application for Echo {
//!     async fn on_connect(&self, session: ServerSession) -> Result<(), String> {
//!         tokio::spawn(async move {
//!             let sess = Session::server(session);
//!             while let Ok(mut st) = sess.accept_stream().await {
//!                 tokio::spawn(async move {
//!                     let (mut r, mut w) = tokio::io::split(&mut st);
//!                     let _ = tokio::io::copy(&mut r, &mut w).await;
//!                 });
//!             }
//!         });
//!         Ok(())
//!     }
//! }
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let config = ServerConfig { poll_mode: PollMode::Stream, enable_websocket: true, enable_resume: true, ..ServerConfig::default() };
//! let server = Server::new(config, Echo)?;
//! let _sweeper = server.spawn_sweeper();
//! use axum::serve::ListenerExt;
//! // axum::serve leaves Nagle on, which stalls small WebSocket frames.
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?.tap_io(|tcp| {
//!     let _ = tcp.set_nodelay(true);
//! });
//! axum::serve(listener, server.router("/tunnel")).await?;
//! # Ok(())
//! # }
//! ```

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, BodyDataStream, Bytes, HttpBody};
use axum::extract::Path;
use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade, close_code};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::pipe::Pipe;
use crate::protocol::{
    FRAME_ACK, FRAME_DATA, FRAME_END, FRAME_GONE, FRAME_HEARTBEAT, FRAME_SEQ_DATA, Frame, FrameDecoder,
    HEADER_RECEIVE_ONLY, HEADER_RECV_OFFSET, HEADER_SEND_OFFSET, HEADER_SEND_ONLY, HEADER_SEND_STREAM,
    HEADER_SEND_STREAM_PROBE, OFFSET_LEN, POLL_MODE_BATCH, POLL_MODE_STREAM, PROTOCOL_VERSION, TRANSPORT_WEBSOCKET,
    decode_ws_message, encode_frame, encode_ws_message,
};
use crate::reliable::{Attachment, DEFAULT_MAX_REPLAY_BYTES, Next, RelError, Reliable};

pub const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_SESSION_TIMEOUT: Duration = Duration::from_secs(60);
pub const DEFAULT_SWEEP_INTERVAL: Duration = Duration::from_secs(5);
pub const DEFAULT_POLL_BUFFER_BYTES: usize = 256 << 10;
pub const DEFAULT_MAX_SEND_BYTES: usize = 1 << 20;
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
pub const DEFAULT_STREAM_MAX_DURATION: Duration = Duration::from_secs(45);
pub const DEFAULT_COALESCE_WINDOW: Duration = Duration::from_millis(2);
pub const DEFAULT_RESUME_GRACE: Duration = Duration::from_secs(30);
pub const MAX_RESUME_GRACE: Duration = Duration::from_secs(300);
pub const DEFAULT_MAX_DETACHED_RESUMABLE: usize = 1024;
const STREAM_READ_GRACE: Duration = Duration::from_secs(10);
/// How long past its declared poll interval a resumable pure-batch session
/// may sit between polls before it counts as detached (§15.3).
const BATCH_POLL_GAP_ALLOWANCE: Duration = Duration::from_secs(10);
const DRAIN_LIMIT: usize = 64 << 10;
const DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
/// Request body bytes left unread by a handler that are read and dropped
/// before its response goes out, as Go's net/http does.
const UNREAD_BODY_DRAIN: usize = 256 << 10;
const MAX_CONNECT_BODY: usize = 64 << 10;
const IO_BUFFER: usize = 256 << 10;

/// Which download modes the server offers. `Stream` offers streamed download
/// and streamed upload; the client still has to ask for each.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PollMode {
    #[default]
    Batch,
    Stream,
}

/// Server limits, handed to clients at connect time (§7).
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub poll_mode: PollMode,
    pub poll_timeout: Duration,
    pub session_timeout: Duration,
    pub sweep_interval: Duration,
    pub coalesce_window: Duration,
    pub poll_buffer_bytes: usize,
    pub max_send_bytes: usize,
    pub heartbeat_interval: Duration,
    pub stream_max_duration: Duration,
    /// Offer WebSocket attachment (§13) to clients that ask.
    pub enable_websocket: bool,
    /// Offer resumable sessions (§14) to clients that ask.
    pub enable_resume: bool,
    /// How long a detached resumable session waits to be resumed; at most
    /// [`MAX_RESUME_GRACE`].
    pub resume_grace: Duration,
    /// Unacknowledged bytes each direction retains for replay; beyond it the
    /// session stops being resumable. 0 means the default (16 MiB).
    pub max_replay_bytes: usize,
    /// How many resumable sessions may wait detached at once; the sweeper
    /// evicts the longest-detached beyond it. 0 disables the cap.
    pub max_detached_resumable: usize,
    /// Logs one warning when either direction of a session buffers this
    /// many bytes. 0 disables it.
    pub high_water_warn: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            poll_mode: PollMode::Batch,
            poll_timeout: DEFAULT_POLL_TIMEOUT,
            session_timeout: DEFAULT_SESSION_TIMEOUT,
            sweep_interval: DEFAULT_SWEEP_INTERVAL,
            coalesce_window: DEFAULT_COALESCE_WINDOW,
            poll_buffer_bytes: DEFAULT_POLL_BUFFER_BYTES,
            max_send_bytes: DEFAULT_MAX_SEND_BYTES,
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            stream_max_duration: DEFAULT_STREAM_MAX_DURATION,
            enable_websocket: false,
            enable_resume: false,
            resume_grace: DEFAULT_RESUME_GRACE,
            max_replay_bytes: DEFAULT_MAX_REPLAY_BYTES,
            max_detached_resumable: DEFAULT_MAX_DETACHED_RESUMABLE,
            high_water_warn: 0,
        }
    }
}

impl ServerConfig {
    /// Rejects settings no runtime behaviour can make work.
    pub fn check(&self) -> Result<(), String> {
        if self.session_timeout < 2 * self.poll_timeout {
            return Err(format!(
                "session_timeout={:?} is below 2×poll_timeout={:?}; a healthy client between polls would be swept as dead",
                self.session_timeout, self.poll_timeout
            ));
        }
        if self.poll_mode == PollMode::Stream && self.stream_max_duration < 2 * self.heartbeat_interval {
            return Err(format!(
                "stream_max_duration={:?} is below 2×heartbeat_interval={:?}",
                self.stream_max_duration, self.heartbeat_interval
            ));
        }
        if self.poll_timeout.is_zero()
            || self.sweep_interval.is_zero()
            || self.coalesce_window.is_zero()
            || self.heartbeat_interval.is_zero()
        {
            return Err("poll_timeout, sweep_interval, coalesce_window and heartbeat_interval must be positive".into());
        }
        if self.poll_buffer_bytes == 0 || self.max_send_bytes == 0 {
            return Err("poll_buffer_bytes and max_send_bytes must be positive".into());
        }
        if self.resume_grace > MAX_RESUME_GRACE {
            return Err(format!("resume_grace={:?} exceeds {:?}", self.resume_grace, MAX_RESUME_GRACE));
        }
        if self.enable_resume && self.resume_grace.is_zero() {
            return Err("resume_grace must be positive when resume is enabled".into());
        }
        Ok(())
    }

    fn limits(&self, streamed: bool, resumable: bool) -> Value {
        let mut lim = json!({
            "max_send_bytes": self.max_send_bytes,
            "poll_timeout_ms": self.poll_timeout.as_millis() as u64,
            "session_timeout_ms": self.session_timeout.as_millis() as u64,
            "poll_buffer_bytes": self.poll_buffer_bytes,
        });
        if streamed {
            lim["heartbeat_interval_ms"] = json!(self.heartbeat_interval.as_millis() as u64);
            lim["stream_max_duration_ms"] = json!(self.stream_max_duration.as_millis() as u64);
        }
        if resumable {
            lim["resume_grace_ms"] = json!(self.resume_grace.as_millis() as u64);
        }
        lim
    }

    fn max_replay(&self) -> usize {
        if self.max_replay_bytes == 0 { DEFAULT_MAX_REPLAY_BYTES } else { self.max_replay_bytes }
    }
}

/// A connect request body (§5.2), decoded as the reference decodes it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnectRequest {
    pub protocol_version: i64,
    pub meta: BTreeMap<String, String>,
    pub prefer_stream_mode: bool,
    pub prefer_stream_upload: bool,
    pub prefer_websocket: bool,
    pub prefer_resume: bool,
    pub batch_resume: bool,
    pub poll_interval_ms: i64,
}

/// The first JSON value of a body as an object; `None` for an empty body.
fn first_object(body: &[u8], what: &str) -> Result<Option<Map<String, Value>>, String> {
    let first = serde_json::Deserializer::from_slice(body).into_iter::<Value>().next();
    match first {
        None | Some(Ok(Value::Null)) => Ok(None),
        Some(Err(e)) => Err(format!("malformed {what}: {e}")),
        Some(Ok(Value::Object(obj))) => Ok(Some(obj)),
        Some(Ok(_)) => Err(format!("malformed {what}: not a JSON object")),
    }
}

impl ConnectRequest {
    /// An empty body is an empty request; unknown fields are ignored; known
    /// fields must have their types. Only the first JSON value counts.
    pub fn parse(body: &[u8]) -> Result<ConnectRequest, String> {
        let Some(obj) = first_object(body, "connect request")? else {
            return Ok(ConnectRequest::default());
        };
        let flag = |k: &str| match obj.get(k) {
            None | Some(Value::Null) => Ok(false),
            Some(Value::Bool(b)) => Ok(*b),
            Some(_) => Err(format!("malformed connect request: {k} is not a boolean")),
        };
        let int = |k: &str| match obj.get(k) {
            None | Some(Value::Null) => Ok(0),
            Some(Value::Number(n)) if n.as_i64().is_some() => Ok(n.as_i64().unwrap_or_default()),
            Some(_) => Err(format!("malformed connect request: {k} is not an integer")),
        };
        let mut meta = BTreeMap::new();
        match obj.get("meta") {
            None | Some(Value::Null) => {}
            Some(Value::Object(m)) => {
                for (k, v) in m {
                    let Value::String(s) = v else {
                        return Err("malformed connect request: meta is not an object of strings".into());
                    };
                    meta.insert(k.clone(), s.clone());
                }
            }
            Some(_) => return Err("malformed connect request: meta is not an object of strings".into()),
        }
        Ok(ConnectRequest {
            protocol_version: int("protocol_version")?,
            meta,
            prefer_stream_mode: flag("prefer_stream_mode")?,
            prefer_stream_upload: flag("prefer_stream_upload")?,
            prefer_websocket: flag("prefer_websocket")?,
            prefer_resume: flag("prefer_resume")?,
            batch_resume: flag("batch_resume")?,
            poll_interval_ms: int("poll_interval_ms")?,
        })
    }
}

/// A resume request body (§14.5).
fn parse_resume(body: &[u8]) -> Result<(i64, u64), String> {
    let Some(obj) = first_object(body, "resume request")? else {
        return Ok((0, 0));
    };
    let version = match obj.get("protocol_version") {
        None | Some(Value::Null) => 0,
        Some(Value::Number(n)) if n.as_i64().is_some() => n.as_i64().unwrap_or_default(),
        Some(_) => return Err("malformed resume request: protocol_version is not an integer".into()),
    };
    let offset = match obj.get("recv_offset") {
        None | Some(Value::Null) => 0,
        Some(Value::Number(n)) if n.as_u64().is_some() => n.as_u64().unwrap_or_default(),
        Some(_) => return Err("malformed resume request: recv_offset is not an unsigned integer".into()),
    };
    Ok((version, offset))
}

/// A hook's rejection, answered with this status.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct StatusError {
    pub status: u16,
    pub message: String,
}

impl StatusError {
    pub fn new(status: u16, message: impl Into<String>) -> StatusError {
        StatusError { status, message: message.into() }
    }
}

/// Why the server ended a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisconnectReason {
    ClientDelete,
    Evicted,
    ServerClose,
    ProtocolViolation,
}

/// The application behind the server. Only `on_connect` is required.
pub trait Application: Send + Sync + 'static {
    /// Vets a connect. An error rejects it with its status; the meta returned
    /// is merged over the client's, and wins.
    fn authenticate(
        &self,
        headers: &HeaderMap,
        request: &ConnectRequest,
    ) -> impl Future<Output = Result<BTreeMap<String, String>, StatusError>> + Send {
        let _ = (headers, request);
        async { Ok(BTreeMap::new()) }
    }

    /// Takes a new session. Runs after the session is registered and before
    /// the connect response is written, so a first poll racing it still
    /// finds the session. An error aborts the connect with 500.
    fn on_connect(&self, session: ServerSession) -> impl Future<Output = Result<(), String>> + Send;

    /// Runs on every poll before any wait; must not block.
    fn on_poll(&self, session: &SessionHandle, headers: &HeaderMap) {
        let _ = (session, headers);
    }

    /// Runs when a poll ends without its response having been delivered:
    /// the client or a proxy dropped the connection.
    fn on_poll_dropped(&self, session: &SessionHandle) {
        let _ = session;
    }

    /// Runs once when the server ends a session (DELETE, eviction,
    /// [`Server::close_session`]); not when the application closes it.
    fn on_disconnect(&self, session: &SessionHandle, reason: DisconnectReason) {
        let _ = (session, reason);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Dir {
    Down,
    Up,
    Both,
}

/// Which handler owns each direction of a resumable session (§14.6). A
/// newcomer displaces the current owner; see [`Attachment`].
#[derive(Default)]
struct Attachments {
    st: Mutex<AttState>,
}

#[derive(Default)]
struct AttState {
    down: Option<Arc<Attachment>>,
    up: Option<Arc<Attachment>>,
    resuming: bool,
}

impl Attachments {
    fn lock(&self) -> MutexGuard<'_, AttState> {
        self.st.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `None` while a resume handshake is in progress (503).
    fn attach(&self, dir: Dir) -> Option<Arc<Attachment>> {
        let mut st = self.lock();
        if st.resuming {
            return None;
        }
        let a = Arc::new(Attachment::default());
        if dir != Dir::Up
            && let Some(old) = st.down.replace(a.clone())
        {
            old.kick();
        }
        if dir != Dir::Down
            && let Some(old) = st.up.replace(a.clone())
        {
            old.kick();
        }
        Some(a)
    }

    fn detach(&self, a: &Arc<Attachment>) {
        let mut st = self.lock();
        if st.down.as_ref().is_some_and(|d| Arc::ptr_eq(d, a)) {
            st.down = None;
        }
        if st.up.as_ref().is_some_and(|u| Arc::ptr_eq(u, a)) {
            st.up = None;
        }
    }

    fn begin_resume(&self) -> bool {
        let mut st = self.lock();
        if st.resuming {
            return false;
        }
        st.resuming = true;
        if let Some(d) = st.down.take() {
            d.kick();
        }
        if let Some(u) = st.up.take() {
            u.kick();
        }
        true
    }

    fn end_resume(&self) {
        self.lock().resuming = false;
    }
}

struct SessionState {
    closed: bool,
    closed_at: Option<Instant>,
    poll_in_flight: u32,
    last_active: Instant,
    /// When the last transport left; a resumable session's grace runs from here.
    detached_at: Instant,
    ws_attached: bool,
}

struct SessionInner {
    id: String,
    meta: BTreeMap<String, String>,
    stream_download: bool,
    stream_upload: bool,
    websocket: bool,
    batch_resume: bool,
    up: Arc<Pipe>,
    down: Arc<Pipe>,
    /// Set for a resumable session: out is `down`, in is `up`.
    rs: Option<Reliable>,
    att: Attachments,
    resume_grace: Duration,
    /// A resumable pure-batch session's normal gap between polls.
    poll_gap: Duration,
    state: Mutex<SessionState>,
    closed_tx: watch::Sender<bool>,
}

/// A handle on a session for the server and the application: identity,
/// state, and closing it. Cheap to clone.
#[derive(Clone)]
pub struct SessionHandle(Arc<SessionInner>);

impl std::fmt::Debug for SessionHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionHandle").field("id", &self.0.id).finish_non_exhaustive()
    }
}

impl SessionHandle {
    pub fn id(&self) -> &str {
        &self.0.id
    }

    /// The client's meta merged with what `authenticate` returned.
    pub fn meta(&self) -> &BTreeMap<String, String> {
        &self.0.meta
    }

    pub fn stream_download(&self) -> bool {
        self.0.stream_download
    }

    pub fn stream_upload(&self) -> bool {
        self.0.stream_upload
    }

    /// Whether the session attaches over WebSocket.
    pub fn websocket(&self) -> bool {
        self.0.websocket
    }

    /// Whether the session negotiated resume and can still be resumed.
    pub fn resumable(&self) -> bool {
        self.0.rs.as_ref().is_some_and(|r| !r.is_broken())
    }

    /// When a detached resumable session's grace runs out; `None` unless
    /// the session is resumable and has nothing attached.
    pub fn resume_deadline(&self) -> Option<Instant> {
        if !self.resumable() {
            return None;
        }
        let st = self.state();
        if st.poll_in_flight != 0 || st.closed {
            return None;
        }
        Some(st.detached_at + self.0.resume_grace)
    }

    /// How many polls and transports are attached now.
    pub fn poll_in_flight(&self) -> u32 {
        self.state().poll_in_flight
    }

    /// The most bytes each direction ever buffered: (to server, to client).
    pub fn hi_water(&self) -> (usize, usize) {
        (self.0.up.hi_water(), self.0.down.hi_water())
    }

    pub fn is_closed(&self) -> bool {
        self.state().closed
    }

    /// Ends the session: parked and later polls answer 410 until the
    /// sweeper forgets it. No `on_disconnect`.
    pub fn close(&self) {
        self.mark_closed();
    }

    /// Resolves once the session has ended.
    pub async fn closed(&self) {
        let mut rx = self.0.closed_tx.subscribe();
        let _ = rx.wait_for(|c| *c).await;
    }

    fn state(&self) -> MutexGuard<'_, SessionState> {
        self.0.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn rs(&self) -> Option<&Reliable> {
        self.0.rs.as_ref()
    }

    fn in_resume_grace(&self, st: &SessionState, now: Instant) -> bool {
        self.resumable() && st.poll_in_flight == 0 && now.duration_since(st.detached_at) <= self.0.resume_grace
    }

    fn resume_expired(&self, st: &SessionState, now: Instant) -> bool {
        self.resumable() && st.poll_in_flight == 0 && now.duration_since(st.detached_at) > self.0.resume_grace
    }

    fn mark_closed(&self) -> bool {
        {
            let mut st = self.state();
            if st.closed {
                return false;
            }
            st.closed = true;
            st.closed_at = Some(Instant::now());
        }
        self.finish_close();
        true
    }

    fn finish_close(&self) {
        self.0.up.close();
        self.0.down.close();
        self.0.closed_tx.send_replace(true);
    }
}

/// One session seen from the application: an ordered byte stream. Reads end
/// once the session has ended; shutting down or dropping it ends the session
/// after what was written has been queued for the client.
pub struct ServerSession {
    handle: SessionHandle,
    io: DuplexStream,
}

impl std::fmt::Debug for ServerSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerSession").field("id", &self.handle.0.id).finish_non_exhaustive()
    }
}

impl ServerSession {
    fn start(handle: SessionHandle) -> ServerSession {
        let (app_end, pump_end) = tokio::io::duplex(IO_BUFFER);
        let (mut from_app, mut to_app) = tokio::io::split(pump_end);
        let h = handle.clone();
        tokio::spawn(async move {
            loop {
                let data = h.0.up.read(64 << 10).await;
                if data.is_empty() || to_app.write_all(&data).await.is_err() {
                    break;
                }
            }
            let _ = to_app.shutdown().await;
        });
        let h = handle.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 64 << 10];
            loop {
                tokio::select! {
                    r = from_app.read(&mut buf) => match r {
                        Ok(n) if n > 0 && h.0.down.write(&buf[..n]) => {}
                        _ => break,
                    },
                    _ = h.closed() => break,
                }
            }
            h.mark_closed();
        });
        ServerSession { handle, io: app_end }
    }

    pub fn id(&self) -> &str {
        self.handle.id()
    }

    pub fn meta(&self) -> &BTreeMap<String, String> {
        self.handle.meta()
    }

    pub fn handle(&self) -> SessionHandle {
        self.handle.clone()
    }
}

impl AsyncRead for ServerSession {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for ServerSession {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        if self.handle.is_closed() {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

struct ServerInner<A> {
    config: ServerConfig,
    app: A,
    sessions: Mutex<HashMap<String, SessionHandle>>,
}

/// The pollmux endpoints and the session store behind them. Cheap to clone.
pub struct Server<A> {
    inner: Arc<ServerInner<A>>,
}

impl<A> Clone for Server<A> {
    fn clone(&self) -> Self {
        Server { inner: self.inner.clone() }
    }
}

/// Stops the sweeper when dropped.
pub struct SweeperGuard(JoinHandle<()>);

impl Drop for SweeperGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

enum ReadError {
    TooLarge,
    Body,
}

async fn read_bounded(body: Body, limit: usize) -> Result<Vec<u8>, ReadError> {
    let mut stream = body.into_data_stream();
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| ReadError::Body)?;
        if out.len() + chunk.len() > limit {
            return Err(ReadError::TooLarge);
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn error(status: u16, message: impl Into<String>) -> Response {
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    json_response(status, &json!({ "error": message.into() }))
}

fn json_response(status: StatusCode, v: &Value) -> Response {
    let mut body = serde_json::to_vec(v).unwrap_or_default();
    body.push(b'\n');
    (status, [(header::CONTENT_TYPE, HeaderValue::from_static("application/json"))], body).into_response()
}

fn header_is_true(headers: &HeaderMap, name: &str) -> bool {
    headers.get(name).is_some_and(|v| v == "true")
}

/// Exactly one header of decimal digits (§14.7).
fn batch_offset(headers: &HeaderMap, name: &str) -> Result<u64, String> {
    let mut values = headers.get_all(name).iter();
    let (Some(v), None) = (values.next(), values.next()) else {
        return Err(format!("expected exactly one {name} header"));
    };
    let s = v.to_str().unwrap_or("");
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid {name}: {s:?}"));
    }
    s.parse().map_err(|_| format!("invalid {name}: {s:?}"))
}

fn offset_value(n: u64) -> HeaderValue {
    HeaderValue::from(n)
}

/// Reads what is left of a request body, within bounds: hyper closes a
/// connection whose request body was not read to its end, and a client
/// reusing it would fail its next request.
async fn drain(mut data: axum::body::BodyDataStream) {
    let read = async {
        let mut left = DRAIN_LIMIT;
        while let Some(Ok(c)) = data.next().await {
            if c.len() >= left {
                return;
            }
            left -= c.len();
        }
    };
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, read).await;
}

/// A request body that hands itself back if dropped before its end.
struct TrackedBody {
    inner: Option<BodyDataStream>,
    done: bool,
    back: Option<oneshot::Sender<BodyDataStream>>,
}

impl futures_util::Stream for TrackedBody {
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(inner) = self.inner.as_mut() else { return Poll::Ready(None) };
        let next = Pin::new(inner).poll_next(cx);
        if let Poll::Ready(None) = next {
            self.done = true;
        }
        next
    }
}

impl Drop for TrackedBody {
    fn drop(&mut self) {
        if !self.done
            && let (Some(inner), Some(back)) = (self.inner.take(), self.back.take())
        {
            let _ = back.send(inner);
        }
    }
}

/// Middleware that reads and drops what a handler left of the request body
/// (up to 256 KiB, for at most 1 s) before its response goes out. Without
/// it the connection closes under the response while the client is still
/// sending, and a client that writes its whole body before reading (a
/// proxy streaming requests, say) gets a reset instead of the answer.
/// [`Server::router`] applies it; layer it outside other middleware that
/// answers early too.
pub async fn drain_unread_body(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    if req.body().is_end_stream() {
        return next.run(req).await;
    }
    let (parts, body) = req.into_parts();
    let (back, mut returned) = oneshot::channel();
    let tracked = TrackedBody { inner: Some(body.into_data_stream()), done: false, back: Some(back) };
    let resp = next.run(axum::extract::Request::from_parts(parts, Body::from_stream(tracked))).await;
    if let Ok(mut rest) = returned.try_recv() {
        let drain = async {
            let mut n = 0;
            while let Some(Ok(c)) = rest.next().await {
                n += c.len();
                if n >= UNREAD_BODY_DRAIN {
                    return false;
                }
            }
            true
        };
        if !tokio::time::timeout(DRAIN_TIMEOUT, drain).await.unwrap_or(false) {
            log::debug!("pollmux: gave up draining an unread request body; the connection closes with it unread");
        }
    }
    resp
}

/// Whether a body of unknown length carries no bytes.
async fn body_is_empty(headers: &HeaderMap, body: Body) -> bool {
    if headers.get(header::CONTENT_LENGTH).is_some_and(|v| v == "0") {
        return true;
    }
    let mut data = body.into_data_stream();
    let read = async {
        while let Some(c) = data.next().await {
            match c {
                Ok(c) if c.is_empty() => continue,
                Ok(_) | Err(_) => return false,
            }
        }
        true
    };
    tokio::time::timeout(STREAM_READ_GRACE, read).await.unwrap_or(false)
}

async fn kicked(att: Option<&Attachment>) {
    match att {
        Some(a) => a.kicked().await,
        None => std::future::pending().await,
    }
}

/// Holds a poll or transport attached to its session; reports a poll that
/// never delivered its response.
struct PollGuard<A: Application> {
    server: Arc<ServerInner<A>>,
    session: SessionHandle,
    delivered: bool,
    websocket: bool,
}

impl<A: Application> PollGuard<A> {
    fn mark_delivered(&mut self) {
        self.delivered = true;
    }
}

impl<A: Application> Drop for PollGuard<A> {
    fn drop(&mut self) {
        {
            let mut st = self.session.state();
            st.poll_in_flight -= 1;
            st.last_active = Instant::now();
            if self.websocket {
                st.ws_attached = false;
            }
            if st.poll_in_flight == 0 {
                st.detached_at = Instant::now();
            }
        }
        if !self.delivered {
            self.server.app.on_poll_dropped(&self.session);
        }
    }
}

/// Releases a direction of a resumable session when its handler ends.
struct AttGuard {
    session: SessionHandle,
    att: Arc<Attachment>,
}

impl Drop for AttGuard {
    fn drop(&mut self) {
        self.session.0.att.detach(&self.att);
    }
}

fn attach(s: &SessionHandle, dir: Dir) -> Option<AttGuard> {
    s.0.att.attach(dir).map(|att| AttGuard { session: s.clone(), att })
}

struct StreamPoll<A: Application> {
    guard: PollGuard<A>,
    att: Option<AttGuard>,
    deadline: Instant,
    ended: bool,
}

enum WsEnd {
    SessionClosed,
    Failed(String),
}

impl<A: Application> Server<A> {
    pub fn new(config: ServerConfig, app: A) -> Result<Server<A>, String> {
        config.check()?;
        Ok(Server { inner: Arc::new(ServerInner { config, app, sessions: Mutex::new(HashMap::new()) }) })
    }

    pub fn config(&self) -> &ServerConfig {
        &self.inner.config
    }

    pub fn app(&self) -> &A {
        &self.inner.app
    }

    /// The pollmux routes under `prefix` (e.g. "/tunnel"; "" for none).
    pub fn router(&self, prefix: &str) -> Router {
        let p = prefix.trim_matches('/');
        let p = if p.is_empty() { String::new() } else { format!("/{p}") };
        let (c, pl, d, w, r) = (self.clone(), self.clone(), self.clone(), self.clone(), self.clone());
        Router::new()
            .route(
                &format!("{p}/connect"),
                post(move |headers: HeaderMap, body: Body| async move { c.connect(headers, body).await }),
            )
            .route(
                &format!("{p}/{{id}}/poll"),
                post(move |Path(id): Path<String>, headers: HeaderMap, body: Body| async move {
                    pl.poll(&id, headers, body).await
                }),
            )
            .route(
                &format!("{p}/{{id}}/ws"),
                get(
                    move |Path(id): Path<String>, ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>| async move {
                        w.websocket(&id, ws)
                    },
                ),
            )
            .route(
                &format!("{p}/{{id}}/resume"),
                post(move |Path(id): Path<String>, body: Body| async move { r.resume(&id, body).await }),
            )
            .route(&format!("{p}/{{id}}"), delete(move |Path(id): Path<String>| async move { d.delete(&id) }))
            .layer(axum::middleware::from_fn(drain_unread_body))
    }

    /// Runs the sweeper (§15.2) until the guard is dropped.
    pub fn spawn_sweeper(&self) -> SweeperGuard {
        let s = self.clone();
        let every = self.inner.config.sweep_interval;
        SweeperGuard(tokio::spawn(async move {
            let mut tick = tokio::time::interval_at(Instant::now() + every, every);
            loop {
                tick.tick().await;
                s.sweep();
            }
        }))
    }

    fn sessions_lock(&self) -> MutexGuard<'_, HashMap<String, SessionHandle>> {
        self.inner.sessions.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn get(&self, id: &str) -> Option<SessionHandle> {
        self.sessions_lock().get(id).cloned()
    }

    pub fn sessions(&self) -> Vec<SessionHandle> {
        self.sessions_lock().values().cloned().collect()
    }

    fn remove_and_close(&self, s: &SessionHandle, require_idle: bool) -> bool {
        {
            let mut map = self.sessions_lock();
            match map.get(&s.0.id) {
                Some(cur) if Arc::ptr_eq(&cur.0, &s.0) => {}
                _ => return false,
            }
            let mut st = s.state();
            if st.closed || (require_idle && (st.poll_in_flight != 0 || s.in_resume_grace(&st, Instant::now()))) {
                return false;
            }
            st.closed = true;
            st.closed_at = Some(Instant::now());
            drop(st);
            map.remove(&s.0.id);
        }
        s.finish_close();
        true
    }

    /// Removes and closes `s`, reporting `reason` to `on_disconnect`.
    /// Returns whether this call ended it.
    pub fn close_session(&self, s: &SessionHandle, reason: DisconnectReason) -> bool {
        if !self.remove_and_close(s, false) {
            return false;
        }
        self.inner.app.on_disconnect(s, reason);
        true
    }

    /// `close_session`, but only while nothing is attached and the session
    /// is not a detached resumable one still inside its grace.
    pub fn close_if_idle(&self, s: &SessionHandle, reason: DisconnectReason) -> bool {
        if !self.remove_and_close(s, true) {
            return false;
        }
        self.inner.app.on_disconnect(s, reason);
        true
    }

    /// Closes every session (reason `ServerClose`).
    pub fn close_all(&self) {
        for s in self.sessions() {
            self.close_session(&s, DisconnectReason::ServerClose);
        }
    }

    /// Evicts sessions with nothing attached and no request for
    /// session_timeout — or, for a resumable one, detached for longer than
    /// its grace — and the longest-detached resumable sessions beyond
    /// `max_detached_resumable` (§15.3). Sessions the application closed
    /// are forgotten silently session_timeout after closing.
    pub fn sweep(&self) {
        let now = Instant::now();
        let timeout = self.inner.config.session_timeout;
        let mut expired = Vec::new();
        let mut detached = Vec::new();
        let mut map = self.sessions_lock();
        map.retain(|_, s| {
            let mut st = s.state();
            if st.closed {
                return st.closed_at.is_none_or(|t| now.duration_since(t) <= timeout);
            }
            if st.poll_in_flight > 0 {
                return true;
            }
            let idle = if s.resumable() {
                let away = now.duration_since(st.detached_at);
                if away <= s.0.resume_grace {
                    if away > s.0.poll_gap {
                        detached.push((st.detached_at, s.clone()));
                    }
                    return true;
                }
                true
            } else {
                now.duration_since(st.last_active) > timeout
            };
            if idle {
                st.closed = true;
                st.closed_at = Some(now);
                expired.push(s.clone());
            }
            !idle
        });
        let cap = self.inner.config.max_detached_resumable;
        if cap > 0 && detached.len() > cap {
            detached.sort_by_key(|(at, _)| *at);
            for (_, s) in &detached[..detached.len() - cap] {
                let mut st = s.state();
                if !st.closed && st.poll_in_flight == 0 && now.duration_since(st.detached_at) > s.0.poll_gap {
                    st.closed = true;
                    st.closed_at = Some(now);
                    drop(st);
                    map.remove(&s.0.id);
                    expired.push(s.clone());
                }
            }
        }
        drop(map);
        for s in expired {
            s.finish_close();
            log::info!("pollmux: evicting idle session {}", s.0.id);
            self.inner.app.on_disconnect(&s, DisconnectReason::Evicted);
        }
    }

    fn begin_poll(&self, s: &SessionHandle) -> Option<PollGuard<A>> {
        let mut st = s.state();
        let now = Instant::now();
        if st.closed || s.resume_expired(&st, now) {
            return None;
        }
        st.poll_in_flight += 1;
        st.last_active = now;
        Some(PollGuard { server: self.inner.clone(), session: s.clone(), delivered: false, websocket: false })
    }

    async fn connect(&self, headers: HeaderMap, body: Body) -> Response {
        let req = match read_bounded(body, MAX_CONNECT_BODY).await {
            Ok(b) => match ConnectRequest::parse(&b) {
                Ok(r) => r,
                Err(e) => return error(400, e),
            },
            Err(_) => return error(400, "malformed connect request"),
        };
        if req.protocol_version != PROTOCOL_VERSION {
            return error(
                426,
                format!("unsupported protocol_version {}, this server speaks {PROTOCOL_VERSION}", req.protocol_version),
            );
        }
        let mut meta = req.meta.clone();
        match self.inner.app.authenticate(&headers, &req).await {
            Ok(m) => meta.extend(m),
            Err(e) => return error(e.status, e.message),
        }

        let cfg = &self.inner.config;
        let offers_stream = cfg.poll_mode == PollMode::Stream;
        let stream_down = offers_stream && req.prefer_stream_mode;
        let stream_up = offers_stream && req.prefer_stream_upload;
        let websocket = cfg.enable_websocket && req.prefer_websocket;
        // §6: WebSocket, both directions streamed, or the batch capability.
        let resumable =
            cfg.enable_resume && req.prefer_resume && (websocket || req.batch_resume || (stream_down && stream_up));
        let batch_resume = resumable && req.batch_resume;
        let id = session_id();
        let up = Arc::new(Pipe::default());
        let down = Arc::new(Pipe::default());
        if cfg.high_water_warn > 0 {
            up.watch_high_water(cfg.high_water_warn, format!("session {id} to_server"));
            down.watch_high_water(cfg.high_water_warn, format!("session {id} to_client"));
        }
        let mut poll_gap = Duration::ZERO;
        let rs = resumable.then(|| {
            let rs = Reliable::new(down.clone(), up.clone(), cfg.max_replay());
            if !websocket && !stream_up {
                // Every upload response carries the upstream ack.
                rs.disable_eager_ack();
                if !stream_down {
                    let ms = req.poll_interval_ms.clamp(0, cfg.resume_grace.as_millis() as i64) as u64;
                    poll_gap = Duration::from_millis(ms) + BATCH_POLL_GAP_ALLOWANCE;
                }
            }
            rs
        });
        let now = Instant::now();
        let handle = SessionHandle(Arc::new(SessionInner {
            id: id.clone(),
            meta: meta.clone(),
            stream_download: stream_down,
            stream_upload: stream_up,
            websocket,
            batch_resume,
            up,
            down,
            rs,
            att: Attachments::default(),
            resume_grace: cfg.resume_grace,
            poll_gap,
            state: Mutex::new(SessionState {
                closed: false,
                closed_at: None,
                poll_in_flight: 0,
                last_active: now,
                detached_at: now,
                ws_attached: false,
            }),
            closed_tx: watch::Sender::new(false),
        }));
        self.sessions_lock().insert(id.clone(), handle.clone());
        if let Err(e) = self.inner.app.on_connect(ServerSession::start(handle.clone())).await {
            log::error!("pollmux: on_connect rejected session {id}: {e}");
            self.sessions_lock().remove(&id);
            handle.mark_closed();
            return error(500, "failed to set up session");
        }
        log::info!("pollmux: session created {id} (resumable: {resumable})");

        let mut resp = Map::new();
        resp.insert("protocol_version".into(), json!(PROTOCOL_VERSION));
        resp.insert("session_id".into(), json!(id));
        resp.insert("limits".into(), cfg.limits(stream_down || stream_up || websocket, resumable));
        if !meta.is_empty() {
            resp.insert("meta".into(), json!(meta));
        }
        resp.insert("poll_mode".into(), json!(if stream_down { POLL_MODE_STREAM } else { POLL_MODE_BATCH }));
        if stream_up {
            resp.insert("upload_stream_mode".into(), json!(POLL_MODE_STREAM));
        }
        if websocket {
            resp.insert("transport".into(), json!(TRANSPORT_WEBSOCKET));
        }
        if resumable {
            resp.insert("resumable".into(), json!(true));
        }
        if batch_resume {
            resp.insert("batch_resume".into(), json!(true));
        }
        json_response(StatusCode::OK, &Value::Object(resp))
    }

    async fn poll(&self, id: &str, headers: HeaderMap, body: Body) -> Response {
        let Some(s) = self.get(id) else {
            return error(404, "session not found");
        };
        let Some(mut guard) = self.begin_poll(&s) else {
            return error(410, "session closed");
        };
        self.inner.app.on_poll(&s, &headers);
        let cfg = &self.inner.config;

        if header_is_true(&headers, HEADER_SEND_STREAM) {
            guard.mark_delivered();
            if s.rs().is_some() && (s.0.websocket || !s.0.stream_upload) {
                return error(400, "session did not negotiate streamed uploads");
            }
            return self.send_stream(&s, &headers, body).await;
        }
        if s.rs().is_some() {
            let send = header_is_true(&headers, HEADER_SEND_ONLY);
            let receive = header_is_true(&headers, HEADER_RECEIVE_ONLY);
            if s.0.websocket || send == receive {
                guard.mark_delivered();
                return error(400, "resumable HTTP session requires exactly one direction");
            }
            if receive && s.0.stream_download {
                return self.stream_poll(guard);
            }
            if s.0.batch_resume && (!send || !s.0.stream_upload) {
                let resp = self.batch_resumable(&s, &headers, body, send).await;
                guard.mark_delivered();
                return resp;
            }
            guard.mark_delivered();
            return error(400, "session did not negotiate this batch direction");
        }
        match read_bounded(body, cfg.max_send_bytes).await {
            Ok(data) => {
                s.0.up.write(&data);
            }
            Err(ReadError::TooLarge) => {
                log::error!(
                    "pollmux: closing session {id}: request body exceeded max_send_bytes={}",
                    cfg.max_send_bytes
                );
                guard.mark_delivered();
                self.close_session(&s, DisconnectReason::ProtocolViolation);
                return error(413, format!("request body exceeds max_send_bytes={}", cfg.max_send_bytes));
            }
            Err(ReadError::Body) => {
                guard.mark_delivered();
                return error(400, "failed to read request body");
            }
        }
        if header_is_true(&headers, HEADER_SEND_ONLY) {
            guard.mark_delivered();
            return StatusCode::OK.into_response();
        }
        if s.0.stream_download {
            return self.stream_poll(guard);
        }
        let got = s.0.down.read_available(cfg.poll_buffer_bytes, cfg.poll_timeout, cfg.coalesce_window).await;
        guard.mark_delivered();
        match got {
            Some(d) if !d.is_empty() => {
                (StatusCode::OK, [(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"))], d)
                    .into_response()
            }
            Some(_) => StatusCode::NO_CONTENT.into_response(),
            None => error(410, "session closed"),
        }
    }

    fn stream_poll(&self, mut guard: PollGuard<A>) -> Response {
        let cfg = self.inner.config.clone();
        let s = guard.session.clone();
        let att = if s.rs().is_some() {
            let Some(att) = attach(&s, Dir::Down) else {
                guard.mark_delivered();
                return error(503, "a resume is in progress, retry");
            };
            if let Some(rs) = s.rs() {
                rs.reset_ack();
            }
            Some(att)
        } else {
            None
        };
        let state = StreamPoll { guard, att, deadline: Instant::now() + cfg.stream_max_duration, ended: false };
        let frames = futures_util::stream::unfold(state, move |mut st| {
            let cfg = cfg.clone();
            async move {
                if st.ended {
                    st.guard.mark_delivered();
                    return None;
                }
                let s = st.guard.session.clone();
                let mut out = match (s.rs(), st.att.as_ref()) {
                    (Some(rs), Some(att)) => loop {
                        let next = rs
                            .next_out(
                                cfg.poll_buffer_bytes,
                                cfg.heartbeat_interval,
                                cfg.coalesce_window,
                                Some(&att.att),
                            )
                            .await;
                        let mut out = Vec::new();
                        let interrupted = match next {
                            Next::Closed => {
                                st.ended = true;
                                break encode_frame(&Frame::new(FRAME_GONE, Vec::new()));
                            }
                            Next::Kicked => {
                                st.guard.mark_delivered();
                                return None;
                            }
                            Next::Interrupted => true,
                            Next::Timeout | Next::Data(..) => false,
                        };
                        if let Some(_g) = att.att.enter()
                            && let Some(ack) = rs.take_ack()
                        {
                            out.extend(encode_frame(&Frame::ack(ack)));
                        }
                        match next {
                            Next::Data(off, d) => out.extend(encode_frame(&Frame::seq_data(off, d))),
                            _ if !interrupted => out.extend(encode_frame(&Frame::new(FRAME_HEARTBEAT, Vec::new()))),
                            _ => {}
                        }
                        if !out.is_empty() {
                            break out;
                        }
                    },
                    _ => {
                        let down = &s.0.down;
                        match down
                            .read_available(cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window)
                            .await
                        {
                            None => {
                                st.ended = true;
                                encode_frame(&Frame::new(FRAME_GONE, Vec::new()))
                            }
                            Some(d) if d.is_empty() => encode_frame(&Frame::new(FRAME_HEARTBEAT, Vec::new())),
                            Some(d) => encode_frame(&Frame::new(FRAME_DATA, d)),
                        }
                    }
                };
                if !st.ended && Instant::now() > st.deadline {
                    out.extend(encode_frame(&Frame::new(FRAME_END, Vec::new())));
                    st.ended = true;
                }
                Some((Ok::<_, Infallible>(Bytes::from(out)), st))
            }
        });
        (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream")),
                (HeaderName::from_static("x-accel-buffering"), HeaderValue::from_static("no")),
            ],
            Body::from_stream(frames),
        )
            .into_response()
    }

    async fn send_stream(&self, s: &SessionHandle, headers: &HeaderMap, body: Body) -> Response {
        let cfg = &self.inner.config;
        let probe = header_is_true(headers, HEADER_SEND_STREAM_PROBE);
        let rs = if probe { None } else { s.rs() };
        let att = match rs {
            Some(_) => match attach(s, Dir::Up) {
                Some(a) => Some(a),
                None => return error(503, "a resume is in progress, retry"),
            },
            None => None,
        };
        let att = att.as_ref().map(|a| &*a.att);
        let mut dec = FrameDecoder::new(cfg.max_send_bytes as u64);
        let idle = cfg.heartbeat_interval + STREAM_READ_GRACE;
        let mut data = body.into_data_stream();
        loop {
            let next = tokio::select! {
                n = tokio::time::timeout(idle, data.next()) => n,
                _ = kicked(att) => return error(503, "displaced by a newer transport"),
            };
            let chunk = match next {
                Err(_) => {
                    log::debug!("pollmux: send stream for {} went idle", s.0.id);
                    return error(408, "send stream idle");
                }
                Ok(None) if dec.at_boundary() => return StatusCode::OK.into_response(),
                Ok(None) => return error(400, "send stream ended mid-frame"),
                Ok(Some(Err(_))) => return error(400, "send stream failed"),
                Ok(Some(Ok(c))) => c,
            };
            let frames = match dec.feed(&chunk) {
                Ok(f) => f,
                Err(e) => return error(400, format!("undecodable frame: {e}")),
            };
            for f in frames {
                match f.kind {
                    FRAME_DATA => {
                        if f.data.is_empty() || probe {
                            continue;
                        }
                        if let Some(rs) = rs {
                            rs.mark_broken();
                            return error(400, "resumable session requires seq-data frames");
                        }
                        if !s.0.up.write(&f.data) {
                            return error(410, "session closed");
                        }
                    }
                    FRAME_SEQ_DATA | FRAME_ACK => {
                        let (Some(rs), Some(att)) = (rs, att) else {
                            return error(400, "seq-data and ack frames require a resumable session");
                        };
                        let Some(_g) = att.enter() else {
                            return error(503, "displaced by a newer transport");
                        };
                        let off = f.offset.unwrap_or(0);
                        let r = if f.kind == FRAME_ACK { rs.ack(off) } else { rs.recv_in(off, &f.data) };
                        match r {
                            Ok(()) => {}
                            Err(RelError::Closed) => return error(410, "session closed"),
                            Err(e) => {
                                log::warn!("pollmux: send stream of {} rejected, no longer resumable: {e}", s.0.id);
                                return error(400, e.to_string());
                            }
                        }
                    }
                    FRAME_HEARTBEAT => {}
                    FRAME_END => {
                        drain(data).await;
                        return StatusCode::OK.into_response();
                    }
                    other => return error(400, format!("unexpected frame type {other:#x} on send-stream")),
                }
            }
        }
    }

    /// A numbered batch request (§14.7): one direction, offsets in headers.
    async fn batch_resumable(&self, s: &SessionHandle, headers: &HeaderMap, body: Body, send: bool) -> Response {
        let cfg = &self.inner.config;
        let Some(rs) = s.rs() else {
            return error(400, "session is not resumable");
        };
        let ack = match batch_offset(headers, HEADER_RECV_OFFSET) {
            Ok(n) => n,
            Err(e) => return error(400, e),
        };
        let mut off = 0;
        let mut body = Some(body);
        if send {
            off = match batch_offset(headers, HEADER_SEND_OFFSET) {
                Ok(n) => n,
                Err(e) => return error(400, e),
            };
        } else if let Some(b) = body.take()
            && !body_is_empty(headers, b).await
        {
            return error(400, "receive-only batch must have an empty body");
        }
        let Some(att) = attach(s, if send { Dir::Up } else { Dir::Down }) else {
            return error(503, "a resume is in progress, retry");
        };
        let att = &*att.att;
        let mut data = Vec::new();
        if let Some(b) = body {
            data = tokio::select! {
                r = read_bounded(b, cfg.max_send_bytes) => match r {
                    Ok(d) => d,
                    Err(ReadError::TooLarge) => {
                        self.close_session(s, DisconnectReason::ProtocolViolation);
                        return error(413, "batch body exceeds max_send_bytes");
                    }
                    Err(ReadError::Body) => return error(400, "failed to read batch body"),
                },
                _ = att.kicked() => return error(503, "displaced by a newer transport"),
            };
        }
        {
            let Some(_g) = att.enter() else {
                return error(503, "displaced by a newer transport");
            };
            if let Err(e) = rs.ack(ack) {
                return error(400, e.to_string());
            }
            if send {
                return match rs.recv_in(off, &data) {
                    Ok(()) => (
                        StatusCode::OK,
                        [
                            (HeaderName::from_static("x-recv-offset"), offset_value(rs.recv_offset())),
                            (header::CONTENT_LENGTH, HeaderValue::from_static("0")),
                        ],
                    )
                        .into_response(),
                    Err(RelError::Closed) => error(410, "session closed"),
                    Err(e) => error(400, e.to_string()),
                };
            }
            // A batch client polls serially: anything past its ack went out
            // in a response it never got.
            rs.rewind_to_acked();
        }
        let next = rs.next_out(cfg.poll_buffer_bytes, cfg.poll_timeout, cfg.coalesce_window, Some(att)).await;
        let recv = (HeaderName::from_static("x-recv-offset"), offset_value(rs.recv_offset()));
        match next {
            Next::Closed => error(410, "session closed"),
            Next::Kicked => error(503, "displaced by a newer transport"),
            Next::Timeout | Next::Interrupted => (StatusCode::NO_CONTENT, [recv]).into_response(),
            Next::Data(off, d) => (
                StatusCode::OK,
                [
                    recv,
                    (HeaderName::from_static("x-send-offset"), offset_value(off)),
                    (header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream")),
                    (header::CONTENT_LENGTH, HeaderValue::from(d.len())),
                ],
                d,
            )
                .into_response(),
        }
    }

    /// `GET {prefix}/{id}/ws` (§13).
    fn websocket(&self, id: &str, ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>) -> Response {
        let Some(s) = self.get(id) else {
            return error(404, "session not found");
        };
        if !s.0.websocket {
            return error(400, "session was not negotiated for websocket transport");
        }
        let att = match s.rs() {
            Some(_) => match attach(&s, Dir::Both) {
                Some(a) => Some(a),
                None => return error(503, "a resume is in progress, retry"),
            },
            None => None,
        };
        let guard = {
            let mut st = s.state();
            let now = Instant::now();
            if st.closed || s.resume_expired(&st, now) {
                return error(410, "session closed");
            }
            if att.is_none() && st.ws_attached {
                return error(409, "session already has a websocket attached");
            }
            st.ws_attached = true;
            st.poll_in_flight += 1;
            st.last_active = now;
            PollGuard { server: self.inner.clone(), session: s.clone(), delivered: true, websocket: att.is_none() }
        };
        let ws = match ws {
            Ok(ws) => ws,
            Err(rej) => return rej.into_response(),
        };
        let cfg = self.inner.config.clone();
        ws.max_message_size(cfg.max_send_bytes + 1 + OFFSET_LEN)
            .on_upgrade(move |socket| async move {
                let _guard = guard;
                run_websocket(socket, s, att, cfg).await;
            })
            .into_response()
    }

    /// `POST {prefix}/{id}/resume` (§14.5).
    async fn resume(&self, id: &str, body: Body) -> Response {
        let Some(s) = self.get(id) else {
            return error(404, "session not found");
        };
        let (version, recv) = match read_bounded(body, MAX_CONNECT_BODY).await {
            Ok(b) => match parse_resume(&b) {
                Ok(r) => r,
                Err(e) => return error(400, e),
            },
            Err(_) => return error(400, "malformed resume request"),
        };
        if version != PROTOCOL_VERSION {
            return error(
                426,
                format!("unsupported protocol_version {version}, this server speaks {PROTOCOL_VERSION}"),
            );
        }
        let Some(rs) = s.rs() else {
            return error(409, "session was not negotiated as resumable");
        };
        let Some(mut guard) = self.begin_poll(&s) else {
            return error(410, "session closed");
        };
        guard.mark_delivered();
        if rs.is_broken() {
            return error(409, "session is no longer resumable");
        }
        if !s.0.att.begin_resume() {
            return error(503, "another resume is in progress");
        }
        let resumed = rs.resume_out(recv);
        if !resumed {
            log::warn!("pollmux: refusing to resume {id} from offset {recv}, outside the replayable range");
            rs.mark_broken();
        }
        let up = rs.recv_offset();
        s.0.att.end_resume();
        if !resumed {
            return error(409, "recv_offset is outside the replayable range");
        }
        log::info!("pollmux: session resumed {id} (client recv_offset {recv}, server recv_offset {up})");
        json_response(StatusCode::OK, &json!({ "resumed": true, "recv_offset": up }))
    }

    fn delete(&self, id: &str) -> Response {
        let Some(s) = self.get(id) else {
            return error(404, "session not found");
        };
        if !self.close_session(&s, DisconnectReason::ClientDelete) {
            self.sessions_lock().remove(id);
        }
        log::info!("pollmux: session deleted {id}");
        StatusCode::OK.into_response()
    }
}

async fn run_websocket(socket: WebSocket, s: SessionHandle, att: Option<AttGuard>, cfg: ServerConfig) {
    let att = att.as_ref().map(|a| &*a.att);
    if let (Some(rs), Some(a)) = (s.rs(), att) {
        if a.is_kicked() {
            return;
        }
        rs.reset_ack();
    }
    let idle = cfg.heartbeat_interval + STREAM_READ_GRACE;
    let (mut tx, mut rx) = socket.split();
    let read = async {
        loop {
            let msg = match tokio::time::timeout(idle, rx.next()).await {
                Err(_) => return format!("no message for {idle:?}"),
                Ok(None) => return "connection closed".to_string(),
                Ok(Some(Err(e))) => return e.to_string(),
                Ok(Some(Ok(m))) => m,
            };
            let bin = match msg {
                Message::Binary(b) => b,
                Message::Close(_) => return "peer closed".to_string(),
                _ => continue,
            };
            let f = match decode_ws_message(&bin) {
                Ok(f) => f,
                Err(e) => return e.to_string(),
            };
            match (f.kind, s.rs(), att) {
                (FRAME_HEARTBEAT, _, _) => {}
                (FRAME_DATA, Some(rs), _) => {
                    rs.mark_broken();
                    return "unnumbered data frame on a resumable session".to_string();
                }
                (FRAME_DATA, None, _) => {
                    if !f.data.is_empty() && !s.0.up.write(&f.data) {
                        return "session closed".to_string();
                    }
                }
                (FRAME_SEQ_DATA | FRAME_ACK, Some(rs), Some(a)) => {
                    let Some(_g) = a.enter() else {
                        return "displaced".to_string();
                    };
                    let off = f.offset.unwrap_or(0);
                    let r = if f.kind == FRAME_ACK { rs.ack(off) } else { rs.recv_in(off, &f.data) };
                    if let Err(e) = r {
                        return e.to_string();
                    }
                }
                (k, _, _) => return format!("unexpected websocket frame type {k:#x}"),
            }
        }
    };
    let write = async {
        let send = |f: Frame| Message::Binary(encode_ws_message(&f).unwrap_or_default().into());
        loop {
            let mut msgs = Vec::new();
            match (s.rs(), att) {
                (Some(rs), Some(a)) => {
                    let next =
                        rs.next_out(cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window, Some(a)).await;
                    let interrupted = match next {
                        Next::Closed => return WsEnd::SessionClosed,
                        Next::Kicked => return WsEnd::Failed("displaced".into()),
                        Next::Interrupted => true,
                        _ => false,
                    };
                    if let Some(_g) = a.enter()
                        && let Some(ack) = rs.take_ack()
                    {
                        msgs.push(send(Frame::ack(ack)));
                    }
                    match next {
                        Next::Data(off, d) => msgs.push(send(Frame::seq_data(off, d))),
                        _ if !interrupted => msgs.push(send(Frame::new(FRAME_HEARTBEAT, Vec::new()))),
                        _ => {}
                    }
                }
                _ => match s
                    .0
                    .down
                    .read_available(cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window)
                    .await
                {
                    None => return WsEnd::SessionClosed,
                    Some(d) if d.is_empty() => msgs.push(send(Frame::new(FRAME_HEARTBEAT, Vec::new()))),
                    Some(d) => msgs.push(send(Frame::new(FRAME_DATA, d))),
                },
            }
            for m in msgs {
                match tokio::time::timeout(idle, tx.send(m)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => return WsEnd::Failed(e.to_string()),
                    Err(_) => return WsEnd::Failed("write timed out".into()),
                }
            }
        }
    };
    let end = tokio::select! {
        e = read => WsEnd::Failed(e),
        e = write => e,
        _ = kicked(att) => WsEnd::Failed("displaced".into()),
    };
    match end {
        WsEnd::SessionClosed => {
            let close = CloseFrame { code: close_code::NORMAL, reason: "session closed".into() };
            let _ = tokio::time::timeout(Duration::from_secs(1), tx.send(Message::Close(Some(close)))).await;
        }
        WsEnd::Failed(e) => log::debug!("pollmux: websocket attachment of {} ended: {e}", s.0.id),
    }
}

fn session_id() -> String {
    let mut b = [0u8; 16];
    getrandom::fill(&mut b).expect("pollmux: no randomness for a session id");
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_offsets() {
        let mut h = HeaderMap::new();
        assert!(batch_offset(&h, HEADER_RECV_OFFSET).is_err());
        h.insert(HEADER_RECV_OFFSET, HeaderValue::from_static("42"));
        assert_eq!(batch_offset(&h, HEADER_RECV_OFFSET), Ok(42));
        for bad in ["+1", "-1", "", "1.0", "18446744073709551616", " 1"] {
            h.insert(HEADER_RECV_OFFSET, HeaderValue::from_str(bad).unwrap());
            assert!(batch_offset(&h, HEADER_RECV_OFFSET).is_err(), "{bad:?}");
        }
        h.insert(HEADER_RECV_OFFSET, HeaderValue::from_static("1"));
        h.append(HEADER_RECV_OFFSET, HeaderValue::from_static("1"));
        assert!(batch_offset(&h, HEADER_RECV_OFFSET).is_err());
    }

    #[test]
    fn resume_bodies() {
        assert_eq!(parse_resume(b""), Ok((0, 0)));
        assert_eq!(parse_resume(br#"{"protocol_version":1,"recv_offset":7}"#), Ok((1, 7)));
        assert!(parse_resume(b"{").is_err());
        assert!(parse_resume(br#"{"protocol_version":1,"recv_offset":-1}"#).is_err());
        assert!(parse_resume(br#"{"protocol_version":1,"recv_offset":1.5}"#).is_err());
    }
}
