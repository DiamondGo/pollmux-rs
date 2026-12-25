//! pollmux server on axum (conformance levels L0–L2, non-resumable).
//!
//! Serves batch polls (§9), streamed download (§11) and streamed upload with
//! its probe (§12): one switch, [`PollMode::Stream`], offers both streamed
//! directions, as the reference does. WebSocket and resumable sessions are
//! not offered, which every client copes with (§18).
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
//! let config = ServerConfig { poll_mode: PollMode::Stream, ..ServerConfig::default() };
//! let server = Server::new(config, Echo)?;
//! let _sweeper = server.spawn_sweeper();
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
//! axum::serve(listener, server.router("/tunnel")).await?;
//! # Ok(())
//! # }
//! ```

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::Path;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, post};
use futures_util::StreamExt;
use serde_json::{Map, Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::protocol::{
    FRAME_DATA, FRAME_END, FRAME_GONE, FRAME_HEARTBEAT, Frame, FrameDecoder, HEADER_SEND_ONLY, HEADER_SEND_STREAM,
    HEADER_SEND_STREAM_PROBE, POLL_MODE_BATCH, POLL_MODE_STREAM, PROTOCOL_VERSION, encode_frame,
};

pub const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_SESSION_TIMEOUT: Duration = Duration::from_secs(60);
pub const DEFAULT_SWEEP_INTERVAL: Duration = Duration::from_secs(5);
pub const DEFAULT_POLL_BUFFER_BYTES: usize = 256 << 10;
pub const DEFAULT_MAX_SEND_BYTES: usize = 1 << 20;
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
pub const DEFAULT_STREAM_MAX_DURATION: Duration = Duration::from_secs(45);
pub const DEFAULT_COALESCE_WINDOW: Duration = Duration::from_millis(2);
const STREAM_READ_GRACE: Duration = Duration::from_secs(10);
const DRAIN_LIMIT: usize = 64 << 10;
const DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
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
        Ok(())
    }

    fn limits(&self, streamed: bool) -> Value {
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
        lim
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

impl ConnectRequest {
    /// An empty body is an empty request; unknown fields are ignored; known
    /// fields must have their types. Only the first JSON value counts.
    pub fn parse(body: &[u8]) -> Result<ConnectRequest, String> {
        let first = serde_json::Deserializer::from_slice(body).into_iter::<Value>().next();
        let v = match first {
            None | Some(Ok(Value::Null)) => return Ok(ConnectRequest::default()),
            Some(Err(e)) => return Err(format!("malformed connect request: {e}")),
            Some(Ok(v)) => v,
        };
        let Value::Object(obj) = v else {
            return Err("malformed connect request: not a JSON object".into());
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

/// An unbounded byte queue with BufferedPipe.ReadAvailable's semantics. Every
/// read takes its bytes synchronously after its last await, so dropping a
/// read in progress loses nothing.
#[derive(Default)]
struct Pipe {
    state: Mutex<PipeState>,
    notify: Notify,
}

#[derive(Default)]
struct PipeState {
    buf: VecDeque<u8>,
    closed: bool,
}

impl Pipe {
    fn lock(&self) -> MutexGuard<'_, PipeState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self, data: &[u8]) -> bool {
        let mut s = self.lock();
        if s.closed {
            return false;
        }
        s.buf.extend(data);
        drop(s);
        self.notify.notify_waiters();
        true
    }

    fn close(&self) {
        self.lock().closed = true;
        self.notify.notify_waiters();
    }

    fn take(&self, n: usize) -> Vec<u8> {
        let mut s = self.lock();
        let n = n.min(s.buf.len());
        s.buf.drain(..n).collect()
    }

    async fn wait_until(&self, deadline: Option<Instant>, ready: impl Fn(&PipeState) -> bool) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if ready(&self.lock()) {
                return;
            }
            match deadline {
                None => notified.await,
                Some(d) => {
                    if tokio::time::timeout_at(d, notified).await.is_err() {
                        return;
                    }
                }
            }
        }
    }

    /// Up to n bytes; empty once closed and drained.
    async fn read(&self, n: usize) -> Vec<u8> {
        self.wait_until(None, |s| !s.buf.is_empty() || s.closed).await;
        self.take(n)
    }

    /// Up to n bytes: `None` once closed and drained, empty after `timeout`.
    /// Waits up to `timeout` for the first byte, then up to `coalesce` for
    /// more unless n bytes are already there.
    async fn read_available(&self, n: usize, timeout: Duration, coalesce: Duration) -> Option<Vec<u8>> {
        self.wait_until(Some(Instant::now() + timeout), |s| !s.buf.is_empty() || s.closed).await;
        {
            let s = self.lock();
            if s.buf.is_empty() {
                return if s.closed { None } else { Some(Vec::new()) };
            }
        }
        self.wait_until(Some(Instant::now() + coalesce), |s| s.buf.len() >= n || s.closed).await;
        Some(self.take(n))
    }
}

struct SessionState {
    closed: bool,
    poll_in_flight: u32,
    last_active: Instant,
}

struct SessionInner {
    id: String,
    meta: BTreeMap<String, String>,
    stream_download: bool,
    stream_upload: bool,
    up: Pipe,
    down: Pipe,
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

    /// How many polls are attached now.
    pub fn poll_in_flight(&self) -> u32 {
        self.state().poll_in_flight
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

    fn mark_closed(&self) -> bool {
        {
            let mut st = self.state();
            if st.closed {
                return false;
            }
            st.closed = true;
        }
        self.0.up.close();
        self.0.down.close();
        self.0.closed_tx.send_replace(true);
        true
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

/// Holds a poll attached to its session; reports a poll that never
/// delivered its response.
struct PollGuard<A: Application> {
    server: Arc<ServerInner<A>>,
    session: SessionHandle,
    delivered: bool,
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
        }
        if !self.delivered {
            self.server.app.on_poll_dropped(&self.session);
        }
    }
}

struct StreamPoll<A: Application> {
    guard: PollGuard<A>,
    deadline: Instant,
    ended: bool,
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
        let (c, pl, d) = (self.clone(), self.clone(), self.clone());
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
            .route(&format!("{p}/{{id}}"), delete(move |Path(id): Path<String>| async move { d.delete(&id) }))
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

    /// Removes and closes `s`, reporting `reason` to `on_disconnect`.
    /// Returns whether this call ended it.
    pub fn close_session(&self, s: &SessionHandle, reason: DisconnectReason) -> bool {
        {
            let mut map = self.sessions_lock();
            match map.get(&s.0.id) {
                Some(cur) if Arc::ptr_eq(&cur.0, &s.0) => {
                    map.remove(&s.0.id);
                }
                _ => return false,
            }
        }
        if !s.mark_closed() {
            return false;
        }
        self.inner.app.on_disconnect(s, reason);
        true
    }

    /// `close_session`, but only while no poll is attached.
    pub fn close_if_idle(&self, s: &SessionHandle, reason: DisconnectReason) -> bool {
        if s.poll_in_flight() > 0 {
            return false;
        }
        self.close_session(s, reason)
    }

    /// Closes every session (reason `ServerClose`).
    pub fn close_all(&self) {
        for s in self.sessions() {
            self.close_session(&s, DisconnectReason::ServerClose);
        }
    }

    /// Evicts sessions with nothing attached and no request for
    /// session_timeout. Sessions the application closed are forgotten the
    /// same way, silently.
    pub fn sweep(&self) {
        let now = Instant::now();
        let timeout = self.inner.config.session_timeout;
        let mut expired = Vec::new();
        self.sessions_lock().retain(|_, s| {
            let st = s.state();
            let keep = st.poll_in_flight > 0 || now.duration_since(st.last_active) <= timeout;
            drop(st);
            if !keep {
                expired.push(s.clone());
            }
            keep
        });
        for s in expired {
            if s.mark_closed() {
                log::info!("pollmux: evicting idle session {}", s.0.id);
                self.inner.app.on_disconnect(&s, DisconnectReason::Evicted);
            }
        }
    }

    fn begin_poll(&self, s: &SessionHandle) -> Option<PollGuard<A>> {
        let mut st = s.state();
        if st.closed {
            return None;
        }
        st.poll_in_flight += 1;
        st.last_active = Instant::now();
        Some(PollGuard { server: self.inner.clone(), session: s.clone(), delivered: false })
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
        let id = session_id();
        let handle = SessionHandle(Arc::new(SessionInner {
            id: id.clone(),
            meta: meta.clone(),
            stream_download: stream_down,
            stream_upload: stream_up,
            up: Pipe::default(),
            down: Pipe::default(),
            state: Mutex::new(SessionState { closed: false, poll_in_flight: 0, last_active: Instant::now() }),
            closed_tx: watch::Sender::new(false),
        }));
        self.sessions_lock().insert(id.clone(), handle.clone());
        if let Err(e) = self.inner.app.on_connect(ServerSession::start(handle.clone())).await {
            log::error!("pollmux: on_connect rejected session {id}: {e}");
            self.sessions_lock().remove(&id);
            handle.mark_closed();
            return error(500, "failed to set up session");
        }
        log::info!("pollmux: session created {id}");

        let mut resp = Map::new();
        resp.insert("protocol_version".into(), json!(PROTOCOL_VERSION));
        resp.insert("session_id".into(), json!(id));
        resp.insert("limits".into(), cfg.limits(stream_down || stream_up));
        if !meta.is_empty() {
            resp.insert("meta".into(), json!(meta));
        }
        resp.insert("poll_mode".into(), json!(if stream_down { POLL_MODE_STREAM } else { POLL_MODE_BATCH }));
        if stream_up {
            resp.insert("upload_stream_mode".into(), json!(POLL_MODE_STREAM));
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
            let resp = self.send_stream(&s, &headers, body).await;
            guard.delivered = true;
            return resp;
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
                guard.delivered = true;
                self.close_session(&s, DisconnectReason::ProtocolViolation);
                return error(413, format!("request body exceeds max_send_bytes={}", cfg.max_send_bytes));
            }
            Err(ReadError::Body) => {
                guard.delivered = true;
                return error(400, "failed to read request body");
            }
        }
        if header_is_true(&headers, HEADER_SEND_ONLY) {
            guard.delivered = true;
            return StatusCode::OK.into_response();
        }
        if s.0.stream_download {
            return self.stream_poll(guard);
        }
        let got = s.0.down.read_available(cfg.poll_buffer_bytes, cfg.poll_timeout, cfg.coalesce_window).await;
        guard.delivered = true;
        match got {
            Some(d) if !d.is_empty() => {
                (StatusCode::OK, [(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"))], d)
                    .into_response()
            }
            Some(_) => StatusCode::NO_CONTENT.into_response(),
            None => error(410, "session closed"),
        }
    }

    fn stream_poll(&self, guard: PollGuard<A>) -> Response {
        let cfg = self.inner.config.clone();
        let state = StreamPoll { guard, deadline: Instant::now() + cfg.stream_max_duration, ended: false };
        let frames = futures_util::stream::unfold(state, move |mut st| {
            let cfg = cfg.clone();
            async move {
                if st.ended {
                    st.guard.mark_delivered();
                    return None;
                }
                let down = &st.guard.session.0.down;
                let got = down.read_available(cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window).await;
                let mut out = match got {
                    None => {
                        st.ended = true;
                        encode_frame(&Frame::new(FRAME_GONE, Vec::new()))
                    }
                    Some(d) if d.is_empty() => encode_frame(&Frame::new(FRAME_HEARTBEAT, Vec::new())),
                    Some(d) => encode_frame(&Frame::new(FRAME_DATA, d)),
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
                (header::HeaderName::from_static("x-accel-buffering"), HeaderValue::from_static("no")),
            ],
            Body::from_stream(frames),
        )
            .into_response()
    }

    async fn send_stream(&self, s: &SessionHandle, headers: &HeaderMap, body: Body) -> Response {
        let cfg = &self.inner.config;
        let probe = header_is_true(headers, HEADER_SEND_STREAM_PROBE);
        let mut dec = FrameDecoder::new(cfg.max_send_bytes as u64);
        let idle = cfg.heartbeat_interval + STREAM_READ_GRACE;
        let mut data = body.into_data_stream();
        loop {
            let chunk = match tokio::time::timeout(idle, data.next()).await {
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
                        if !f.data.is_empty() && !probe && !s.0.up.write(&f.data) {
                            return error(410, "session closed");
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

fn session_id() -> String {
    let mut b = [0u8; 16];
    getrandom::fill(&mut b).expect("pollmux: no randomness for a session id");
    b.iter().map(|x| format!("{x:02x}")).collect()
}
