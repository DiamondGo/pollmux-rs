//! pollmux client: a reliable byte stream over HTTP (conformance levels L0, L1).
//!
//! Batch upload and download (§9) are always available; streamed download
//! (§11) is used when [`Connector::prefer_stream`] is set and the server
//! offers it. Everything else the server might offer is declined by not
//! asking for it, which every server supports (§18).

use std::collections::BTreeMap;
use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use reqwest::StatusCode;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf, ReadHalf, WriteHalf};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::Error;
use crate::protocol::{
    ConnectResponse, FRAME_DATA, FRAME_END, FRAME_GONE, FRAME_HEARTBEAT, FrameDecoder, HEADER_LOCAL_HEALTH,
    HEADER_RECEIVE_ONLY, HEADER_SEND_ONLY, Limits, PROTOCOL_VERSION,
};

pub const DEFAULT_PATH_PREFIX: &str = "/tunnel";
pub const DEFAULT_COALESCE_WINDOW: Duration = Duration::from_millis(2);
pub const DEFAULT_POLL_GRACE: Duration = Duration::from_secs(10);
pub const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(15);
pub const DEFAULT_DIAL_TIMEOUT: Duration = Duration::from_secs(10);
pub const DEFAULT_DELETE_TIMEOUT: Duration = Duration::from_secs(5);
pub const STREAM_IDLE_GRACE: Duration = Duration::from_secs(10);

const PIPE_BYTES: usize = 256 << 10;
const MAX_UPLOAD_BUFFER: u64 = 4 << 20;

type HealthFn = Arc<dyn Fn() -> bool + Send + Sync>;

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
    poll_interval: Duration,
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
            poll_interval: Duration::ZERO,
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

    /// Pause between batch download polls that returned no data.
    pub fn poll_interval(mut self, d: Duration) -> Self {
        self.poll_interval = d;
        self
    }

    /// How long to wait for more bytes before sending an upload (§9.2).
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

    pub async fn connect(&self) -> Result<Conn, Error> {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(DEFAULT_DIAL_TIMEOUT)
            .tls_danger_accept_invalid_certs(self.accept_invalid_certs)
            .build()?;
        let mut body = json!({"protocol_version": PROTOCOL_VERSION, "meta": self.meta});
        if self.prefer_stream {
            body["prefer_stream_mode"] = Value::Bool(true);
        }
        let resp = http
            .post(self.url("/connect"))
            .headers(self.headers())
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_string())
            .timeout(DEFAULT_SEND_TIMEOUT)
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
        let cr = ConnectResponse::from_json(&v)?;
        if let Err(e) = self.check(&cr) {
            delete(&http, &self.url(&format!("/{}", cr.session_id)), self.headers()).await;
            return Err(e);
        }
        Ok(Conn::start(self.clone(), http, cr))
    }

    fn check(&self, cr: &ConnectResponse) -> Result<(), Error> {
        cr.validate()?;
        let lim = &cr.limits;
        if Duration::from_millis(lim.poll_timeout_ms) + self.poll_interval
            >= Duration::from_millis(lim.session_timeout_ms)
        {
            return Err(Error::Protocol("poll_timeout + poll_interval must stay below session_timeout".into()));
        }
        Ok(())
    }
}

async fn delete(http: &reqwest::Client, url: &str, headers: HeaderMap) {
    let _ = http.delete(url).headers(headers).timeout(DEFAULT_DELETE_TIMEOUT).send().await;
}

/// How a session ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// This side closed it (or dropped the [`Conn`]).
    Closed,
    /// For any other reason: the server closed it, or the HTTP transport
    /// failed. Callers that reconnect should back off (§19).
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
    response: ConnectResponse,
    poll_url: String,
    delete_url: String,
    max_send: u64,
    ended: watch::Sender<Option<Ended>>,
    closing: AtomicBool,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Shared {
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
    fn start(connector: Connector, http: reqwest::Client, response: ConnectResponse) -> Conn {
        let mut max_send = response.limits.max_send_bytes.min(MAX_UPLOAD_BUFFER);
        if connector.max_send_chunk > 0 {
            max_send = max_send.min(connector.max_send_chunk);
        }
        let shared = Arc::new(Shared {
            poll_url: connector.url(&format!("/{}/poll", response.session_id)),
            delete_url: connector.url(&format!("/{}", response.session_id)),
            connector,
            http,
            response,
            max_send,
            ended: watch::Sender::new(None),
            closing: AtomicBool::new(false),
            task: Mutex::new(None),
        });
        let (app, transport) = tokio::io::duplex(PIPE_BYTES);
        let (tr, tw) = tokio::io::split(transport);
        let task = tokio::spawn(run(shared.clone(), tr, tw));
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
        if self.closing.is_some() || self.shared.closing.load(Ordering::SeqCst) {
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

async fn run(shared: Arc<Shared>, tr: PipeRead, tw: PipeWrite) {
    let res = if shared.response.stream_download() {
        tokio::select! {
            r = stream_download(&shared, tw) => r,
            r = batch_upload(&shared, tr) => r,
        }
    } else {
        tokio::select! {
            r = batch_download(&shared, tw) => r,
            r = batch_upload(&shared, tr) => r,
        }
    };
    let failed = res.is_err() && !shared.closing.load(Ordering::SeqCst);
    if let (true, Err(e)) = (failed, &res) {
        log::debug!("pollmux: {e}");
    }
    shared.end(if failed { Ended::Failed } else { Ended::Closed });
}

fn failed(e: impl fmt::Display) -> Error {
    Error::TransportFailed(e.to_string())
}

fn gone(status: StatusCode) -> Error {
    Error::TransportFailed(format!("session ended with status {}", status.as_u16()))
}

async fn batch_download(shared: &Shared, mut tw: PipeWrite) -> Result<(), Error> {
    let limit = shared.response.poll_buffer_bytes() as usize;
    let poll_timeout = Duration::from_millis(shared.response.limits.poll_timeout_ms) + DEFAULT_POLL_GRACE;
    loop {
        let mut resp = shared
            .http
            .post(&shared.poll_url)
            .headers(shared.download_headers())
            .timeout(poll_timeout)
            .send()
            .await
            .map_err(failed)?;
        match resp.status() {
            StatusCode::OK => {
                let mut body = Vec::new();
                while let Some(chunk) = resp.chunk().await.map_err(failed)? {
                    body.extend_from_slice(&chunk);
                    if body.len() > limit {
                        return Err(Error::Protocol("poll response exceeds poll_buffer_bytes".into()));
                    }
                }
                tw.write_all(&body).await.map_err(failed)?;
            }
            StatusCode::NO_CONTENT => {
                if !shared.connector.poll_interval.is_zero() {
                    tokio::time::sleep(shared.connector.poll_interval).await;
                }
            }
            s => return Err(gone(s)),
        }
    }
}

async fn stream_download(shared: &Shared, mut tw: PipeWrite) -> Result<(), Error> {
    let idle = Duration::from_millis(shared.response.limits.heartbeat_interval_ms) + STREAM_IDLE_GRACE;
    let idle_err = || failed("stream leg idle for longer than heartbeat interval plus grace");
    loop {
        let send = shared.http.post(&shared.poll_url).headers(shared.download_headers()).send();
        let mut resp = timeout(idle, send).await.map_err(|_| idle_err())?.map_err(failed)?;
        if resp.status() != StatusCode::OK {
            return Err(gone(resp.status()));
        }
        let mut dec = FrameDecoder::new(shared.response.poll_buffer_bytes());
        let mut ended = false;
        while !ended {
            let Some(chunk) = timeout(idle, resp.chunk()).await.map_err(|_| idle_err())?.map_err(failed)? else {
                break;
            };
            for f in dec.feed(&chunk)? {
                match f.kind {
                    FRAME_DATA => tw.write_all(&f.data).await.map_err(failed)?,
                    FRAME_HEARTBEAT => {}
                    FRAME_END => {
                        ended = true;
                        break;
                    }
                    FRAME_GONE => return Err(gone(StatusCode::GONE)),
                    k => return Err(Error::Protocol(format!("unexpected frame type {k:#x} on download"))),
                }
            }
        }
        if !ended && !dec.at_boundary() {
            return Err(Error::Protocol("stream leg ended mid-frame".into()));
        }
    }
}

/// Reads what is already buffered without waiting; `None` if nothing is.
async fn read_now(r: &mut PipeRead, buf: &mut [u8]) -> Option<io::Result<usize>> {
    poll_fn(|cx| {
        let mut rb = ReadBuf::new(buf);
        match Pin::new(&mut *r).poll_read(cx, &mut rb) {
            Poll::Ready(Ok(())) => Poll::Ready(Some(Ok(rb.filled().len()))),
            Poll::Ready(Err(e)) => Poll::Ready(Some(Err(e))),
            Poll::Pending => Poll::Ready(None),
        }
    })
    .await
}

/// Returns Ok once the application side of the pipe is gone.
async fn batch_upload(shared: &Shared, mut tr: PipeRead) -> Result<(), Error> {
    let mut headers = shared.headers();
    headers.insert(HEADER_SEND_ONLY, HeaderValue::from_static("true"));
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
    let mut buf = vec![0u8; shared.max_send as usize];
    let coalesce = shared.connector.coalesce_window;
    let mut burst = false;
    loop {
        let mut n = 0;
        let mut eof = false;
        if !burst {
            n = tr.read(&mut buf).await.map_err(failed)?;
            if n == 0 {
                return Ok(());
            }
            if !coalesce.is_zero() {
                tokio::time::sleep(coalesce).await;
            }
        }
        while n < buf.len() {
            match read_now(&mut tr, &mut buf[n..]).await {
                Some(Ok(0)) => {
                    eof = true;
                    break;
                }
                Some(Ok(k)) => n += k,
                Some(Err(e)) => return Err(failed(e)),
                None => break,
            }
        }
        burst = n > 0;
        if n > 0 {
            let resp = shared
                .http
                .post(&shared.poll_url)
                .headers(headers.clone())
                .body(buf[..n].to_vec())
                .timeout(DEFAULT_SEND_TIMEOUT)
                .send()
                .await
                .map_err(failed)?;
            if !matches!(resp.status(), StatusCode::OK | StatusCode::NO_CONTENT) {
                return Err(gone(resp.status()));
            }
        }
        if eof {
            return Ok(());
        }
    }
}
