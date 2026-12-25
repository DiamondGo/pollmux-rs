//! yamux, compatible with hashicorp/yamux v0.1.2 as pollmux runs it.
//!
//! Implements the wire format of hashicorp/yamux's spec.md within the
//! constraints of pollmux-spec YAMUX_PROFILE.md: both opening and accepting
//! streams, 256 KiB fixed windows returned at half, half-close, RST, Ping
//! replies (never Pings of its own) and GoAway.
//!
//! A [`Stream`] is a tokio [`AsyncRead`] + [`AsyncWrite`]. Shutting down its
//! write side is a half-close (FIN); reading continues until the peer's FIN.
//! Dropping a stream that has not been closed in both directions resets it.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::{Mutex as AsyncMutex, mpsc, watch};
use tokio::task::JoinHandle;

pub const VERSION: u8 = 0;

pub const TYPE_DATA: u8 = 0x0;
pub const TYPE_WINDOW_UPDATE: u8 = 0x1;
pub const TYPE_PING: u8 = 0x2;
pub const TYPE_GO_AWAY: u8 = 0x3;

pub const FLAG_SYN: u16 = 0x1;
pub const FLAG_ACK: u16 = 0x2;
pub const FLAG_FIN: u16 = 0x4;
pub const FLAG_RST: u16 = 0x8;

pub const GO_AWAY_NORMAL: u32 = 0;
pub const GO_AWAY_PROTOCOL_ERROR: u32 = 1;
pub const GO_AWAY_INTERNAL_ERROR: u32 = 2;

pub const HEADER_LEN: usize = 12;
pub const WINDOW: u32 = 256 << 10;
pub const ACCEPT_BACKLOG: usize = 256;
pub const MAX_DATA_FRAME: usize = 64 << 10;

const MAX_WRITE_BATCH: usize = 256 << 10;

pub fn encode_header(kind: u8, flags: u16, stream_id: u32, length: u32) -> [u8; HEADER_LEN] {
    let mut h = [0u8; HEADER_LEN];
    h[0] = VERSION;
    h[1] = kind;
    h[2..4].copy_from_slice(&flags.to_be_bytes());
    h[4..8].copy_from_slice(&stream_id.to_be_bytes());
    h[8..12].copy_from_slice(&length.to_be_bytes());
    h
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("yamux: session closed")]
    SessionClosed,
    #[error("yamux: remote sent GoAway")]
    RemoteGoAway,
    #[error("yamux: stream IDs exhausted")]
    StreamsExhausted,
}

enum Out {
    Frame(Vec<u8>),
    Shutdown,
}

#[derive(Default)]
struct StreamState {
    buf: VecDeque<u8>,
    recv_window: u32,
    unreturned: u32,
    send_window: u32,
    local_fin: bool,
    remote_fin: bool,
    reset: bool,
    read_waker: Option<Waker>,
    write_waker: Option<Waker>,
}

impl StreamState {
    fn new() -> StreamState {
        StreamState { recv_window: WINDOW, send_window: WINDOW, ..Default::default() }
    }

    fn wake(&mut self) {
        if let Some(w) = self.read_waker.take() {
            w.wake();
        }
        if let Some(w) = self.write_waker.take() {
            w.wake();
        }
    }

    fn on_flags(&mut self, flags: u16) {
        if flags & FLAG_FIN != 0 {
            self.remote_fin = true;
            self.wake();
        }
        if flags & FLAG_RST != 0 {
            self.reset = true;
            self.wake();
        }
    }
}

struct State {
    streams: HashMap<u32, StreamState>,
    next_id: u32,
    remote_go_away: bool,
    closed: bool,
    accept_tx: Option<mpsc::Sender<Stream>>,
}

struct Shared {
    state: Mutex<State>,
    out: mpsc::UnboundedSender<Out>,
    closed_tx: watch::Sender<bool>,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn send(&self, frame: Vec<u8>) {
        let _ = self.out.send(Out::Frame(frame));
    }

    fn send_header(&self, kind: u8, flags: u16, sid: u32, length: u32) {
        self.send(encode_header(kind, flags, sid, length).to_vec());
    }

    fn terminate(&self) {
        let accept_tx;
        {
            let mut st = self.lock();
            if st.closed {
                return;
            }
            st.closed = true;
            for s in st.streams.values_mut() {
                s.wake();
            }
            accept_tx = st.accept_tx.take();
        }
        drop(accept_tx);
        let _ = self.out.send(Out::Shutdown);
        self.closed_tx.send_replace(true);
    }
}

struct Violation(String);

/// A yamux session over a byte transport.
///
/// A client session opens odd stream IDs (the yamux client), a server
/// session even ones; either may both open and accept. Clones share the
/// session; it closes when the last clone is dropped.
#[derive(Clone)]
pub struct Session {
    inner: Arc<SessionInner>,
}

struct SessionInner {
    shared: Arc<Shared>,
    accept_rx: AsyncMutex<mpsc::Receiver<Stream>>,
    write_task: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for SessionInner {
    fn drop(&mut self) {
        self.shared.terminate();
    }
}

impl Session {
    /// The session for the end that opens streams (yamux client).
    pub fn client<T>(io: T) -> Session
    where
        T: AsyncRead + AsyncWrite + Send + 'static,
    {
        Session::new(io, true)
    }

    /// The session for the end that accepts streams (yamux server).
    pub fn server<T>(io: T) -> Session
    where
        T: AsyncRead + AsyncWrite + Send + 'static,
    {
        Session::new(io, false)
    }

    /// Starts a session on `io`. Must be called within a tokio runtime.
    pub fn new<T>(io: T, client: bool) -> Session
    where
        T: AsyncRead + AsyncWrite + Send + 'static,
    {
        let (r, w) = tokio::io::split(io);
        let (out_tx, out_rx) = mpsc::unbounded_channel();
        let (accept_tx, accept_rx) = mpsc::channel(ACCEPT_BACKLOG);
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                streams: HashMap::new(),
                next_id: if client { 1 } else { 2 },
                remote_go_away: false,
                closed: false,
                accept_tx: Some(accept_tx),
            }),
            out: out_tx,
            closed_tx: watch::Sender::new(false),
        });
        tokio::spawn(recv_loop(shared.clone(), r));
        let write_task = tokio::spawn(write_loop(shared.clone(), w, out_rx));
        Session {
            inner: Arc::new(SessionInner {
                shared,
                accept_rx: AsyncMutex::new(accept_rx),
                write_task: Mutex::new(Some(write_task)),
            }),
        }
    }

    pub async fn open_stream(&self) -> Result<Stream, Error> {
        let shared = &self.inner.shared;
        let mut st = shared.lock();
        if st.closed {
            return Err(Error::SessionClosed);
        }
        if st.remote_go_away {
            return Err(Error::RemoteGoAway);
        }
        let id = st.next_id;
        st.next_id = id.checked_add(2).ok_or(Error::StreamsExhausted)?;
        st.streams.insert(id, StreamState::new());
        shared.send_header(TYPE_WINDOW_UPDATE, FLAG_SYN, id, 0);
        Ok(Stream { shared: shared.clone(), id })
    }

    pub async fn accept_stream(&self) -> Result<Stream, Error> {
        self.inner.accept_rx.lock().await.recv().await.ok_or(Error::SessionClosed)
    }

    /// Tells the peer to open no more streams (GoAway normal).
    pub async fn go_away(&self) -> Result<(), Error> {
        let st = self.inner.shared.lock();
        if st.closed {
            return Err(Error::SessionClosed);
        }
        self.inner.shared.send_header(TYPE_GO_AWAY, 0, 0, GO_AWAY_NORMAL);
        Ok(())
    }

    /// Ends the session by shutting down the transport (no GoAway,
    /// YAMUX_PROFILE.md §2.6.1), after writing what is already queued.
    pub async fn close(&self) {
        self.inner.shared.terminate();
        let task = self.inner.write_task.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(task) = task {
            let _ = task.await;
        }
    }

    pub fn is_closed(&self) -> bool {
        *self.inner.shared.closed_tx.borrow()
    }

    /// Waits until the session has ended, for any reason.
    pub async fn closed(&self) {
        let mut rx = self.inner.shared.closed_tx.subscribe();
        let _ = rx.wait_for(|c| *c).await;
    }
}

async fn write_loop<W>(shared: Arc<Shared>, mut w: W, mut rx: mpsc::UnboundedReceiver<Out>)
where
    W: AsyncWrite + Unpin,
{
    'outer: while let Some(Out::Frame(mut buf)) = rx.recv().await {
        let mut stop = false;
        while buf.len() < MAX_WRITE_BATCH {
            match rx.try_recv() {
                Ok(Out::Frame(b)) => buf.extend_from_slice(&b),
                Ok(Out::Shutdown) => {
                    stop = true;
                    break;
                }
                Err(_) => break,
            }
        }
        if w.write_all(&buf).await.is_err() || w.flush().await.is_err() {
            break 'outer;
        }
        if stop {
            break;
        }
    }
    shared.terminate();
    let _ = w.shutdown().await;
}

async fn recv_loop<R>(shared: Arc<Shared>, mut r: R)
where
    R: AsyncRead + Unpin,
{
    let mut closed = shared.closed_tx.subscribe();
    let res = tokio::select! {
        res = recv_frames(&shared, &mut r) => res,
        _ = closed.wait_for(|c| *c) => Ok(()),
    };
    if let Err(Violation(msg)) = res {
        log::debug!("yamux: protocol violation: {msg}");
        shared.send_header(TYPE_GO_AWAY, 0, 0, GO_AWAY_PROTOCOL_ERROR);
    }
    shared.terminate();
}

async fn recv_frames<R>(shared: &Arc<Shared>, r: &mut R) -> Result<(), Violation>
where
    R: AsyncRead + Unpin,
{
    let mut hdr = [0u8; HEADER_LEN];
    loop {
        if r.read_exact(&mut hdr).await.is_err() {
            return Ok(());
        }
        let (version, kind) = (hdr[0], hdr[1]);
        let flags = u16::from_be_bytes([hdr[2], hdr[3]]);
        let sid = u32::from_be_bytes(hdr[4..8].try_into().unwrap());
        let length = u32::from_be_bytes(hdr[8..12].try_into().unwrap());
        if version != VERSION || kind > TYPE_GO_AWAY {
            log::debug!("yamux: invalid header {hdr:02x?}");
            return Ok(());
        }
        match kind {
            TYPE_DATA => {
                if !on_data(shared, r, flags, sid, length).await? {
                    return Ok(());
                }
            }
            TYPE_WINDOW_UPDATE => {
                stream_for(shared, flags, sid)?;
                if let Some(st) = shared.lock().streams.get_mut(&sid) {
                    st.send_window = st.send_window.saturating_add(length);
                    if let Some(w) = st.write_waker.take() {
                        w.wake();
                    }
                    st.on_flags(flags);
                }
            }
            TYPE_PING => {
                if flags & FLAG_SYN != 0 {
                    shared.send_header(TYPE_PING, FLAG_ACK, 0, length);
                }
            }
            _ if length == GO_AWAY_NORMAL => shared.lock().remote_go_away = true,
            _ => {
                log::debug!("yamux: peer sent GoAway({length})");
                return Ok(());
            }
        }
    }
}

/// Handles the SYN flag on a frame for `sid`: a new incoming stream is
/// acknowledged and queued for accept, or reset if the backlog is full.
fn stream_for(shared: &Arc<Shared>, flags: u16, sid: u32) -> Result<(), Violation> {
    if flags & FLAG_SYN == 0 {
        return Ok(());
    }
    let mut st = shared.lock();
    if st.streams.contains_key(&sid) {
        return Err(Violation(format!("duplicate SYN for stream {sid}")));
    }
    let Some(tx) = st.accept_tx.clone() else {
        return Ok(());
    };
    st.streams.insert(sid, StreamState::new());
    let stream = Stream { shared: shared.clone(), id: sid };
    match tx.try_send(stream) {
        Ok(()) => shared.send_header(TYPE_WINDOW_UPDATE, FLAG_ACK, sid, 0),
        Err(e) => {
            st.streams.remove(&sid);
            shared.send_header(TYPE_WINDOW_UPDATE, FLAG_RST, sid, 0);
            drop(st);
            drop(e);
        }
    }
    Ok(())
}

/// Returns false if the transport ended inside the payload.
async fn on_data<R>(shared: &Arc<Shared>, r: &mut R, flags: u16, sid: u32, length: u32) -> Result<bool, Violation>
where
    R: AsyncRead + Unpin,
{
    stream_for(shared, flags, sid)?;
    let wanted = match shared.lock().streams.get(&sid) {
        Some(st) if !st.reset => {
            if length > st.recv_window {
                return Err(Violation(format!("stream {sid} received {length} bytes beyond its window")));
            }
            true
        }
        _ => false,
    };
    let mut payload = Vec::new();
    if wanted {
        payload.resize(length as usize, 0);
        if r.read_exact(&mut payload).await.is_err() {
            return Ok(false);
        }
    } else {
        let n = tokio::io::copy(&mut r.take(u64::from(length)), &mut tokio::io::sink()).await;
        if !matches!(n, Ok(n) if n == u64::from(length)) {
            return Ok(false);
        }
    }
    if let Some(st) = shared.lock().streams.get_mut(&sid) {
        if !payload.is_empty() && !st.remote_fin && !st.reset {
            st.recv_window -= payload.len() as u32;
            st.buf.extend(payload);
            if let Some(w) = st.read_waker.take() {
                w.wake();
            }
        }
        st.on_flags(flags);
    }
    Ok(true)
}

/// One yamux stream.
pub struct Stream {
    shared: Arc<Shared>,
    id: u32,
}

impl std::fmt::Debug for Stream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stream").field("id", &self.id).finish()
    }
}

impl Stream {
    pub fn id(&self) -> u32 {
        self.id
    }

    /// Aborts the stream in both directions (RST).
    pub fn reset(&self) {
        let mut g = self.shared.lock();
        let closed = g.closed;
        if let Some(st) = g.streams.get_mut(&self.id) {
            if st.reset || closed {
                return;
            }
            st.reset = true;
            st.wake();
            self.shared.send_header(TYPE_WINDOW_UPDATE, FLAG_RST, self.id, 0);
        }
    }
}

fn reset_error(id: u32) -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionReset, format!("yamux: stream {id} reset"))
}

impl AsyncRead for Stream {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let mut g = self.shared.lock();
        let closed = g.closed;
        let Some(st) = g.streams.get_mut(&self.id) else {
            return Poll::Ready(Ok(()));
        };
        if st.reset {
            return Poll::Ready(Err(reset_error(self.id)));
        }
        if !st.buf.is_empty() {
            let n = buf.remaining().min(st.buf.len());
            let (a, b) = st.buf.as_slices();
            let from_a = n.min(a.len());
            buf.put_slice(&a[..from_a]);
            buf.put_slice(&b[..n - from_a]);
            st.buf.drain(..n);
            st.unreturned += n as u32;
            if st.unreturned >= WINDOW / 2 && !closed {
                let delta = std::mem::take(&mut st.unreturned);
                st.recv_window += delta;
                self.shared.send_header(TYPE_WINDOW_UPDATE, 0, self.id, delta);
            }
            return Poll::Ready(Ok(()));
        }
        if st.remote_fin || closed {
            return Poll::Ready(Ok(()));
        }
        st.read_waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl AsyncWrite for Stream {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        let mut g = self.shared.lock();
        let closed = g.closed;
        let Some(st) = g.streams.get_mut(&self.id) else {
            return Poll::Ready(Err(io::ErrorKind::NotConnected.into()));
        };
        if st.reset {
            return Poll::Ready(Err(reset_error(self.id)));
        }
        if st.local_fin {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                format!("yamux: stream {} closed for writing", self.id),
            )));
        }
        if closed {
            return Poll::Ready(Err(io::Error::new(io::ErrorKind::NotConnected, Error::SessionClosed)));
        }
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if st.send_window == 0 {
            st.write_waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let n = data.len().min(st.send_window as usize).min(MAX_DATA_FRAME);
        st.send_window -= n as u32;
        let mut frame = Vec::with_capacity(HEADER_LEN + n);
        frame.extend_from_slice(&encode_header(TYPE_DATA, 0, self.id, n as u32));
        frame.extend_from_slice(&data[..n]);
        self.shared.send(frame);
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    /// Half-close: sends FIN.
    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut g = self.shared.lock();
        let closed = g.closed;
        if let Some(st) = g.streams.get_mut(&self.id)
            && !(st.local_fin || st.reset || closed)
        {
            st.local_fin = true;
            self.shared.send_header(TYPE_WINDOW_UPDATE, FLAG_FIN, self.id, 0);
        }
        Poll::Ready(Ok(()))
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        let mut g = self.shared.lock();
        let closed = g.closed;
        if let Some(st) = g.streams.remove(&self.id)
            && !closed
            && !st.reset
            && !(st.local_fin && st.remote_fin)
        {
            self.shared.send_header(TYPE_WINDOW_UPDATE, FLAG_RST, self.id, 0);
        }
    }
}
