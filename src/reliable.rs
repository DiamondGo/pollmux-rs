//! The resumable byte layer (§14), shared by both ends.
//!
//! Each direction is a cumulative byte count. Bytes taken from `out` get
//! consecutive offsets and stay in `replay` until the peer acknowledges
//! them; a resume rewinds `sent_cursor` to what the peer says it has.
//! Received bytes are written to `inp` only where they extend `recv_offset`:
//! a replayed duplicate is dropped, a gap is fatal.
//!
//! A non-resumable session uses the same type in plain mode: nothing is
//! retained, numbered or acknowledged, so every leg is written once.

// Some of this only the server uses.
#![cfg_attr(not(feature = "server"), allow(dead_code))]

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::Notify;

use crate::pipe::{Pipe, Wait};

pub(crate) const DEFAULT_MAX_REPLAY_BYTES: usize = 16 << 20;
/// Half a yamux stream window: received bytes that prompt an early ack.
pub(crate) const ACK_EAGER_BYTES: usize = 128 << 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RelError {
    /// The peer sent data past our contiguous offset.
    Gap,
    /// The peer acknowledged bytes never sent.
    BadAck,
    /// The receiving pipe is closed: the session is over.
    Closed,
}

impl fmt::Display for RelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            RelError::Gap => "resumable stream has a gap: peer skipped bytes",
            RelError::BadAck => "peer acknowledged bytes that were never sent",
            RelError::Closed => "session closed",
        })
    }
}

/// What [`Reliable::next_out`] produced.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Next {
    Data(u64, Vec<u8>),
    Timeout,
    /// `out` is closed and drained.
    Closed,
    /// Woken early: an ack may be due, or the leg is being replaced.
    Interrupted,
    /// The caller's attachment was displaced.
    Kicked,
}

/// One handler's claim on a direction of a resumable session (§14.6).
///
/// Every touch of the reliable layer happens inside [`Attachment::enter`],
/// and [`Attachment::kick`] takes the same lock: once kick returns, the
/// displaced handler can never number, take or accept another byte, so a
/// newcomer or a resume may proceed at once.
#[derive(Default)]
pub(crate) struct Attachment {
    busy: Mutex<()>,
    kicked: AtomicBool,
    notify: Notify,
}

impl Attachment {
    pub(crate) fn enter(&self) -> Option<MutexGuard<'_, ()>> {
        let g = self.busy.lock().unwrap_or_else(|e| e.into_inner());
        if self.kicked.load(Ordering::SeqCst) { None } else { Some(g) }
    }

    pub(crate) fn kick(&self) {
        let _g = self.busy.lock().unwrap_or_else(|e| e.into_inner());
        self.kicked.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    pub(crate) fn is_kicked(&self) -> bool {
        self.kicked.load(Ordering::SeqCst)
    }

    /// Resolves once kicked.
    pub(crate) async fn kicked(&self) {
        loop {
            let n = self.notify.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            if self.is_kicked() {
                return;
            }
            n.await;
        }
    }
}

struct State {
    send_offset: u64,
    acked_offset: u64,
    sent_cursor: u64,
    replay: VecDeque<u8>,
    broken: bool,
    recv_offset: u64,
    last_ack: u64,
}

impl State {
    fn mark_broken(&mut self) {
        self.broken = true;
        self.replay = VecDeque::new();
        self.acked_offset = self.send_offset;
        self.sent_cursor = self.send_offset;
    }
}

pub(crate) struct Reliable {
    /// Bytes the local application wants delivered to the peer.
    pub(crate) out: Arc<Pipe>,
    /// Bytes received from the peer, for the local application.
    pub(crate) inp: Arc<Pipe>,
    resumable: bool,
    max_replay: usize,
    ack_eager: AtomicUsize,
    st: Mutex<State>,
}

impl Reliable {
    pub(crate) fn new(out: Arc<Pipe>, inp: Arc<Pipe>, max_replay: usize) -> Reliable {
        Reliable::build(out, inp, true, if max_replay == 0 { DEFAULT_MAX_REPLAY_BYTES } else { max_replay })
    }

    /// Plain mode for a non-resumable session.
    pub(crate) fn plain(out: Arc<Pipe>, inp: Arc<Pipe>) -> Reliable {
        let r = Reliable::build(out, inp, false, 0);
        r.lock().broken = true;
        r
    }

    fn build(out: Arc<Pipe>, inp: Arc<Pipe>, resumable: bool, max_replay: usize) -> Reliable {
        Reliable {
            out,
            inp,
            resumable,
            max_replay,
            ack_eager: AtomicUsize::new(if resumable { ACK_EAGER_BYTES } else { 0 }),
            st: Mutex::new(State {
                send_offset: 0,
                acked_offset: 0,
                sent_cursor: 0,
                replay: VecDeque::new(),
                broken: false,
                recv_offset: 0,
                last_ack: 0,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.st.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether this session negotiated resume (it may have broken since).
    pub(crate) fn resumable(&self) -> bool {
        self.resumable
    }

    /// For a receive direction whose every request or response already
    /// carries the cumulative ack (batch).
    pub(crate) fn disable_eager_ack(&self) {
        self.ack_eager.store(0, Ordering::SeqCst);
    }

    /// The next chunk to send and its offset: pending replay first, then
    /// `out`. Only one caller per direction at a time.
    pub(crate) async fn next_out(
        &self,
        n: usize,
        timeout: Duration,
        coalesce: Duration,
        att: Option<&Attachment>,
    ) -> Next {
        {
            let _g = match att.map(Attachment::enter) {
                Some(None) => return Next::Kicked,
                g => g,
            };
            let mut s = self.lock();
            if !s.broken && s.sent_cursor < s.send_offset {
                let start = (s.sent_cursor - s.acked_offset) as usize;
                let end = (start + n).min(s.replay.len());
                let data: Vec<u8> = s.replay.range(start..end).copied().collect();
                let off = s.sent_cursor;
                s.sent_cursor += data.len() as u64;
                return Next::Data(off, data);
            }
        }
        let w = match att {
            Some(a) => tokio::select! {
                w = self.out.wait_available(n, timeout, coalesce) => w,
                _ = a.kicked() => return Next::Kicked,
            },
            None => self.out.wait_available(n, timeout, coalesce).await,
        };
        match w {
            Wait::Ready => {}
            Wait::Timeout => return Next::Timeout,
            Wait::Closed => return Next::Closed,
            Wait::Interrupted => return Next::Interrupted,
        }
        let _g = match att.map(Attachment::enter) {
            Some(None) => return Next::Kicked,
            g => g,
        };
        let data = self.out.take(n);
        if data.is_empty() {
            return Next::Timeout;
        }
        let mut s = self.lock();
        let off = s.send_offset;
        s.send_offset += data.len() as u64;
        s.sent_cursor = s.send_offset;
        if !s.broken {
            s.replay.extend(&data);
            if s.replay.len() > self.max_replay {
                log::warn!(
                    "pollmux: replay buffer passed {} bytes; the session is no longer resumable",
                    self.max_replay
                );
                s.mark_broken();
            }
        }
        Next::Data(off, data)
    }

    /// Accepts numbered data from the peer.
    pub(crate) fn recv_in(&self, off: u64, p: &[u8]) -> Result<(), RelError> {
        let mut s = self.lock();
        if off > s.recv_offset {
            s.mark_broken();
            return Err(RelError::Gap);
        }
        if off + p.len() as u64 <= s.recv_offset {
            return Ok(());
        }
        let p = &p[(s.recv_offset - off) as usize..];
        if !self.inp.write(p) {
            return Err(RelError::Closed);
        }
        s.recv_offset += p.len() as u64;
        let eager = self.ack_eager.load(Ordering::SeqCst) as u64;
        let wake = eager > 0 && s.recv_offset - s.last_ack >= eager;
        drop(s);
        if wake {
            self.out.interrupt();
        }
        Ok(())
    }

    /// Accepts unnumbered data (plain mode).
    pub(crate) fn push_in(&self, p: &[u8]) -> Result<(), RelError> {
        if p.is_empty() || self.inp.write(p) { Ok(()) } else { Err(RelError::Closed) }
    }

    /// The peer's cumulative acknowledgement.
    pub(crate) fn ack(&self, n: u64) -> Result<(), RelError> {
        let mut s = self.lock();
        if n > s.send_offset {
            s.mark_broken();
            return Err(RelError::BadAck);
        }
        if s.broken || n <= s.acked_offset {
            return Ok(());
        }
        let k = (n - s.acked_offset) as usize;
        s.replay.drain(..k);
        if s.replay.is_empty() {
            s.replay = VecDeque::new();
        }
        s.acked_offset = n;
        if s.sent_cursor < n {
            s.sent_cursor = n;
        }
        Ok(())
    }

    /// The offset to acknowledge, if it moved since the last one taken.
    pub(crate) fn take_ack(&self) -> Option<u64> {
        if !self.resumable {
            return None;
        }
        let mut s = self.lock();
        if s.recv_offset == s.last_ack {
            return None;
        }
        s.last_ack = s.recv_offset;
        Some(s.recv_offset)
    }

    /// A fresh attachment opens with an ack even if one was already sent.
    pub(crate) fn reset_ack(&self) {
        self.lock().last_ack = 0;
    }

    /// Rewinds the send side to what the peer has; false if that is outside
    /// [acked, sent] or the layer is broken.
    pub(crate) fn resume_out(&self, peer_recv: u64) -> bool {
        let mut s = self.lock();
        if s.broken || peer_recv < s.acked_offset || peer_recv > s.send_offset {
            return false;
        }
        let k = (peer_recv - s.acked_offset) as usize;
        s.replay.drain(..k);
        s.acked_offset = peer_recv;
        s.sent_cursor = peer_recv;
        true
    }

    /// Resend everything unacknowledged next (batch download, §14.7).
    pub(crate) fn rewind_to_acked(&self) {
        let mut s = self.lock();
        if !s.broken {
            s.sent_cursor = s.acked_offset;
        }
    }

    pub(crate) fn recv_offset(&self) -> u64 {
        self.lock().recv_offset
    }

    /// (acked, received): evidence of progress the peer has seen.
    pub(crate) fn progress(&self) -> (u64, u64) {
        let s = self.lock();
        (s.acked_offset, s.recv_offset)
    }

    pub(crate) fn unacked(&self) -> usize {
        self.lock().replay.len()
    }

    pub(crate) fn is_broken(&self) -> bool {
        self.lock().broken
    }

    pub(crate) fn mark_broken(&self) {
        self.lock().mark_broken();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: Duration = Duration::from_millis(50);

    fn pair() -> Reliable {
        Reliable::new(Arc::new(Pipe::default()), Arc::new(Pipe::default()), 100)
    }

    #[tokio::test(start_paused = true)]
    async fn replay_ack_and_resume() {
        let r = pair();
        r.out.write(b"hello world");
        assert_eq!(r.next_out(5, T, T, None).await, Next::Data(0, b"hello".to_vec()));
        assert_eq!(r.next_out(100, T, T, None).await, Next::Data(5, b" world".to_vec()));
        assert_eq!(r.next_out(100, T, T, None).await, Next::Timeout);
        r.ack(3).unwrap();
        assert_eq!(r.unacked(), 8);
        assert!(!r.resume_out(2));
        assert!(r.resume_out(6));
        assert_eq!(r.next_out(100, T, T, None).await, Next::Data(6, b"world".to_vec()));
        r.rewind_to_acked();
        assert_eq!(r.next_out(2, T, T, None).await, Next::Data(6, b"wo".to_vec()));
        assert_eq!(r.ack(12), Err(RelError::BadAck));
        assert!(r.is_broken());
        assert!(!r.resume_out(11));
    }

    #[tokio::test(start_paused = true)]
    async fn receive_dedup_gap_and_acks() {
        let r = pair();
        r.recv_in(0, b"abc").unwrap();
        r.recv_in(1, b"bcde").unwrap();
        r.recv_in(0, b"ab").unwrap();
        assert_eq!(r.inp.take(100), b"abcde");
        assert_eq!(r.take_ack(), Some(5));
        assert_eq!(r.take_ack(), None);
        r.reset_ack();
        assert_eq!(r.take_ack(), Some(5));
        assert_eq!(r.recv_in(9, b"x"), Err(RelError::Gap));
        assert!(r.is_broken());
    }

    #[tokio::test(start_paused = true)]
    async fn overflow_breaks_and_kick_stops_sender() {
        let r = pair();
        r.out.write(&[7u8; 150]);
        assert!(matches!(r.next_out(200, T, T, None).await, Next::Data(0, _)));
        assert!(r.is_broken());
        assert_eq!(r.unacked(), 0);
        let att = Attachment::default();
        att.kick();
        r.out.write(b"z");
        assert_eq!(r.next_out(10, T, T, Some(&att)).await, Next::Kicked);
        assert_eq!(r.out.take(10), b"z");
    }
}
