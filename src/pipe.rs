//! An unbounded byte queue between a transport and the application side,
//! with the reference's BufferedPipe semantics.

// Some of this only the server uses.
#![cfg_attr(not(feature = "server"), allow(dead_code))]

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

/// Tokio timers tick in whole milliseconds and round deadlines up, so a
/// coalesce window would otherwise run up to a millisecond long. When yamux
/// flow control keeps the pipe from ever filling, every response waits out
/// the whole window, and that extra millisecond costs a third of the
/// throughput at the default 2ms. Windows of a millisecond or less keep
/// their length, which the round-up turns into about one tick.
const TIMER_SLACK: Duration = Duration::from_millis(1);

/// Whoever sets a window shorter than this wants no waiting, but a timer
/// would still take up to a millisecond or two, on every message.
const MIN_COALESCE: Duration = Duration::from_micros(100);

/// What [`Pipe::wait_available`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Wait {
    /// Bytes are buffered; take them with [`Pipe::take`] before the next await.
    Ready,
    Timeout,
    /// Closed and drained.
    Closed,
    /// [`Pipe::interrupt`] was called: re-check state and wait again.
    Interrupted,
}

#[derive(Default)]
struct State {
    buf: VecDeque<u8>,
    closed: bool,
    intr: bool,
    hi_water: usize,
    warn_at: usize,
    warned: bool,
    label: String,
}

/// Writes never block: what bounds a pipe is yamux flow control upstream.
/// Every read takes its bytes synchronously after its last await, so
/// dropping a read in progress loses nothing.
#[derive(Default)]
pub(crate) struct Pipe {
    state: Mutex<State>,
    notify: Notify,
}

impl Pipe {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Logs one warning the first time `threshold` bytes are buffered at once.
    pub(crate) fn watch_high_water(&self, threshold: usize, label: String) {
        let mut s = self.lock();
        s.warn_at = threshold;
        s.label = label;
    }

    /// The most bytes ever buffered at once.
    pub(crate) fn hi_water(&self) -> usize {
        self.lock().hi_water
    }

    pub(crate) fn write(&self, data: &[u8]) -> bool {
        let mut s = self.lock();
        if s.closed {
            return false;
        }
        s.buf.extend(data);
        let n = s.buf.len();
        let mut warn = None;
        if n > s.hi_water {
            s.hi_water = n;
            if s.warn_at > 0 && !s.warned && n >= s.warn_at {
                s.warned = true;
                warn = Some((s.label.clone(), s.warn_at));
            }
        }
        drop(s);
        self.notify.notify_waiters();
        if let Some((label, at)) = warn {
            log::warn!(
                "pollmux: buffered pipe passed its high-water threshold: {label} buffered {n} bytes (threshold {at})"
            );
        }
        true
    }

    pub(crate) fn close(&self) {
        self.lock().closed = true;
        self.notify.notify_waiters();
    }

    /// Makes the current or next [`Pipe::wait_available`] return
    /// [`Wait::Interrupted`]. Level-triggered; a spurious one is harmless.
    pub(crate) fn interrupt(&self) {
        self.lock().intr = true;
        self.notify.notify_waiters();
    }

    pub(crate) fn take(&self, n: usize) -> Vec<u8> {
        let mut s = self.lock();
        let n = n.min(s.buf.len());
        s.buf.drain(..n).collect()
    }

    async fn wait_until(&self, deadline: Option<Instant>, ready: impl Fn(&State) -> bool) {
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
    pub(crate) async fn read(&self, n: usize) -> Vec<u8> {
        self.wait_until(None, |s| !s.buf.is_empty() || s.closed).await;
        self.take(n)
    }

    /// Waits up to `timeout` for the first byte, then up to `coalesce` for
    /// more unless n bytes are already there; windows under
    /// [`MIN_COALESCE`] count as none. A pending interrupt wins over
    /// buffered data; one arriving during the coalesce wait cuts it short
    /// and is reported by the next call.
    pub(crate) async fn wait_available(&self, n: usize, timeout: Duration, coalesce: Duration) -> Wait {
        {
            let mut s = self.lock();
            if s.intr {
                s.intr = false;
                return Wait::Interrupted;
            }
        }
        self.wait_until(Some(Instant::now() + timeout), |s| !s.buf.is_empty() || s.closed || s.intr).await;
        {
            let mut s = self.lock();
            if s.buf.is_empty() {
                if s.closed {
                    return Wait::Closed;
                }
                if s.intr {
                    s.intr = false;
                    return Wait::Interrupted;
                }
                return Wait::Timeout;
            }
        }
        if coalesce < MIN_COALESCE {
            return Wait::Ready;
        }
        let window = if coalesce > TIMER_SLACK { coalesce - TIMER_SLACK } else { coalesce };
        self.wait_until(Some(Instant::now() + window), |s| s.buf.len() >= n || s.closed || s.intr).await;
        Wait::Ready
    }

    /// [`Pipe::wait_available`] and take: `None` once closed and drained,
    /// empty after `timeout` or an interrupt.
    pub(crate) async fn read_available(&self, n: usize, timeout: Duration, coalesce: Duration) -> Option<Vec<u8>> {
        match self.wait_available(n, timeout, coalesce).await {
            Wait::Ready => Some(self.take(n)),
            Wait::Closed => None,
            Wait::Timeout | Wait::Interrupted => Some(Vec::new()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn tiny_windows_do_not_wait() {
        let p = Pipe::default();
        p.write(b"abc");
        let elapsed = async |coalesce| {
            let start = Instant::now();
            assert_eq!(p.wait_available(10, Duration::from_secs(1), coalesce).await, Wait::Ready);
            start.elapsed()
        };
        for tiny in [Duration::ZERO, Duration::from_nanos(1), Duration::from_micros(99)] {
            assert_eq!(elapsed(tiny).await, Duration::ZERO);
        }
        for window in [MIN_COALESCE, Duration::from_millis(1), Duration::from_millis(2)] {
            assert!(elapsed(window).await >= Duration::from_micros(100), "{window:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn interrupt_and_coalesce() {
        let p = Pipe::default();
        p.interrupt();
        assert_eq!(p.wait_available(10, Duration::from_secs(1), Duration::from_millis(2)).await, Wait::Interrupted);
        assert_eq!(p.wait_available(10, Duration::from_secs(1), Duration::from_millis(2)).await, Wait::Timeout);
        p.write(b"abc");
        p.interrupt();
        assert_eq!(p.wait_available(10, Duration::from_secs(1), Duration::from_millis(2)).await, Wait::Interrupted);
        assert_eq!(p.wait_available(10, Duration::from_secs(1), Duration::from_millis(2)).await, Wait::Ready);
        assert_eq!(p.take(2), b"ab");
        p.close();
        assert_eq!(p.read_available(10, Duration::from_secs(1), Duration::ZERO).await, Some(b"c".to_vec()));
        assert_eq!(p.read_available(10, Duration::from_secs(1), Duration::ZERO).await, None);
        assert!(!p.write(b"x"));
    }
}
