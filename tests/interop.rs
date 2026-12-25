//! Interoperability with the Go reference server, pollmux-testserver.
//!
//! Set POLLMUX_TESTSERVER to the binary, or POLLMUX_SRC to a pollmux checkout
//! to build it from. Without either, these tests pass without running.

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::Duration;

use pollmux::yamux::Session;
use pollmux::{Conn, Connector, Ended, Error};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::timeout;

const TEST_TIMEOUT: Duration = Duration::from_secs(60);

fn testserver() -> Option<&'static PathBuf> {
    static BIN: OnceLock<Option<PathBuf>> = OnceLock::new();
    BIN.get_or_init(|| {
        if let Ok(bin) = std::env::var("POLLMUX_TESTSERVER") {
            return Some(bin.into());
        }
        let src = std::env::var("POLLMUX_SRC").ok()?;
        let bin = std::env::temp_dir().join(format!("pollmux-testserver-{}", std::process::id()));
        let ok = Command::new("go")
            .args(["build", "-o"])
            .arg(&bin)
            .arg("./cmd/pollmux-testserver")
            .current_dir(src)
            .status()
            .expect("run go build")
            .success();
        assert!(ok, "go build pollmux-testserver failed");
        Some(bin)
    })
    .as_ref()
}

struct Server {
    child: Child,
    url: String,
}

impl Server {
    fn start(args: &[&str]) -> Option<Server> {
        let Some(bin) = testserver() else {
            eprintln!("skipped: set POLLMUX_TESTSERVER or POLLMUX_SRC to run interop tests");
            return None;
        };
        let mut child = Command::new(bin).args(args).stdout(Stdio::piped()).spawn().expect("start testserver");
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
        let url = line.strip_prefix("LISTEN ").unwrap_or_else(|| panic!("unexpected {line:?}")).trim().to_string();
        Some(Server { child, url })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn data(seed: u64, n: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9e3779b97f4a7c15) | 1;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

async fn echo_check<T: AsyncRead + AsyncWrite + Unpin>(io: &mut T, total: usize, piece: usize) {
    let want = data(total as u64, total);
    let (mut r, mut w) = tokio::io::split(io);
    let writer = async {
        for chunk in want.chunks(piece) {
            w.write_all(chunk).await.unwrap();
        }
    };
    let reader = async {
        let mut got = vec![0; total];
        r.read_exact(&mut got).await.unwrap();
        got
    };
    let ((), got) = tokio::join!(writer, reader);
    assert!(got == want, "echoed bytes differ");
}

async fn with_timeout<F: Future<Output = ()>>(f: F) {
    timeout(TEST_TIMEOUT, f).await.expect("test timed out");
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_echo() {
    let Some(srv) =
        Server::start(&["-mode", "raw", "-poll-mode", "stream", "-max-send", "65536", "-poll-buffer", "32768"])
    else {
        return;
    };
    for stream in [false, true] {
        with_timeout(async {
            let mut conn = Connector::new(&srv.url).prefer_stream(stream).connect().await.unwrap();
            assert_eq!(conn.response().poll_mode, if stream { "stream" } else { "batch" });
            assert_eq!(conn.response().upload_stream_mode, "");
            echo_check(&mut conn, 1 << 20, 10000).await;
            conn.close().await;
            assert_eq!(conn.status().ended(), Some(Ended::Closed));
        })
        .await;
    }
}

async fn yamux_echo_one(sess: &Session, n: usize) {
    let want = data(n as u64, n);
    let st = sess.open_stream().await.unwrap();
    let (mut r, mut w) = tokio::io::split(st);
    let send = async {
        w.write_all(&want).await.unwrap();
        w.shutdown().await.unwrap();
    };
    let recv = async {
        let mut got = Vec::new();
        r.read_to_end(&mut got).await.unwrap();
        got
    };
    let ((), got) = tokio::join!(send, recv);
    assert!(got == want, "stream of {n} bytes echoed {} bytes", got.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn yamux_echo() {
    let Some(srv) = Server::start(&["-mode", "yamux-echo", "-poll-mode", "stream"]) else {
        return;
    };
    for stream in [false, true] {
        with_timeout(async {
            let conn = Connector::new(&srv.url).prefer_stream(stream).connect().await.unwrap();
            assert_eq!(conn.response().stream_download(), stream);
            let status = conn.status();
            let sess = Session::client(conn);
            let mut set = tokio::task::JoinSet::new();
            for n in [1, 70000, 600000, 1 << 20] {
                let sess = sess.clone();
                set.spawn(async move { yamux_echo_one(&sess, n).await });
            }
            while let Some(r) = set.join_next().await {
                r.unwrap();
            }
            sess.close().await;
            assert_eq!(status.ended(), Some(Ended::Closed));
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn yamux_accepts_streams() {
    let Some(srv) = Server::start(&["-mode", "yamux-open", "-greeting", "hi from go\n"]) else {
        return;
    };
    with_timeout(async {
        let conn = Connector::new(&srv.url).connect().await.unwrap();
        let sess = Session::server(conn);
        let mut st = sess.accept_stream().await.unwrap();
        let mut hello = [0u8; 11];
        st.read_exact(&mut hello).await.unwrap();
        assert_eq!(&hello, b"hi from go\n");
        echo_check(&mut st, 300000, 7000).await;
        sess.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn auth() {
    let Some(srv) = Server::start(&["-mode", "raw", "-token", "s3cret"]) else {
        return;
    };
    with_timeout(async {
        let err = Connector::new(&srv.url).connect().await.unwrap_err();
        assert!(matches!(err, Error::Unauthorized { status: 401, .. }), "{err}");
        let err = Connector::new(&srv.url).auth_token("wrong").connect().await.unwrap_err();
        assert!(matches!(err, Error::Unauthorized { .. }), "{err}");
        let mut conn = Connector::new(&srv.url).auth_token("s3cret").connect().await.unwrap();
        echo_check(&mut conn, 1000, 100).await;
        conn.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn server_close_is_transport_failure() {
    let Some(srv) = Server::start(&["-mode", "raw", "-poll-mode", "stream"]) else {
        return;
    };
    for stream in [false, true] {
        with_timeout(async {
            let mut conn = Connector::new(&srv.url).prefer_stream(stream).connect().await.unwrap();
            let url = format!("{}/tunnel/{}", srv.url, conn.session_id());
            let resp = reqwest::Client::new().delete(url).send().await.unwrap();
            assert_eq!(resp.status(), 200);
            let mut b = [0u8; 8];
            assert_eq!(conn.read(&mut b).await.unwrap(), 0);
            assert_eq!(conn.status().wait().await, Ended::Failed);
            assert!(conn.write_all(b"x").await.is_err());
            conn.close().await;
            assert!(conn.status().transport_failed());
        })
        .await;
    }
}

/// Idle 204s (batch) and heartbeats plus End rollovers (stream) keep the session.
#[tokio::test(flavor = "multi_thread")]
async fn idle_polls_and_leg_rollover() {
    let Some(srv) = Server::start(&[
        "-mode",
        "raw",
        "-poll-mode",
        "stream",
        "-poll-timeout",
        "500ms",
        "-session-timeout",
        "2s",
        "-heartbeat",
        "300ms",
        "-stream-max-duration",
        "700ms",
    ]) else {
        return;
    };
    let runs = [false, true].map(|stream| {
        let url = srv.url.clone();
        tokio::spawn(with_timeout(async move {
            let mut conn = Connector::new(&url).prefer_stream(stream).connect().await.unwrap();
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_millis(1200)).await;
                echo_check(&mut conn, 5000, 1000).await;
            }
            assert!(!conn.is_closed());
            conn.close().await;
        }))
    });
    for r in runs {
        r.await.unwrap();
    }
}

/// A server offering more than L1 negotiates down to what was asked for.
#[tokio::test(flavor = "multi_thread")]
async fn extra_capabilities_are_declined() {
    let Some(srv) = Server::start(&["-mode", "yamux-echo", "-poll-mode", "stream", "-websocket", "-resume"]) else {
        return;
    };
    with_timeout(async {
        let conn = Connector::new(&srv.url).prefer_stream(true).connect().await.unwrap();
        let r = conn.response();
        assert_eq!((r.poll_mode.as_str(), r.upload_stream_mode.as_str(), r.transport.as_str()), ("stream", "", ""));
        assert!(!r.resumable);
        let sess = Session::client(conn);
        yamux_echo_one(&sess, 200000).await;
        sess.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn dropped_conn_deletes_session() {
    let Some(srv) = Server::start(&["-mode", "raw"]) else {
        return;
    };
    with_timeout(async {
        let conn: Conn = Connector::new(&srv.url).connect().await.unwrap();
        let url = format!("{}/tunnel/{}/poll", srv.url, conn.session_id());
        drop(conn);
        let http = reqwest::Client::new();
        for _ in 0..50 {
            let resp = http.post(&url).header("X-Send-Only", "true").body("x").send().await.unwrap();
            if resp.status() == 410 || resp.status() == 404 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("session still alive after drop");
    })
    .await;
}
