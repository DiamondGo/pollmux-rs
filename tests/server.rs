//! The pollmux server, in process, against the spec vectors and this crate's client.
#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::HeaderMap;
use pollmux::protocol::{FRAME_DATA, FRAME_END, Frame, encode_frame};
use pollmux::server::{
    Application, ConnectRequest, DisconnectReason, PollMode, Server, ServerConfig, ServerSession, SessionHandle,
    StatusError,
};
use pollmux::yamux::Session;
use pollmux::{Connector, Error};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Default)]
struct App {
    yamux_open: bool,
    fail_connect: bool,
    auth: bool,
    reasons: Mutex<Vec<DisconnectReason>>,
    dropped: AtomicUsize,
    sessions: Mutex<Vec<ServerSession>>,
    hold: bool,
}

impl Application for App {
    async fn authenticate(
        &self,
        headers: &HeaderMap,
        _req: &ConnectRequest,
    ) -> Result<BTreeMap<String, String>, StatusError> {
        if !self.auth {
            return Ok(BTreeMap::new());
        }
        match headers.get("authorization").and_then(|v| v.to_str().ok()) {
            Some("Bearer good") => Ok(BTreeMap::from([("role".to_string(), "server-chosen".to_string())])),
            Some("Bearer forbidden") => Err(StatusError::new(403, "not you")),
            _ => Err(StatusError::new(401, "bad token")),
        }
    }

    async fn on_connect(&self, mut session: ServerSession) -> Result<(), String> {
        if self.fail_connect {
            return Err("no".into());
        }
        if self.hold {
            self.sessions.lock().unwrap().push(session);
            return Ok(());
        }
        if self.yamux_open {
            tokio::spawn(async move {
                let sess = Session::client(session);
                let mut st = sess.open_stream().await.unwrap();
                st.write_all(b"greeting").await.unwrap();
                let (mut r, mut w) = tokio::io::split(st);
                tokio::io::copy(&mut r, &mut w).await.unwrap();
                w.shutdown().await.unwrap();
                sess.closed().await;
            });
            return Ok(());
        }
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65536];
            while let Ok(n) = session.read(&mut buf).await {
                if n == 0 || session.write_all(&buf[..n]).await.is_err() {
                    break;
                }
            }
        });
        Ok(())
    }

    fn on_poll_dropped(&self, _session: &SessionHandle) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }

    fn on_disconnect(&self, _session: &SessionHandle, reason: DisconnectReason) {
        self.reasons.lock().unwrap().push(reason);
    }
}

async fn serve(config: ServerConfig, app: App) -> (Server<App>, String) {
    let server = Server::new(config, app).unwrap();
    let sweeper = server.spawn_sweeper();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = server.router("/tunnel");
    tokio::spawn(async move {
        let _sweeper = sweeper;
        axum::serve(listener, router).await.unwrap();
    });
    (server, url)
}

fn stream_config() -> ServerConfig {
    ServerConfig { poll_mode: PollMode::Stream, ..ServerConfig::default() }
}

async fn json_body(resp: reqwest::Response) -> Value {
    serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap()
}

async fn connect_raw(url: &str) -> String {
    let resp = reqwest::Client::new()
        .post(format!("{url}/tunnel/connect"))
        .body(r#"{"protocol_version":1}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    json_body(resp).await["session_id"].as_str().unwrap().to_string()
}

async fn echo_check<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(s: &mut S, total: usize, piece: usize) {
    let data: Vec<u8> = (0..total).map(|i| (i * 31 % 251) as u8).collect();
    let (mut r, mut w) = tokio::io::split(s);
    let write = async {
        for chunk in data.chunks(piece) {
            w.write_all(chunk).await.unwrap();
        }
    };
    let mut got = vec![0u8; total];
    let read = r.read_exact(&mut got);
    let (_, n) = tokio::join!(write, read);
    n.unwrap();
    assert!(got == data, "echoed bytes differ");
}

#[tokio::test]
async fn connect_vectors() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("spec/vectors/connect.json");
    let file: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let (_, batch_url) = serve(ServerConfig::default(), App::default()).await;
    let (_, stream_url) = serve(stream_config(), App::default()).await;
    let http = reqwest::Client::new();
    let mut n = 0;
    for c in file["cases"].as_array().unwrap() {
        let srv = &c["server"];
        if srv["enable_websocket"] == true || srv["enable_resume"] == true {
            continue;
        }
        n += 1;
        let url = if srv["poll_mode"] == "stream" { &stream_url } else { &batch_url };
        let resp = http
            .post(format!("{url}/tunnel/connect"))
            .header("Content-Type", "application/json")
            .body(c["request_body"].as_str().unwrap().to_string())
            .send()
            .await
            .unwrap();
        let mut got = json!({ "status": resp.status().as_u16() });
        if resp.status() == 200 {
            let body = json_body(resp).await;
            assert_eq!(body["protocol_version"], 1);
            let id = body["session_id"].as_str().unwrap();
            assert!(id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()), "{id}");
            for k in ["poll_mode", "upload_stream_mode", "transport", "resumable", "batch_resume", "limits", "meta"] {
                if !body[k].is_null() {
                    got[k] = body[k].clone();
                }
            }
        }
        assert_eq!(got, c["response"], "{}", c["name"]);
    }
    assert!(n > 60);
}

#[tokio::test]
async fn connect_rejects_mistyped_fields() {
    let (_, url) = serve(ServerConfig::default(), App::default()).await;
    for body in [
        r#"{"protocol_version":"1"}"#,
        r#"{"protocol_version":1.5}"#,
        r#"{"protocol_version":1,"meta":{"a":1}}"#,
        "[1]",
        r#"{"protocol_version":1,"prefer_stream_mode":1}"#,
    ] {
        let resp = reqwest::Client::new().post(format!("{url}/tunnel/connect")).body(body).send().await.unwrap();
        assert_eq!(resp.status(), 400, "{body}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn echo_with_client() {
    let config = ServerConfig { max_send_bytes: 65536, poll_buffer_bytes: 32768, ..stream_config() };
    let (server, url) = serve(config, App::default()).await;
    for stream in [false, true] {
        let mut conn = Connector::new(&url).prefer_stream(stream).connect().await.unwrap();
        assert_eq!(conn.response().stream_download(), stream);
        echo_check(&mut conn, 1 << 20, 10000).await;
        conn.close().await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(server.sessions().is_empty());
    assert_eq!(*server.app().reasons.lock().unwrap(), [DisconnectReason::ClientDelete; 2]);
}

#[tokio::test(flavor = "multi_thread")]
async fn yamux_both_directions() {
    let (_, url) = serve(stream_config(), App { yamux_open: true, ..App::default() }).await;
    for stream in [false, true] {
        let conn = Connector::new(&url).prefer_stream(stream).connect().await.unwrap();
        let sess = Session::server(conn);
        let mut st = sess.accept_stream().await.unwrap();
        let mut greeting = [0u8; 8];
        st.read_exact(&mut greeting).await.unwrap();
        assert_eq!(&greeting, b"greeting");
        echo_check(&mut st, 300_000, 7000).await;
        sess.close().await;
    }
}

#[tokio::test]
async fn authenticate() {
    let (_, url) = serve(ServerConfig::default(), App { auth: true, ..App::default() }).await;
    assert!(matches!(
        Connector::new(&url).auth_token("bad").connect().await,
        Err(Error::Unauthorized { status: 401, .. })
    ));
    let resp = reqwest::Client::new()
        .post(format!("{url}/tunnel/connect"))
        .header("Authorization", "Bearer forbidden")
        .body(r#"{"protocol_version":1}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
    assert_eq!(json_body(resp).await, json!({"error": "not you"}));
    let mut conn = Connector::new(&url).auth_token("good").meta("role", "mine").meta("x", "y").connect().await.unwrap();
    let meta: Vec<_> = conn.meta().iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    assert_eq!(meta, [("role", "server-chosen"), ("x", "y")]);
    echo_check(&mut conn, 1000, 100).await;
    conn.close().await;
}

#[tokio::test]
async fn on_connect_failure_discards_session() {
    let (server, url) = serve(ServerConfig::default(), App { fail_connect: true, ..App::default() }).await;
    let resp = reqwest::Client::new()
        .post(format!("{url}/tunnel/connect"))
        .body(r#"{"protocol_version":1}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 500);
    assert!(server.sessions().is_empty());
}

#[tokio::test]
async fn eviction() {
    let config = ServerConfig {
        poll_timeout: Duration::from_millis(200),
        session_timeout: Duration::from_millis(400),
        sweep_interval: Duration::from_millis(100),
        ..ServerConfig::default()
    };
    let (server, url) = serve(config, App::default()).await;
    let id = connect_raw(&url).await;
    let http = reqwest::Client::new();
    let poll = format!("{url}/tunnel/{id}/poll");
    for _ in 0..4 {
        assert_eq!(http.post(&poll).send().await.unwrap().status(), 204);
    }
    assert!(server.get(&id).is_some());
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(server.get(&id).is_none());
    assert_eq!(http.post(&poll).send().await.unwrap().status(), 404);
    assert_eq!(*server.app().reasons.lock().unwrap(), [DisconnectReason::Evicted]);
}

#[tokio::test]
async fn application_close() {
    let config = ServerConfig {
        poll_timeout: Duration::from_secs(5),
        session_timeout: Duration::from_secs(10),
        ..ServerConfig::default()
    };
    let (server, url) = serve(config, App::default()).await;
    let id = connect_raw(&url).await;
    let http = reqwest::Client::new();
    let poll = format!("{url}/tunnel/{id}/poll");
    let parked = tokio::spawn({
        let (http, poll) = (http.clone(), poll.clone());
        async move { http.post(&poll).send().await.unwrap().status() }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let s = server.get(&id).unwrap();
    assert_eq!(s.poll_in_flight(), 1);
    assert!(!server.close_if_idle(&s, DisconnectReason::ServerClose));
    s.close();
    assert_eq!(parked.await.unwrap(), 410);
    assert_eq!(http.post(&poll).send().await.unwrap().status(), 410);
    let del = format!("{url}/tunnel/{id}");
    assert_eq!(http.delete(&del).send().await.unwrap().status(), 200);
    assert_eq!(http.delete(&del).send().await.unwrap().status(), 404);
}

#[tokio::test]
async fn dropped_poll_keeps_downstream_bytes() {
    let config = ServerConfig {
        poll_timeout: Duration::from_secs(5),
        session_timeout: Duration::from_secs(10),
        ..ServerConfig::default()
    };
    let (server, url) = serve(config, App { hold: true, ..App::default() }).await;
    let id = connect_raw(&url).await;
    let poll = format!("{url}/tunnel/{id}/poll");
    let doomed = tokio::spawn({
        let poll = poll.clone();
        async move { reqwest::Client::new().post(&poll).send().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let s = server.get(&id).unwrap();
    assert_eq!(s.poll_in_flight(), 1);
    doomed.abort();
    let _ = doomed.await;
    for _ in 0..50 {
        if s.poll_in_flight() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(s.poll_in_flight(), 0, "the server did not notice the dropped poll");
    assert_eq!(server.app().dropped.load(Ordering::SeqCst), 1);
    let mut session = server.app().sessions.lock().unwrap().pop().unwrap();
    session.write_all(b"after").await.unwrap();
    let resp = reqwest::Client::new().post(&poll).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.bytes().await.unwrap().as_ref(), b"after");
}

#[tokio::test]
async fn oversized_upload_closes_session() {
    let (server, url) = serve(ServerConfig { max_send_bytes: 100, ..ServerConfig::default() }, App::default()).await;
    let id = connect_raw(&url).await;
    let http = reqwest::Client::new();
    let poll = format!("{url}/tunnel/{id}/poll");
    let send = |n: usize| http.post(&poll).header("X-Send-Only", "true").body(vec![b'x'; n]).send();
    assert_eq!(send(100).await.unwrap().status(), 200);
    assert_eq!(send(101).await.unwrap().status(), 413);
    assert_eq!(http.post(&poll).send().await.unwrap().status(), 404);
    assert_eq!(*server.app().reasons.lock().unwrap(), [DisconnectReason::ProtocolViolation]);
}

#[test]
fn config_check() {
    let bad = [
        ServerConfig { poll_timeout: Duration::from_secs(40), ..ServerConfig::default() },
        ServerConfig {
            heartbeat_interval: Duration::from_secs(30),
            stream_max_duration: Duration::from_secs(45),
            ..stream_config()
        },
        ServerConfig { max_send_bytes: 0, ..ServerConfig::default() },
    ];
    for c in bad {
        assert!(c.check().is_err(), "{c:?}");
    }
    assert!(stream_config().check().is_ok());
}

/// A send-stream leg answered at its End frame must leave the connection
/// reusable even though the body's last chunk arrives after the response.
#[tokio::test]
async fn send_stream_end_keeps_connection_alive() {
    let (_server, url) = serve(stream_config(), App::default()).await;
    let id = connect_raw(&url).await;
    let mut s = tokio::net::TcpStream::connect(url.trim_start_matches("http://")).await.unwrap();
    let chunk = |b: &[u8]| [format!("{:x}\r\n", b.len()).into_bytes(), b.to_vec(), b"\r\n".to_vec()].concat();
    let data = encode_frame(&Frame::new(FRAME_DATA, b"x".to_vec()));
    let end = encode_frame(&Frame::new(FRAME_END, Vec::new()));
    for _ in 0..2 {
        let head = format!(
            "POST /tunnel/{id}/poll HTTP/1.1\r\nHost: x\r\nX-Send-Stream: true\r\nTransfer-Encoding: chunked\r\n\r\n"
        );
        s.write_all(head.as_bytes()).await.unwrap();
        s.write_all(&chunk(&[data.clone(), end.clone()].concat())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        s.write_all(b"0\r\n\r\n").await.unwrap();
        let mut resp = Vec::new();
        while !resp.windows(4).any(|w| w == b"\r\n\r\n") {
            let mut buf = [0u8; 1024];
            let n = tokio::time::timeout(Duration::from_secs(5), s.read(&mut buf)).await.unwrap().unwrap();
            assert!(n > 0, "connection closed after {:?}", String::from_utf8_lossy(&resp));
            resp.extend_from_slice(&buf[..n]);
        }
        assert!(resp.starts_with(b"HTTP/1.1 200"), "{}", String::from_utf8_lossy(&resp));
    }
}

/// The status of a request whose chunked body is sent 200 ms after its
/// headers, read only once the whole body is written, as a proxy that
/// streams requests (httpx/h11) does.
async fn status_with_late_body(url: &str, path: &str, headers: &str, body: &[u8]) -> String {
    let mut s = tokio::net::TcpStream::connect(url.trim_start_matches("http://")).await.unwrap();
    let head = format!("POST {path} HTTP/1.1\r\nHost: x\r\n{headers}Transfer-Encoding: chunked\r\n\r\n");
    s.write_all(head.as_bytes()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut chunk = format!("{:x}\r\n", body.len()).into_bytes();
    chunk.extend_from_slice(body);
    chunk.extend_from_slice(b"\r\n");
    for part in [&chunk[..], b"0\r\n\r\n"] {
        if let Err(e) = s.write_all(part).await {
            return format!("write failed: {e}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut resp = Vec::new();
    let mut buf = [0u8; 512];
    loop {
        if let Some(end) = resp.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&resp[..end]).into_owned();
            let len: usize = head
                .lines()
                .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().to_string()))
                .map_or(0, |v| v.parse().unwrap());
            if resp.len() >= end + 4 + len {
                return head.lines().next().unwrap_or_default().to_string();
            }
        }
        match s.read(&mut buf).await {
            Ok(0) => return format!("closed after {} bytes", resp.len()),
            Ok(n) => resp.extend_from_slice(&buf[..n]),
            Err(e) => return format!("read failed after {} bytes: {e}", resp.len()),
        }
    }
}

/// An answer given before the request body arrived still reaches the
/// client: the unread body is drained rather than the connection reset
/// under the response.
#[tokio::test(flavor = "multi_thread")]
async fn early_answers_survive_a_late_body() {
    let (_server, url) = serve(ServerConfig { enable_resume: true, ..stream_config() }, App::default()).await;
    let unknown = "0123456789abcdef0123456789abcdef";
    let resume = br#"{"protocol_version":1,"recv_offset":0}"#;
    for _ in 0..3 {
        let st = status_with_late_body(&url, &format!("/tunnel/{unknown}/resume"), "", resume).await;
        assert_eq!(st, "HTTP/1.1 404 Not Found");
        let st =
            status_with_late_body(&url, &format!("/tunnel/{unknown}/poll"), "X-Send-Only: true\r\n", b"data").await;
        assert_eq!(st, "HTTP/1.1 404 Not Found");
    }
}
