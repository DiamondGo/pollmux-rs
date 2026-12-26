//! Client behaviour the reference server cannot provoke, against a scripted
//! HTTP server: redirects, 426, rejected limits, exact request headers, Gone.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use pollmux::{Connector, Ended, Error};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
struct Req {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Req {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

type Handler = Arc<dyn Fn(&Req) -> (u16, Vec<(&'static str, String)>, Vec<u8>) + Send + Sync>;

struct Mock {
    url: String,
    reqs: Arc<Mutex<Vec<Req>>>,
}

impl Mock {
    async fn start(handler: Handler) -> Mock {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let reqs = Arc::new(Mutex::new(Vec::new()));
        let log = reqs.clone();
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                let (handler, log) = (handler.clone(), log.clone());
                tokio::spawn(async move {
                    let (r, mut w) = sock.into_split();
                    let mut r = BufReader::new(r);
                    let mut line = String::new();
                    r.read_line(&mut line).await.unwrap();
                    let mut parts = line.split_whitespace();
                    let (method, path) = (parts.next().unwrap().to_string(), parts.next().unwrap().to_string());
                    let mut headers = Vec::new();
                    loop {
                        line.clear();
                        r.read_line(&mut line).await.unwrap();
                        let Some((k, v)) = line.trim_end().split_once(':') else { break };
                        headers.push((k.trim().to_string(), v.trim().to_string()));
                    }
                    let mut req = Req { method, path, headers, body: Vec::new() };
                    let len: usize = req.header("content-length").map_or(0, |v| v.parse().unwrap());
                    req.body.resize(len, 0);
                    r.read_exact(&mut req.body).await.unwrap();
                    log.lock().unwrap().push(req.clone());
                    let (status, extra, body) = handler(&req);
                    let mut head =
                        format!("HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n", body.len());
                    for (k, v) in extra {
                        head += &format!("{k}: {v}\r\n");
                    }
                    head += "\r\n";
                    let _ = w.write_all(head.as_bytes()).await;
                    let _ = w.write_all(&body).await;
                    let _ = w.shutdown().await;
                });
            }
        });
        Mock { url, reqs }
    }

    fn reqs(&self) -> Vec<Req> {
        self.reqs.lock().unwrap().clone()
    }
}

fn connect_ok(extra: Value) -> Vec<u8> {
    let mut v = json!({
        "session_id": "s1",
        "protocol_version": 1,
        "limits": {"max_send_bytes": 65536, "poll_timeout_ms": 30000, "session_timeout_ms": 60000},
    });
    for (k, val) in extra.as_object().unwrap() {
        v[k] = val.clone();
    }
    v.to_string().into_bytes()
}

#[tokio::test]
async fn redirect_is_unauthorized_and_not_followed() {
    let mock = Mock::start(Arc::new(|_| (302, vec![("Location", "/login".into())], Vec::new()))).await;
    let err = Connector::new(&mock.url).connect().await.unwrap_err();
    assert!(matches!(err, Error::Unauthorized { status: 302, .. }), "{err}");
    assert_eq!(mock.reqs().len(), 1);
}

#[tokio::test]
async fn upgrade_required_is_a_version_error() {
    let mock = Mock::start(Arc::new(|_| (426, vec![], b"unsupported protocol_version".to_vec()))).await;
    let err = Connector::new(&mock.url).connect().await.unwrap_err();
    assert!(matches!(err, Error::ProtocolVersion(_)), "{err}");
}

#[tokio::test]
async fn rejected_response_deletes_the_session() {
    let mock = Mock::start(Arc::new(|r| match r.method.as_str() {
        "POST" => (200, vec![], connect_ok(json!({"limits": {"poll_timeout_ms": 1000, "session_timeout_ms": 2000}}))),
        _ => (200, vec![], Vec::new()),
    }))
    .await;
    let err = Connector::new(&mock.url).connect().await.unwrap_err();
    assert!(matches!(err, Error::Protocol(_)), "{err}");
    let reqs = mock.reqs();
    assert_eq!((reqs[1].method.as_str(), reqs[1].path.as_str()), ("DELETE", "/tunnel/s1"));
}

#[tokio::test]
async fn poll_interval_must_leave_room_below_session_timeout() {
    let mock = Mock::start(Arc::new(|r| match r.method.as_str() {
        "POST" => (200, vec![], connect_ok(json!({}))),
        _ => (200, vec![], Vec::new()),
    }))
    .await;
    let err = Connector::new(&mock.url).poll_interval(Duration::from_secs(30)).connect().await.unwrap_err();
    assert!(matches!(err, Error::Protocol(_)), "{err}");
    assert_eq!(mock.reqs().last().unwrap().method, "DELETE");
}

#[tokio::test]
async fn requests_and_gone_frame() {
    let mock = Mock::start(Arc::new(|r| match r.path.as_str() {
        "/pfx/connect" => (
            200,
            vec![],
            connect_ok(json!({
                "poll_mode": "stream",
                "meta": {"hello": "world"},
                "limits": {"max_send_bytes": 65536, "poll_timeout_ms": 30000, "session_timeout_ms": 60000,
                           "heartbeat_interval_ms": 1000, "stream_max_duration_ms": 5000},
            })),
        ),
        "/pfx/s1/poll" if r.header("X-Receive-Only").is_some() => {
            (200, vec![], hex::decode("01000000026869".to_owned() + "0400000000").unwrap())
        }
        _ => (200, vec![], Vec::new()),
    }))
    .await;
    let mut conn = Connector::new(format!("{}/", mock.url))
        .path_prefix("pfx/")
        .auth_token("tok")
        .meta("role", "consumer")
        .prefer_stream(true)
        .local_health(|| false)
        .connect()
        .await
        .unwrap();
    assert_eq!(conn.meta().get("hello").map(String::as_str), Some("world"));
    let mut got = Vec::new();
    conn.read_to_end(&mut got).await.unwrap();
    assert_eq!(got, b"hi");
    assert_eq!(conn.status().wait().await, Ended::Failed);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let reqs = mock.reqs();
    let connect = &reqs[0];
    assert_eq!(connect.header("Authorization"), Some("Bearer tok"));
    assert_eq!(connect.header("Content-Type"), Some("application/json"));
    let body: Value = serde_json::from_slice(&connect.body).unwrap();
    assert_eq!(
        body,
        json!({"protocol_version": 1, "meta": {"role": "consumer"}, "prefer_stream_mode": true, "prefer_stream_upload": true})
    );

    let polls: Vec<&Req> = reqs.iter().filter(|r| r.path == "/pfx/s1/poll").collect();
    assert_eq!(polls.len(), 1, "no leg may follow Gone: {polls:?}");
    assert_eq!(polls[0].header("X-Receive-Only"), Some("true"));
    assert_eq!(polls[0].header("X-Send-Only"), None);
    assert_eq!(polls[0].header("X-Local-Health"), Some("down"));
    assert_eq!(polls[0].header("Authorization"), Some("Bearer tok"));
    assert!(polls[0].body.is_empty());
}

#[tokio::test]
async fn upload_requests() {
    let mock = Mock::start(Arc::new(|r| match r.path.as_str() {
        "/tunnel/connect" => (
            200,
            vec![],
            connect_ok(json!({"limits": {
            "max_send_bytes": 1000, "poll_timeout_ms": 30000, "session_timeout_ms": 60000}})),
        ),
        _ => (204, vec![], Vec::new()),
    }))
    .await;
    let mut conn =
        Connector::new(&mock.url).max_send_chunk(700).poll_interval(Duration::from_millis(20)).connect().await.unwrap();
    let data: Vec<u8> = (0..5000u32).map(|i| (i % 251) as u8).collect();
    conn.write_all(&data).await.unwrap();
    let uploads =
        |reqs: &[Req]| -> Vec<Req> { reqs.iter().filter(|r| r.header("X-Send-Only").is_some()).cloned().collect() };
    for _ in 0..100 {
        if uploads(&mock.reqs()).iter().map(|r| r.body.len()).sum::<usize>() >= data.len() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    conn.close().await;

    let reqs = mock.reqs();
    let ups = uploads(&reqs);
    assert!(ups.iter().all(|r| r.header("X-Send-Only") == Some("true")
        && r.header("X-Receive-Only").is_none()
        && r.header("Content-Type") == Some("application/octet-stream")
        && r.body.len() <= 700));
    let sent: Vec<u8> = ups.iter().flat_map(|r| r.body.clone()).collect();
    assert!(sent == data, "uploaded {} of {} bytes, or out of order", sent.len(), data.len());
    assert_eq!(reqs.last().unwrap().method, "DELETE");
}
