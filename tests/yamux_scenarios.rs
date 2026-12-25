//! yamux.json scenarios, with this yamux in the reference's place.
//!
//! The scenarios record the reference's bytes on the wire. Here the harness
//! plays the peer, and this implementation must produce exactly what the
//! reference produced (pollmux-spec vectors/README.md, use 2).

use std::path::PathBuf;
use std::time::Duration;

use pollmux::yamux::{Session, Stream};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::time::timeout;

const STEP_TIMEOUT: Duration = Duration::from_secs(5);

fn scenarios() -> Vec<Value> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("spec/vectors/yamux.json");
    let v: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    v["scenarios"].as_array().unwrap().clone()
}

async fn step(
    op: &str,
    s: &Value,
    want: &[u8],
    peer: &mut DuplexStream,
    session: &Session,
    stream: &mut Option<Stream>,
) {
    match op {
        "send" => {
            let mut b = want.to_vec();
            b.resize(want.len() + s["filler_zeros"].as_u64().unwrap_or(0) as usize, 0);
            peer.write_all(&b).await.unwrap();
        }
        "expect" => {
            let mut got = vec![0; want.len()];
            peer.read_exact(&mut got).await.unwrap();
            assert_eq!(hex::encode(got), hex::encode(want));
        }
        "expect_closed" => {
            let mut got = Vec::new();
            peer.read_to_end(&mut got).await.unwrap();
            assert!(got.is_empty() || got == want, "got {}", hex::encode(got));
        }
        "ref_accept" => *stream = Some(session.accept_stream().await.unwrap()),
        "ref_open" => *stream = Some(session.open_stream().await.unwrap()),
        "ref_open_fails" => assert!(session.open_stream().await.is_err()),
        "ref_write" => stream.as_mut().unwrap().write_all(want).await.unwrap(),
        "ref_read" => {
            let mut got = vec![0; want.len()];
            stream.as_mut().unwrap().read_exact(&mut got).await.unwrap();
            assert_eq!(got, want);
        }
        "ref_read_zeros" => {
            let mut got = vec![1; s["count"].as_u64().unwrap() as usize];
            stream.as_mut().unwrap().read_exact(&mut got).await.unwrap();
            assert!(got.iter().all(|&b| b == 0));
        }
        "ref_read_eof" => {
            let mut b = [0u8; 16];
            assert_eq!(stream.as_mut().unwrap().read(&mut b).await.unwrap(), 0);
        }
        "ref_read_reset" => {
            let mut b = [0u8; 16];
            assert!(stream.as_mut().unwrap().read(&mut b).await.is_err());
        }
        "ref_close" => stream.as_mut().unwrap().shutdown().await.unwrap(),
        _ => panic!("unknown op {op}"),
    }
}

async fn run(sc: &Value) {
    let (ours, mut peer) = tokio::io::duplex(1 << 20);
    let session = Session::new(ours, sc["reference_role"] == "client");
    let mut stream = None;
    for (i, s) in sc["steps"].as_array().unwrap().iter().enumerate() {
        let op = s["op"].as_str().unwrap();
        let want = hex::decode(s["hex"].as_str().unwrap_or("")).unwrap();
        timeout(STEP_TIMEOUT, step(op, s, &want, &mut peer, &session, &mut stream))
            .await
            .unwrap_or_else(|_| panic!("{} step {i} {op}: timed out", sc["name"]));
    }
    session.close().await;
}

#[tokio::test]
async fn all_scenarios() {
    let scs = scenarios();
    assert!(!scs.is_empty());
    for sc in &scs {
        let name = sc["name"].as_str().unwrap().to_string();
        let sc = sc.clone();
        tokio::spawn(async move { run(&sc).await }).await.unwrap_or_else(|e| panic!("scenario {name}: {e}"));
        eprintln!("ok {name}");
    }
}
