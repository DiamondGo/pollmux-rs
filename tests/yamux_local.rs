//! This yamux against itself: behaviour beyond the recorded scenarios.

use std::time::Duration;

use pollmux::yamux::{Error, Session};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

fn pair() -> (Session, Session) {
    let (a, b) = tokio::io::duplex(64 << 10);
    (Session::client(a), Session::server(b))
}

#[tokio::test]
async fn half_close_both_ways() {
    let (c, s) = pair();
    let mut a = c.open_stream().await.unwrap();
    a.write_all(b"ping").await.unwrap();
    a.shutdown().await.unwrap();
    let mut b = s.accept_stream().await.unwrap();
    let mut got = Vec::new();
    b.read_to_end(&mut got).await.unwrap();
    assert_eq!(got, b"ping");
    b.write_all(b"pong").await.unwrap();
    b.shutdown().await.unwrap();
    got.clear();
    a.read_to_end(&mut got).await.unwrap();
    assert_eq!(got, b"pong");
    assert!(a.write_all(b"x").await.is_err());
}

#[tokio::test]
async fn window_backpressure_with_slow_reader() {
    let (c, s) = pair();
    let data: Vec<u8> = (0..3_000_000u32).map(|i| (i * 7) as u8).collect();
    let want = data.clone();
    let writer = tokio::spawn(async move {
        let mut a = c.open_stream().await.unwrap();
        a.write_all(&data).await.unwrap();
        a.shutdown().await.unwrap();
        (c, a)
    });
    let mut b = s.accept_stream().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!writer.is_finished(), "writer must block once the window is used");
    let mut got = Vec::new();
    let mut buf = vec![0; 10000];
    loop {
        let n = b.read(&mut buf).await.unwrap();
        if n == 0 {
            break;
        }
        got.extend_from_slice(&buf[..n]);
    }
    assert!(got == want);
    writer.await.unwrap();
}

#[tokio::test]
async fn dropping_an_open_stream_resets_it() {
    let (c, s) = pair();
    let a = c.open_stream().await.unwrap();
    let mut b = s.accept_stream().await.unwrap();
    drop(a);
    let mut buf = [0u8; 4];
    let err = timeout(Duration::from_secs(5), b.read(&mut buf)).await.unwrap().unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::ConnectionReset);
}

#[tokio::test]
async fn closing_the_session_ends_streams_and_peer() {
    let (c, s) = pair();
    let mut a = c.open_stream().await.unwrap();
    let mut b = s.accept_stream().await.unwrap();
    c.close().await;
    assert!(c.is_closed());
    timeout(Duration::from_secs(5), s.closed()).await.unwrap();
    let mut buf = [0u8; 4];
    assert_eq!(b.read(&mut buf).await.unwrap(), 0);
    assert_eq!(a.read(&mut buf).await.unwrap(), 0);
    assert!(a.write_all(b"x").await.is_err());
    assert_eq!(c.open_stream().await.unwrap_err(), Error::SessionClosed);
    assert_eq!(s.accept_stream().await.unwrap_err(), Error::SessionClosed);
}

#[tokio::test]
async fn dropping_the_session_closes_it() {
    let (c, s) = pair();
    drop(c);
    timeout(Duration::from_secs(5), s.closed()).await.unwrap();
}

#[tokio::test]
async fn go_away_refuses_new_streams() {
    let (c, s) = pair();
    s.go_away().await.unwrap();
    let mut a = c.open_stream().await.unwrap();
    for _ in 0..100 {
        if c.open_stream().await.is_err() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(c.open_stream().await.unwrap_err(), Error::RemoteGoAway);
    a.write_all(b"still works").await.unwrap();
    let mut b = s.accept_stream().await.unwrap();
    let mut got = [0u8; 11];
    b.read_exact(&mut got).await.unwrap();
    assert_eq!(&got, b"still works");
}

#[tokio::test]
async fn many_concurrent_streams() {
    let (c, s) = pair();
    let server = tokio::spawn(async move {
        while let Ok(mut st) = s.accept_stream().await {
            tokio::spawn(async move {
                let mut buf = Vec::new();
                st.read_to_end(&mut buf).await.unwrap();
                st.write_all(&buf).await.unwrap();
                st.shutdown().await.unwrap();
            });
        }
    });
    let mut set = tokio::task::JoinSet::new();
    for i in 0..64u32 {
        let c = c.clone();
        set.spawn(async move {
            let data: Vec<u8> = (0..(i * 5000)).map(|j| (i + j) as u8).collect();
            let mut st = c.open_stream().await.unwrap();
            st.write_all(&data).await.unwrap();
            st.shutdown().await.unwrap();
            let mut got = Vec::new();
            st.read_to_end(&mut got).await.unwrap();
            assert!(got == data);
        });
    }
    while let Some(r) = timeout(Duration::from_secs(20), set.join_next()).await.unwrap() {
        r.unwrap();
    }
    c.close().await;
    server.await.unwrap();
}
