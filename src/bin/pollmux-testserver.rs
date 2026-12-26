//! pollmux-testserver: this crate's server packaged for black-box tests.
//!
//! Takes the Go reference's pollmux-testserver flags, prints one line,
//! "LISTEN http://host:port", once it accepts connections, and serves until
//! killed. -mode:
//!
//! - raw: echo every byte of the session back; with -close-on, a read that
//!   contains the marker closes the session instead.
//! - yamux-echo: run a yamux server session and echo every stream.
//! - yamux-open: run a yamux client session, open one stream, write
//!   -greeting on it, then echo it.
//!

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::time::Duration;

use axum::http::HeaderMap;
use pollmux::server::{Application, ConnectRequest, PollMode, Server, ServerConfig, ServerSession, StatusError};
use pollmux::yamux::{Session, Stream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Raw,
    YamuxEcho,
    YamuxOpen,
}

struct Args {
    listen: String,
    prefix: String,
    mode: Mode,
    greeting: String,
    close_on: String,
    config: ServerConfig,
    token: String,
    verbose: bool,
}

/// Parses a Go time.Duration string ("1.5s", "1m30s", "200ms", "0").
fn parse_duration(text: &str) -> Result<Duration, String> {
    let bad = || format!("invalid duration {text:?}");
    let s = text.strip_prefix('+').unwrap_or(text);
    if s.starts_with('-') {
        return Err(format!("negative duration {text:?}"));
    }
    if s == "0" {
        return Ok(Duration::ZERO);
    }
    if s.is_empty() {
        return Err(bad());
    }
    let mut total = 0f64;
    let mut rest = s;
    while !rest.is_empty() {
        let num_len = rest.find(|c: char| !(c.is_ascii_digit() || c == '.')).ok_or_else(bad)?;
        let num: f64 = rest[..num_len].parse().map_err(|_| bad())?;
        rest = &rest[num_len..];
        let unit_len = rest.find(|c: char| c.is_ascii_digit() || c == '.').unwrap_or(rest.len());
        let scale = match &rest[..unit_len] {
            "ns" => 1e-9,
            "us" | "µs" | "μs" => 1e-6,
            "ms" => 1e-3,
            "s" => 1.0,
            "m" => 60.0,
            "h" => 3600.0,
            _ => return Err(bad()),
        };
        total += num * scale;
        rest = &rest[unit_len..];
    }
    Ok(Duration::from_secs_f64(total))
}

fn parse_bool(text: &str) -> Result<bool, String> {
    match text {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok(false),
        _ => Err(format!("invalid boolean {text:?}")),
    }
}

const USAGE: &str = "usage: pollmux-testserver [-listen addr] [-prefix /tunnel] [-mode raw|yamux-echo|yamux-open]
  [-greeting text] [-close-on marker] [-poll-mode batch|stream] [-token t] [-poll-timeout d]
  [-session-timeout d] [-poll-buffer n] [-max-send n] [-heartbeat d] [-stream-max-duration d]
  [-websocket] [-resume] [-resume-grace d] [-v]";

fn parse_args(argv: impl IntoIterator<Item = String>) -> Result<Args, String> {
    let mut a = Args {
        listen: "127.0.0.1:0".into(),
        prefix: "/tunnel".into(),
        mode: Mode::YamuxEcho,
        greeting: "hello\n".into(),
        close_on: String::new(),
        config: ServerConfig::default(),
        token: String::new(),
        verbose: false,
    };
    let mut argv = argv.into_iter();
    while let Some(arg) = argv.next() {
        let name = arg
            .strip_prefix("--")
            .or_else(|| arg.strip_prefix('-'))
            .ok_or_else(|| format!("unexpected argument {arg:?}\n{USAGE}"))?;
        let (name, inline) = match name.split_once('=') {
            Some((n, v)) => (n, Some(v.to_string())),
            None => (name, None),
        };
        if matches!(name, "websocket" | "resume" | "v") {
            let on = inline.as_deref().map(parse_bool).transpose()?.unwrap_or(true);
            match name {
                "v" => a.verbose = on,
                "websocket" => a.config.enable_websocket = on,
                _ => a.config.enable_resume = on,
            }
            continue;
        }
        let value = match inline {
            Some(v) => v,
            None => argv.next().ok_or_else(|| format!("flag needs an argument: -{name}"))?,
        };
        let dur = |v: &str| parse_duration(v);
        let num = |v: &str| v.parse::<usize>().map_err(|_| format!("invalid value {v:?} for -{name}"));
        let cfg = &mut a.config;
        match name {
            "listen" => a.listen = value,
            "prefix" => a.prefix = value,
            "mode" => {
                a.mode = match value.as_str() {
                    "raw" => Mode::Raw,
                    "yamux-echo" => Mode::YamuxEcho,
                    "yamux-open" => Mode::YamuxOpen,
                    _ => return Err(format!("unknown -mode {value:?}")),
                }
            }
            "greeting" => a.greeting = value,
            "close-on" => a.close_on = value,
            "poll-mode" => {
                cfg.poll_mode = match value.as_str() {
                    "batch" => PollMode::Batch,
                    "stream" => PollMode::Stream,
                    _ => return Err(format!("-poll-mode {value:?}: only batch and stream are implemented")),
                }
            }
            "token" => a.token = value,
            "poll-timeout" | "session-timeout" | "heartbeat" | "stream-max-duration" | "resume-grace" => {
                let d = dur(&value)?;
                if !d.is_zero() {
                    match name {
                        "poll-timeout" => cfg.poll_timeout = d,
                        "session-timeout" => cfg.session_timeout = d,
                        "heartbeat" => cfg.heartbeat_interval = d,
                        "stream-max-duration" => cfg.stream_max_duration = d,
                        _ => cfg.resume_grace = d,
                    }
                }
            }
            "poll-buffer" | "max-send" => {
                let n = num(&value)?;
                if n > 0 {
                    if name == "poll-buffer" {
                        cfg.poll_buffer_bytes = n;
                    } else {
                        cfg.max_send_bytes = n;
                    }
                }
            }
            _ => return Err(format!("flag provided but not defined: -{name}\n{USAGE}")),
        }
    }
    if a.token.is_empty() {
        a.token = std::env::var("POLLMUX_TOKEN").unwrap_or_default();
    }
    Ok(a)
}

struct TestApp {
    mode: Mode,
    greeting: String,
    close_on: Vec<u8>,
    token: String,
}

async fn echo(mut st: Stream) {
    let mut buf = vec![0u8; 64 << 10];
    loop {
        match st.read(&mut buf).await {
            Ok(n) if n > 0 => {
                if st.write_all(&buf[..n]).await.is_err() {
                    return;
                }
            }
            _ => break,
        }
    }
    let _ = st.shutdown().await;
}

async fn raw(mut s: ServerSession, marker: Vec<u8>) {
    let mut buf = vec![0u8; 64 << 10];
    loop {
        match s.read(&mut buf).await {
            Ok(n) if n > 0 => {
                if !marker.is_empty() && buf[..n].windows(marker.len()).any(|w| w == marker) {
                    break;
                }
                if s.write_all(&buf[..n]).await.is_err() {
                    break;
                }
            }
            _ => break,
        }
    }
    s.handle().close();
}

impl Application for TestApp {
    async fn authenticate(
        &self,
        headers: &HeaderMap,
        _request: &ConnectRequest,
    ) -> Result<BTreeMap<String, String>, StatusError> {
        if !self.token.is_empty() {
            let want = format!("Bearer {}", self.token);
            let got = headers.get("authorization").map(|v| v.as_bytes()).unwrap_or_default();
            if !constant_time_eq(got, want.as_bytes()) {
                return Err(StatusError::new(401, "bad token"));
            }
        }
        Ok(BTreeMap::new())
    }

    async fn on_connect(&self, session: ServerSession) -> Result<(), String> {
        match self.mode {
            Mode::Raw => {
                tokio::spawn(raw(session, self.close_on.clone()));
            }
            Mode::YamuxEcho => {
                tokio::spawn(async move {
                    let handle = session.handle();
                    let sess = Session::server(session);
                    while let Ok(st) = sess.accept_stream().await {
                        tokio::spawn(echo(st));
                    }
                    sess.close().await;
                    handle.close();
                });
            }
            Mode::YamuxOpen => {
                let greeting = self.greeting.clone().into_bytes();
                tokio::spawn(async move {
                    let handle = session.handle();
                    let sess = Session::client(session);
                    if let Ok(mut st) = sess.open_stream().await
                        && st.write_all(&greeting).await.is_ok()
                    {
                        echo(st).await;
                        sess.closed().await;
                    }
                    sess.close().await;
                    handle.close();
                });
            }
        }
        Ok(())
    }
}

struct StderrLogger;

impl log::Log for StderrLogger {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        if record.target().starts_with("pollmux") {
            eprintln!("{} {}: {}", record.level(), record.target(), record.args());
        }
    }

    fn flush(&self) {}
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn serve(a: Args) -> Result<(), String> {
    let app = TestApp { mode: a.mode, greeting: a.greeting, close_on: a.close_on.into_bytes(), token: a.token };
    let server = Server::new(a.config, app)?;
    let _sweeper = server.spawn_sweeper();
    let listener = tokio::net::TcpListener::bind(&a.listen).await.map_err(|e| e.to_string())?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    println!("LISTEN http://{addr}");
    let router = server.router(&a.prefix);
    let listener = axum::serve::ListenerExt::tap_io(listener, |tcp| {
        let _ = tcp.set_nodelay(true);
    });
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = async { match term.as_mut() { Some(t) => { t.recv().await; } None => std::future::pending().await } } => {}
            }
        })
        .await
        .map_err(|e| e.to_string())?;
    server.close_all();
    Ok(())
}

fn main() -> ExitCode {
    let a = match parse_args(std::env::args().skip(1)) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("pollmux-testserver: {e}");
            return ExitCode::from(2);
        }
    };
    if let Err(e) = a.config.check() {
        eprintln!("pollmux-testserver: {e}");
        return ExitCode::from(2);
    }
    if a.verbose && log::set_logger(&StderrLogger).is_ok() {
        log::set_max_level(log::LevelFilter::Debug);
    }
    let rt = match tokio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("pollmux-testserver: {e}");
            return ExitCode::FAILURE;
        }
    };
    match rt.block_on(serve(a)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("pollmux-testserver: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        for (text, ms) in [("0", 0), ("200ms", 200), ("1.5s", 1500), ("1m30s", 90_000), ("2h", 7_200_000)] {
            assert_eq!(parse_duration(text).unwrap(), Duration::from_millis(ms), "{text}");
        }
        assert_eq!(parse_duration("10us").unwrap(), Duration::from_micros(10));
        for text in ["", "1", "s", "1x", "1s2", " 1s", "-1s"] {
            assert!(parse_duration(text).is_err(), "{text:?}");
        }
    }

    #[test]
    fn flags() {
        let args = |v: &[&str]| parse_args(v.iter().map(|s| s.to_string()));
        let a = args(&["-mode", "raw", "--poll-mode=stream", "-heartbeat", "200ms", "-max-send=100", "-v"]).unwrap();
        assert!(a.mode == Mode::Raw && a.verbose);
        assert_eq!(a.config.poll_mode, PollMode::Stream);
        assert_eq!(a.config.heartbeat_interval, Duration::from_millis(200));
        assert_eq!(a.config.max_send_bytes, 100);
        assert!(args(&["-websocket"]).unwrap().config.enable_websocket);
        assert!(args(&["-resume=false"]).is_ok());
        assert!(args(&["-nope", "x"]).is_err());
        assert!(args(&["-listen"]).is_err());
    }
}
