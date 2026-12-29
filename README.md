# pollmux-rs

Rust implementation of the [pollmux wire protocol](https://github.com/DiamondGo/pollmux-spec):
a tokio client and server for a reliable byte stream over HTTP, and a
yamux session compatible with the Go reference implementation,
[pollmux](https://github.com/DiamondGo/pollmux).

Status: 0.2.4, implementing every conformance level; the API may still change before 1.0.

## Conformance

| Level ([PROTOCOL.md §18](https://github.com/DiamondGo/pollmux-spec/blob/main/PROTOCOL.md#18-conformance-levels)) | Client | Server |
|---|---|---|
| L0: connect, batch upload and download, DELETE | yes | yes |
| L1: streamed download | yes (`prefer_stream(true)`) | yes (`PollMode::Stream`) |
| L2: streamed upload and probe | yes (`upload_stream_preference`, default auto: probe, then fall back) | yes (`PollMode::Stream`) |
| L3: WebSocket | yes (`prefer_websocket(true)`) | yes (`enable_websocket`) |
| L4: resumable sessions, including batch resume | yes (`prefer_resume(true)`) | yes (`enable_resume`, `resume_grace`) |

The server decides each level (§6), and a peer that does not offer one
falls back, so both ends work with any other implementation. A resumable
client re-attaches after a dropped connection within the server's resume
grace and replays unacknowledged bytes, keeping the session and its streams.

yamux: both opening and accepting streams, per
[YAMUX_PROFILE.md](https://github.com/DiamondGo/pollmux-spec/blob/main/YAMUX_PROFILE.md).
The implementation never sends Pings and uses the fixed 256 KiB window.

## Usage

Requires Rust 1.88 or later and a tokio runtime.

```toml
[dependencies]
pollmux = { git = "https://github.com/DiamondGo/pollmux-rs", tag = "v0.2.4" }
```

```rust
use pollmux::Connector;
use pollmux::yamux::Session;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let conn = Connector::new("https://broker.example.com")
        .meta("role", "consumer")
        .prefer_stream(true)
        .prefer_websocket(true)
        .prefer_resume(true)
        .connect()
        .await?;
    let status = conn.status();             // keep a handle; the session owns conn
    let sess = Session::client(conn);       // this end opens streams
    let mut st = sess.open_stream().await?;
    st.write_all(b"hello").await?;
    st.shutdown().await?;                   // half-close; keep reading
    let mut reply = Vec::new();
    st.read_to_end(&mut reply).await?;
    sess.close().await;                     // shuts down conn, which DELETEs the session
    println!("{:?}", status.ended());
    Ok(())
}
```

`Conn` and `yamux::Stream` are tokio `AsyncRead + AsyncWrite`.

- Use `Session::server(conn)` and `sess.accept_stream()` on the end that
  accepts streams.
- Shutting down a yamux stream's write side is a half-close. Dropping a
  stream that is not closed in both directions resets it.
- pollmux itself has no half-close: shutting down a `Conn` (or calling
  `Conn::close`) ends the session and DELETEs it, and so does dropping it.
- `ConnStatus::transport_failed()` is true when the session ended for any
  reason other than this side closing it. Callers that reconnect should back
  off in that case ([PROTOCOL.md §19](https://github.com/DiamondGo/pollmux-spec/blob/main/PROTOCOL.md#19-non-wire-recommended-client-behaviour)).

### Server

The `server` feature adds `pollmux::server`, on [axum](https://docs.rs/axum)
(see the module documentation for a complete example):

```rust
let server = Server::new(ServerConfig { poll_mode: PollMode::Stream, ..Default::default() }, MyApp)?;
let _sweeper = server.spawn_sweeper();
axum::serve(listener, server.router("/tunnel")).await?;
```

`axum::serve` leaves Nagle's algorithm on. With WebSocket enabled, set
`TCP_NODELAY` through `axum::serve::ListenerExt::tap_io`; otherwise small
frames wait on delayed ACKs and throughput drops roughly tenfold.

`MyApp` implements `Application`: `on_connect` takes each new
`ServerSession`, a tokio `AsyncRead + AsyncWrite` that yamux runs on like a
`Conn`; `authenticate`, `on_poll`, `on_poll_dropped` and `on_disconnect` are
optional. `Server::close_session` and `close_if_idle` end sessions from the
application. A poll whose connection drops is cancelled without losing the
downstream bytes it was waiting for.

The `pollmux-testserver` binary (`cargo run --features server --bin
pollmux-testserver`) packages the server for black-box tests with the Go
reference's `pollmux-testserver` flags.

## Specification and tests

[spec/SPEC_VERSION](spec/SPEC_VERSION) pins the pollmux-spec revision this
implements; [spec/vectors/](spec/vectors/) is a copy of its vectors,
refreshed with `scripts/sync-spec.sh` (CI checks it is current).

```sh
cargo test --features server                 # vectors, yamux, mock-server and server tests
POLLMUX_SRC=../pollmux cargo test --features server   # plus interop with the Go server

# the Go conformance suite and Go client against this server
cargo build --features server --bin pollmux-testserver
cd ../pollmux && POLLMUX_CONFORMANCE_SERVER=$OLDPWD/target/debug/pollmux-testserver \
    POLLMUX_CONFORMANCE_OFFERS=websocket,resume go test -run 'Conformance|External' .
```

The interop tests run the Go reference server, `pollmux-testserver`, built
from a pollmux checkout (`POLLMUX_SRC`) or given as a binary
(`POLLMUX_TESTSERVER`). Without either they pass without running.

## License

[MITNC-1.0](LICENSE).
