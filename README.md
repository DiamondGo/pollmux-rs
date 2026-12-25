# pollmux-rs

Rust implementation of the [pollmux wire protocol](https://github.com/DiamondGo/pollmux-spec):
a tokio client for a reliable byte stream over HTTP, and a yamux session
compatible with the Go reference implementation,
[pollmux](https://github.com/DiamondGo/pollmux).

Status: in development; pre-release.

## Conformance

| Level ([PROTOCOL.md §18](https://github.com/DiamondGo/pollmux-spec/blob/main/PROTOCOL.md#18-conformance-levels)) | |
|---|---|
| L0: connect, batch upload and download, DELETE | yes |
| L1: streamed download | yes (`prefer_stream(true)`) |
| L2: streamed upload and probe | no |
| L3: WebSocket | no |
| L4: resumable sessions | no |

Levels not implemented are simply not requested, and every pollmux server
falls back to them, so this client works with any server, including one
configured for stream, WebSocket or resume.

yamux: both opening and accepting streams, per
[YAMUX_PROFILE.md](https://github.com/DiamondGo/pollmux-spec/blob/main/YAMUX_PROFILE.md).
The implementation never sends Pings and uses the fixed 256 KiB window.

There is no server.

## Usage

Requires Rust 1.88 or later and a tokio runtime.

```toml
[dependencies]
pollmux = { git = "https://github.com/DiamondGo/pollmux-rs" }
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

## Specification and tests

[spec/SPEC_VERSION](spec/SPEC_VERSION) pins the pollmux-spec revision this
implements; [spec/vectors/](spec/vectors/) is a copy of its vectors,
refreshed with `scripts/sync-spec.sh` (CI checks it is current).

```sh
cargo test                                   # vectors, yamux scenarios, mock-server tests
POLLMUX_SRC=../pollmux cargo test            # plus interop with the Go server
```

The interop tests run the Go reference server, `pollmux-testserver`, built
from a pollmux checkout (`POLLMUX_SRC`) or given as a binary
(`POLLMUX_TESTSERVER`). Without either they pass without running.

## License

[MITNC-1.0](LICENSE).
