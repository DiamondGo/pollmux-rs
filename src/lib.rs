//! Rust implementation of the [pollmux wire protocol](https://github.com/DiamondGo/pollmux-spec).
//!
//! - [`client`]: a reliable byte stream over HTTP (conformance levels L0–L4:
//!   streamed download and upload, WebSocket, resumable sessions).
//! - [`yamux`]: a yamux session compatible with the Go reference, per the
//!   spec's YAMUX_PROFILE.md, over any tokio byte stream.
//! - [`protocol`]: frames, connect responses and other wire definitions.
//! - `server` (feature `server`): a pollmux server on axum (levels L0–L4).
//!
//! ```no_run
//! use pollmux::Connector;
//! use pollmux::yamux::Session;
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let conn = Connector::new("https://broker.example.com").meta("role", "consumer").prefer_stream(true).connect().await?;
//! let status = conn.status();
//! let sess = Session::client(conn);
//! let mut st = sess.open_stream().await?;
//! st.write_all(b"hello").await?;
//! st.shutdown().await?;
//! let mut reply = Vec::new();
//! st.read_to_end(&mut reply).await?;
//! sess.close().await;
//! assert!(!status.transport_failed());
//! # Ok(())
//! # }
//! ```

pub mod client;
mod pipe;
pub mod protocol;
mod reliable;
#[cfg(feature = "server")]
pub mod server;
pub mod yamux;

pub use client::{Conn, ConnStatus, Connector, Ended, UploadPreference};

/// Errors of the pollmux client and the wire codecs.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The server refused the connect.
    #[error("pollmux: connect failed with status {status}: {body}")]
    Connect { status: u16, body: String },
    /// Authentication was rejected (401, or a 3xx redirect, §4.3).
    #[error("pollmux: unauthorized (status {status}): {body}")]
    Unauthorized { status: u16, body: String },
    /// The server does not speak this protocol version (426). Do not retry.
    #[error("pollmux: protocol version mismatch: {0}")]
    ProtocolVersion(String),
    /// The peer violated the protocol.
    #[error("pollmux: protocol error: {0}")]
    Protocol(String),
    /// A frame's length field exceeded the bound for its type.
    #[error("pollmux: frame type {kind:#x} length {len} exceeds its bound")]
    FrameTooLarge { kind: u8, len: u32 },
    /// The transport failed; the session cannot carry more bytes.
    #[error("pollmux: transport failed: {0}")]
    TransportFailed(String),
    #[error("pollmux: http: {0}")]
    Http(#[from] reqwest::Error),
}
