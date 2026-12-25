//! Wire-level definitions of the pollmux protocol (pollmux-spec PROTOCOL.md).

use std::collections::BTreeMap;

use serde_json::Value;

use crate::Error;

pub const PROTOCOL_VERSION: i64 = 1;

pub const HEADER_SEND_ONLY: &str = "X-Send-Only";
pub const HEADER_RECEIVE_ONLY: &str = "X-Receive-Only";
pub const HEADER_SEND_STREAM: &str = "X-Send-Stream";
pub const HEADER_SEND_STREAM_PROBE: &str = "X-Send-Stream-Probe";
pub const HEADER_LOCAL_HEALTH: &str = "X-Local-Health";
pub const HEADER_SEND_OFFSET: &str = "X-Send-Offset";
pub const HEADER_RECV_OFFSET: &str = "X-Recv-Offset";

pub const POLL_MODE_BATCH: &str = "batch";
pub const POLL_MODE_STREAM: &str = "stream";
pub const TRANSPORT_WEBSOCKET: &str = "websocket";

pub const DEFAULT_POLL_BUFFER_BYTES: u64 = 256 << 10;

pub const FRAME_DATA: u8 = 0x01;
pub const FRAME_HEARTBEAT: u8 = 0x02;
pub const FRAME_END: u8 = 0x03;
pub const FRAME_GONE: u8 = 0x04;
pub const FRAME_ACK: u8 = 0x05;
pub const FRAME_SEQ_DATA: u8 = 0x06;

pub const FRAME_HEADER_LEN: usize = 5;
pub const OFFSET_LEN: usize = 8;

/// A stream frame (§10) or WebSocket message (§13.2).
///
/// `offset` is set for Ack and SeqData only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub kind: u8,
    pub data: Vec<u8>,
    pub offset: Option<u64>,
}

impl Frame {
    pub fn new(kind: u8, data: impl Into<Vec<u8>>) -> Frame {
        Frame { kind, data: data.into(), offset: None }
    }

    pub fn ack(offset: u64) -> Frame {
        Frame { kind: FRAME_ACK, data: Vec::new(), offset: Some(offset) }
    }

    pub fn seq_data(offset: u64, data: impl Into<Vec<u8>>) -> Frame {
        Frame { kind: FRAME_SEQ_DATA, data: data.into(), offset: Some(offset) }
    }

    fn payload(&self) -> Vec<u8> {
        match self.kind {
            FRAME_ACK => self.offset.unwrap_or(0).to_be_bytes().to_vec(),
            FRAME_SEQ_DATA => {
                let mut p = self.offset.unwrap_or(0).to_be_bytes().to_vec();
                p.extend_from_slice(&self.data);
                p
            }
            _ => self.data.clone(),
        }
    }
}

/// Encodes a stream frame (§10): type u8, length u32 BE, payload.
pub fn encode_frame(f: &Frame) -> Vec<u8> {
    let payload = f.payload();
    let mut out = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    out.push(f.kind);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(&payload);
    out
}

fn payload_bound(kind: u8, max_payload: u64) -> u64 {
    match kind {
        FRAME_HEARTBEAT | FRAME_END | FRAME_GONE => 0,
        FRAME_ACK => OFFSET_LEN as u64,
        FRAME_SEQ_DATA => max_payload + OFFSET_LEN as u64,
        _ => max_payload,
    }
}

fn parse_payload(kind: u8, payload: &[u8]) -> Result<Frame, Error> {
    if kind != FRAME_ACK && kind != FRAME_SEQ_DATA {
        return Ok(Frame::new(kind, payload));
    }
    if payload.len() < OFFSET_LEN {
        return Err(Error::Protocol(format!("frame type {kind:#x} shorter than its offset")));
    }
    let offset = u64::from_be_bytes(payload[..OFFSET_LEN].try_into().unwrap());
    if kind == FRAME_ACK {
        if payload.len() != OFFSET_LEN {
            return Err(Error::Protocol("ack frame payload must be 8 bytes".into()));
        }
        return Ok(Frame::ack(offset));
    }
    Ok(Frame::seq_data(offset, &payload[OFFSET_LEN..]))
}

/// Incremental decoder for a streamed body of frames.
///
/// Lengths are checked against `max_payload` as soon as a header is
/// complete, before the payload is buffered; a length over the bound is
/// [`Error::FrameTooLarge`].
#[derive(Debug)]
pub struct FrameDecoder {
    max_payload: u64,
    buf: Vec<u8>,
}

impl FrameDecoder {
    pub fn new(max_payload: u64) -> FrameDecoder {
        FrameDecoder { max_payload, buf: Vec::new() }
    }

    /// Appends `data` and returns the frames it completes.
    pub fn feed(&mut self, data: &[u8]) -> Result<Vec<Frame>, Error> {
        self.buf.extend_from_slice(data);
        let mut frames = Vec::new();
        let mut pos = 0;
        while self.buf.len() - pos >= FRAME_HEADER_LEN {
            let kind = self.buf[pos];
            let n = u32::from_be_bytes(self.buf[pos + 1..pos + FRAME_HEADER_LEN].try_into().unwrap());
            if u64::from(n) > payload_bound(kind, self.max_payload) {
                self.buf.drain(..pos);
                return Err(Error::FrameTooLarge { kind, len: n });
            }
            let end = pos + FRAME_HEADER_LEN + n as usize;
            if self.buf.len() < end {
                break;
            }
            frames.push(parse_payload(kind, &self.buf[pos + FRAME_HEADER_LEN..end])?);
            pos = end;
        }
        self.buf.drain(..pos);
        Ok(frames)
    }

    /// Whether the bytes fed so far end exactly at a frame boundary.
    pub fn at_boundary(&self) -> bool {
        self.buf.is_empty()
    }
}

const WS_TYPES: [u8; 4] = [FRAME_DATA, FRAME_HEARTBEAT, FRAME_ACK, FRAME_SEQ_DATA];

/// Encodes a binary WebSocket message (§13.2): type byte, then payload.
pub fn encode_ws_message(f: &Frame) -> Result<Vec<u8>, Error> {
    if !WS_TYPES.contains(&f.kind) {
        return Err(Error::Protocol(format!("frame type {:#x} is not used on WebSocket", f.kind)));
    }
    let mut out = vec![f.kind];
    out.extend_from_slice(&f.payload());
    Ok(out)
}

pub fn decode_ws_message(msg: &[u8]) -> Result<Frame, Error> {
    let Some(&kind) = msg.first() else {
        return Err(Error::Protocol("empty WebSocket message".into()));
    };
    if !WS_TYPES.contains(&kind) {
        return Err(Error::Protocol(format!("WebSocket message type {kind:#x} not allowed")));
    }
    parse_payload(kind, &msg[1..])
}

/// The server's `limits` (§7.1). Missing fields are zero.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Limits {
    pub max_send_bytes: u64,
    pub poll_timeout_ms: u64,
    pub session_timeout_ms: u64,
    pub poll_buffer_bytes: u64,
    pub heartbeat_interval_ms: u64,
    pub stream_max_duration_ms: u64,
    pub resume_grace_ms: u64,
}

impl Limits {
    pub fn from_json(v: &Value) -> Limits {
        let get = |k: &str| v.get(k).and_then(Value::as_u64).unwrap_or(0);
        Limits {
            max_send_bytes: get("max_send_bytes"),
            poll_timeout_ms: get("poll_timeout_ms"),
            session_timeout_ms: get("session_timeout_ms"),
            poll_buffer_bytes: get("poll_buffer_bytes"),
            heartbeat_interval_ms: get("heartbeat_interval_ms"),
            stream_max_duration_ms: get("stream_max_duration_ms"),
            resume_grace_ms: get("resume_grace_ms"),
        }
    }
}

/// A 200 response to `POST {prefix}/connect` (§5.3).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnectResponse {
    pub session_id: String,
    pub limits: Limits,
    pub protocol_version: i64,
    pub meta: BTreeMap<String, String>,
    pub poll_mode: String,
    pub upload_stream_mode: String,
    pub transport: String,
    pub resumable: bool,
    pub batch_resume: bool,
}

impl ConnectResponse {
    pub fn from_json(v: &Value) -> Result<ConnectResponse, Error> {
        if !v.is_object() {
            return Err(Error::Protocol("connect response is not a JSON object".into()));
        }
        let s = |k: &str| v.get(k).and_then(Value::as_str).unwrap_or("").to_string();
        let b = |k: &str| v.get(k).and_then(Value::as_bool).unwrap_or(false);
        let poll_mode = match v.get("poll_mode").and_then(Value::as_str) {
            Some(POLL_MODE_STREAM) => POLL_MODE_STREAM,
            _ => POLL_MODE_BATCH,
        };
        let meta = match v.get("meta").and_then(Value::as_object) {
            Some(m) => {
                m.iter().map(|(k, v)| (k.clone(), v.as_str().map_or_else(|| v.to_string(), str::to_string))).collect()
            }
            None => BTreeMap::new(),
        };
        Ok(ConnectResponse {
            session_id: s("session_id"),
            limits: Limits::from_json(v.get("limits").unwrap_or(&Value::Null)),
            protocol_version: v.get("protocol_version").and_then(Value::as_i64).unwrap_or(0),
            meta,
            poll_mode: poll_mode.to_string(),
            upload_stream_mode: s("upload_stream_mode"),
            transport: s("transport"),
            resumable: b("resumable"),
            batch_resume: b("batch_resume"),
        })
    }

    pub fn stream_download(&self) -> bool {
        self.transport != TRANSPORT_WEBSOCKET && self.poll_mode == POLL_MODE_STREAM
    }

    pub fn stream_upload(&self) -> bool {
        self.transport != TRANSPORT_WEBSOCKET && self.upload_stream_mode == POLL_MODE_STREAM
    }

    pub fn poll_buffer_bytes(&self) -> u64 {
        match self.limits.poll_buffer_bytes {
            0 => DEFAULT_POLL_BUFFER_BYTES,
            n => n,
        }
    }

    /// Client validation of a 200 connect response (§5.4, §7.2).
    pub fn validate(&self) -> Result<(), Error> {
        if self.session_id.is_empty() {
            return Err(Error::Protocol("connect response has no session_id".into()));
        }
        if self.protocol_version != 0 && self.protocol_version != PROTOCOL_VERSION {
            return Err(Error::ProtocolVersion(format!("server speaks protocol_version {}", self.protocol_version)));
        }
        let lim = &self.limits;
        if lim.max_send_bytes == 0 || lim.poll_timeout_ms == 0 || lim.session_timeout_ms == 0 {
            return Err(Error::Protocol(format!("invalid limits {lim:?}")));
        }
        if self.transport == TRANSPORT_WEBSOCKET {
            if lim.heartbeat_interval_ms == 0 {
                return Err(Error::Protocol("websocket transport without heartbeat_interval_ms".into()));
            }
        } else if (self.stream_download() || self.stream_upload())
            && (lim.heartbeat_interval_ms == 0 || lim.stream_max_duration_ms == 0)
        {
            return Err(Error::Protocol("streamed direction without heartbeat/stream limits".into()));
        }
        if self.resumable {
            if lim.resume_grace_ms == 0 {
                return Err(Error::Protocol("resumable session without resume_grace_ms".into()));
            }
            if self.transport != TRANSPORT_WEBSOCKET
                && !(self.batch_resume || (self.stream_download() && self.stream_upload()))
            {
                return Err(Error::Protocol("resumable session over transports this client cannot resume".into()));
            }
        }
        Ok(())
    }
}
