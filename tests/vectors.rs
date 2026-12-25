//! The pinned pollmux-spec vectors (spec/vectors) against this implementation.

use std::path::PathBuf;

use pollmux::Error;
use pollmux::protocol::{
    ConnectResponse, FRAME_END, FRAME_GONE, Frame, FrameDecoder, decode_ws_message, encode_frame, encode_ws_message,
};
use pollmux::yamux::encode_header;
use serde_json::{Value, json};

fn load(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("spec/vectors").join(name);
    serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap()
}

fn cases<'a>(v: &'a Value, key: &str) -> &'a Vec<Value> {
    let c = v[key].as_array().unwrap();
    assert!(!c.is_empty(), "no {key} cases");
    c
}

fn hex(c: &Value, key: &str) -> Vec<u8> {
    hex::decode(c[key].as_str().unwrap_or("")).unwrap()
}

fn as_frame(c: &Value) -> Frame {
    Frame { kind: c["type"].as_u64().unwrap() as u8, data: hex(c, "data_hex"), offset: c["offset"].as_u64() }
}

fn frame_case(f: &Frame) -> Value {
    let mut out = json!({"type": f.kind, "data_hex": hex::encode(&f.data)});
    if let Some(off) = f.offset {
        out["offset"] = off.into();
    }
    out
}

fn normalise(c: &Value) -> Value {
    frame_case(&as_frame(c))
}

#[test]
fn frame_encode() {
    for c in cases(&load("frames.json"), "encode") {
        assert_eq!(hex::encode(encode_frame(&as_frame(c))), c["hex"].as_str().unwrap(), "{}", c["name"]);
    }
}

#[test]
fn frame_decode() {
    for c in cases(&load("frames.json"), "decode") {
        let mut dec = FrameDecoder::new(c["max_payload"].as_u64().unwrap());
        let (mut frames, mut end) = (Vec::new(), None);
        'feed: for b in hex(c, "hex") {
            match dec.feed(&[b]) {
                Ok(fs) => {
                    for f in fs {
                        frames.push(frame_case(&f));
                        if f.kind == FRAME_END || f.kind == FRAME_GONE {
                            end = Some("eof");
                            break 'feed;
                        }
                    }
                }
                Err(Error::FrameTooLarge { .. }) => {
                    end = Some("too_large");
                    break;
                }
                Err(e) => panic!("{}: {e}", c["name"]),
            }
        }
        let end = end.unwrap_or(if dec.at_boundary() { "eof" } else { "truncated" });
        let want: Vec<Value> = c["frames"].as_array().unwrap().iter().map(normalise).collect();
        assert_eq!(frames, want, "{}", c["name"]);
        assert_eq!(end, c["end"].as_str().unwrap(), "{}", c["name"]);
    }
}

#[test]
fn ws_messages() {
    for c in cases(&load("ws_messages.json"), "cases") {
        let msg = hex(c, "hex");
        if !c["valid"].as_bool().unwrap() {
            assert!(matches!(decode_ws_message(&msg), Err(Error::Protocol(_))), "{}", c["name"]);
            continue;
        }
        let f = decode_ws_message(&msg).unwrap();
        assert_eq!(frame_case(&f), normalise(c), "{}", c["name"]);
        assert_eq!(encode_ws_message(&f).unwrap(), msg, "{}", c["name"]);
    }
}

/// Every response the reference server produces passes client validation.
#[test]
fn connect_responses_are_accepted() {
    let v = load("connect.json");
    let ok: Vec<&Value> = cases(&v, "cases").iter().filter(|c| c["response"]["status"] == 200).collect();
    assert!(!ok.is_empty());
    for c in ok {
        let mut obj = c["response"].clone();
        obj.as_object_mut().unwrap().remove("status");
        obj["protocol_version"] = 1.into();
        obj["session_id"] = "0123456789abcdef0123456789abcdef".into();
        let cr = ConnectResponse::from_json(&obj).unwrap();
        cr.validate().unwrap_or_else(|e| panic!("{}: {e}", c["name"]));
        assert_eq!(cr.poll_mode, c["response"]["poll_mode"].as_str().unwrap(), "{}", c["name"]);
        let meta: serde_json::Map<String, Value> =
            cr.meta.iter().map(|(k, v)| (k.clone(), Value::String(v.clone()))).collect();
        assert_eq!(Value::Object(meta), c["response"].get("meta").cloned().unwrap_or(json!({})), "{}", c["name"]);
    }
}

#[test]
fn yamux_frames() {
    for c in cases(&load("yamux.json"), "frames") {
        let n = |k: &str| c[k].as_u64().unwrap();
        let mut got =
            encode_header(n("type") as u8, n("flags") as u16, n("stream_id") as u32, n("length") as u32).to_vec();
        got.extend(hex(c, "payload_hex"));
        assert_eq!(hex::encode(got), c["hex"].as_str().unwrap(), "{}", c["name"]);
    }
}

#[test]
fn control_frames_must_be_empty() {
    for kind in [0x02u8, 0x03, 0x04] {
        let mut dec = FrameDecoder::new(1 << 20);
        assert!(matches!(dec.feed(&[kind, 0, 0, 0, 1, 0]), Err(Error::FrameTooLarge { .. })));
    }
}
