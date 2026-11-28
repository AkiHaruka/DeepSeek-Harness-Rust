#![forbid(unsafe_code)]
//! Frame encoding/decoding (`FRAME_CODEC_UTF8 = 0`, `FRAME_CODEC_ZSTD = 1` at level 3)
//! matching `packages/session/session-persistence-sqlite/src/frame.ts`.

use std::io::Read;

use dsh_session_persistence_jsonl::JsonlCompression;

pub const FRAME_CODEC_UTF8: i64 = 0;
pub const FRAME_CODEC_ZSTD: i64 = 1;
const ZSTD_LEVEL: i32 = 3;

#[derive(Debug, Clone)]
pub struct EncodedFrame {
    pub codec: i64,
    pub bytes: Vec<u8>,
    pub count: usize,
}

pub fn encode_frame(lines: &[String], compression: JsonlCompression) -> anyhow::Result<EncodedFrame> {
    let joined = lines.join("\n");
    let utf8 = joined.into_bytes();
    if compression == JsonlCompression::Zstd {
        let mut enc = zstd::stream::Encoder::new(Vec::new(), ZSTD_LEVEL)?;
        enc.include_checksum(true)?;
        std::io::Write::write_all(&mut enc, &utf8)?;
        let zbytes = enc.finish()?;
        if zbytes.len() < utf8.len() {
            return Ok(EncodedFrame {
                codec: FRAME_CODEC_ZSTD,
                bytes: zbytes,
                count: lines.len(),
            });
        }
    }
    Ok(EncodedFrame {
        codec: FRAME_CODEC_UTF8,
        bytes: utf8,
        count: lines.len(),
    })
}

pub fn decode_frame(codec: i64, bytes: &[u8]) -> anyhow::Result<Vec<String>> {
    let text = match codec {
        FRAME_CODEC_UTF8 => String::from_utf8(bytes.to_vec())?,
        FRAME_CODEC_ZSTD => {
            let mut dec = zstd::stream::Decoder::new(bytes)?;
            let mut out = Vec::new();
            dec.read_to_end(&mut out)?;
            String::from_utf8(out)?
        }
        other => anyhow::bail!("unknown SQLite frame codec {other}"),
    };
    if text.is_empty() {
        return Ok(Vec::new());
    }
    Ok(text.split('\n').map(ToString::to_string).collect())
}
