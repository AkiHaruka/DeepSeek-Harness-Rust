//! Zstandard concatenated-frame primitives with checksums and torn-tail scanning
//! aligned with `packages/session/session-persistence-jsonl/src/zstd.ts`.

use std::fs::File;
use std::io::Read;
use std::ops::Range;
use std::path::Path;

const ZSTD_MAGIC: u32 = 0xFD2F_B528;

#[derive(Debug, Clone)]
pub struct ZstdFrameScan {
    pub frames: Vec<Range<usize>>,
    pub torn_start: Option<usize>,
}

/// Locate complete Zstandard frames without decompressing their blocks.
/// Invalid complete structure returns Err; EOF inside the final frame returns `torn_start`.
pub fn scan_zstd_frames(buf: &[u8]) -> anyhow::Result<ZstdFrameScan> {
    let mut frames = Vec::new();
    let mut offset = 0usize;

    while offset < buf.len() {
        let start = offset;
        if buf.len() - offset < 4 {
            return Ok(ZstdFrameScan {
                frames,
                torn_start: Some(start),
            });
        }
        let magic = u32::from_le_bytes(buf[offset..offset + 4].try_into().unwrap());
        if magic != ZSTD_MAGIC {
            anyhow::bail!("corrupt Zstandard session log: invalid frame magic at byte {offset}");
        }
        offset += 4;

        if offset == buf.len() {
            return Ok(ZstdFrameScan {
                frames,
                torn_start: Some(start),
            });
        }
        let descriptor = buf[offset];
        offset += 1;
        if (descriptor & 0x18) != 0 {
            anyhow::bail!(
                "corrupt Zstandard session log: reserved frame-header bit at byte {}",
                offset - 1
            );
        }

        let content_size_flag = (descriptor >> 6) as usize;
        let single_segment = (descriptor & 0x20) != 0;
        let checksum = (descriptor & 0x04) != 0;
        let dict_flag = (descriptor & 0x03) as usize;
        let dict_bytes = if dict_flag == 3 { 4 } else { dict_flag };
        let content_size_bytes = if content_size_flag == 0 {
            usize::from(single_segment)
        } else {
            1usize << content_size_flag
        };
        let remaining_header = usize::from(!single_segment) + dict_bytes + content_size_bytes;
        if buf.len() - offset < remaining_header {
            return Ok(ZstdFrameScan {
                frames,
                torn_start: Some(start),
            });
        }
        offset += remaining_header;

        loop {
            if buf.len() - offset < 3 {
                return Ok(ZstdFrameScan {
                    frames,
                    torn_start: Some(start),
                });
            }
            let b0 = buf[offset] as u32;
            let b1 = buf[offset + 1] as u32;
            let b2 = buf[offset + 2] as u32;
            let block_header = b0 | (b1 << 8) | (b2 << 16);
            offset += 3;

            let last_block = (block_header & 1) != 0;
            let block_type = (block_header >> 1) & 0x03;
            let block_size = (block_header >> 3) as usize;
            if block_type == 0x03 {
                anyhow::bail!(
                    "corrupt Zstandard session log: reserved block type at byte {}",
                    offset - 3
                );
            }
            let payload_bytes = if block_type == 0x01 { 1 } else { block_size };
            if buf.len() - offset < payload_bytes {
                return Ok(ZstdFrameScan {
                    frames,
                    torn_start: Some(start),
                });
            }
            offset += payload_bytes;
            if last_block {
                break;
            }
        }

        if checksum {
            if buf.len() - offset < 4 {
                return Ok(ZstdFrameScan {
                    frames,
                    torn_start: Some(start),
                });
            }
            offset += 4;
        }
        frames.push(start..offset);
    }

    Ok(ZstdFrameScan {
        frames,
        torn_start: None,
    })
}

/// Compress one independently decodable, checksummed Zstandard frame (`ZSTD_c_checksumFlag = 1`).
pub fn compress_zstd_frame(input: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut enc = zstd::stream::Encoder::new(Vec::new(), 3)?;
    enc.include_checksum(true)?;
    std::io::Write::write_all(&mut enc, input)?;
    enc.finish()
}

/// Decompress one complete frame (validating its frame checksum if present).
pub fn decode_zstd_frame(frame: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut dec = zstd::stream::Decoder::new(frame)?;
    let mut out = Vec::new();
    dec.read_to_end(&mut out)?;
    Ok(out)
}

/// Read and decompress only the first complete Zstandard frame from `path` without loading the tail.
pub fn read_first_zstd_frame(path: &Path) -> anyhow::Result<Vec<u8>> {
    let mut file = File::open(path)?;
    let mut buf = Vec::with_capacity(8192);
    let mut chunk = [0u8; 8192];
    loop {
        let n = file.read(&mut chunk)?;
        if n > 0 {
            buf.extend_from_slice(&chunk[..n]);
            let scan = scan_zstd_frames(&buf)?;
            if let Some(first) = scan.frames.first() {
                return Ok(decode_zstd_frame(&buf[first.start..first.end])?);
            }
        }
        if n == 0 {
            anyhow::bail!("empty or header-less Zstandard session log {:?}", path);
        }
    }
}
