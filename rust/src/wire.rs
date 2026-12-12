use crate::error::{Code, Error, Result};
use bytes::Bytes;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io::{self, Write};

pub const HASH_BYTES: usize = 16;
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_DEPTH: usize = 128;

pub fn max_frame_bytes() -> Result<usize> {
    static LIMIT: std::sync::LazyLock<Result<usize>> = std::sync::LazyLock::new(|| {
        let limit = crate::protocol::env_positive_usize("XT_MAX_FRAME_BYTES", MAX_FRAME_BYTES)?;
        if limit <= HASH_BYTES || limit > u32::MAX as usize {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "XT_MAX_FRAME_BYTES is illegal",
            ));
        }
        Ok(limit)
    });
    LIMIT.as_ref().copied().map_err(Clone::clone)
}

fn width(name: &str, fallback: usize) -> Result<usize> {
    match std::env::var(name) {
        Err(std::env::VarError::NotPresent) => return Ok(fallback),
        Ok(value) => {
            if let Ok(size @ 1..=16) = value.parse::<usize>()
                && value == size.to_string()
            {
                return Ok(size);
            }
        }
        Err(_) => {}
    }
    Err(Error::new(
        Code::ArgumentIllegal,
        format!("{name} must be an integer from 1 to 16"),
    ))
}

struct Widths {
    frame: usize,
    cmd: usize,
}
fn widths() -> Result<&'static Widths> {
    static WIDTHS: std::sync::LazyLock<Result<Widths>> = std::sync::LazyLock::new(|| {
        Ok(Widths {
            frame: width("XT_CHK_FRAME", 8)?,
            cmd: width("XT_CHK_CMD", 16)?,
        })
    });
    WIDTHS.as_ref().map_err(Clone::clone)
}

pub(crate) fn validate_widths() -> Result<()> {
    widths().map(|_| ())
}
pub fn frame_bytes() -> usize {
    widths().expect("invalid checksum configuration").frame
}
pub fn cmd_bytes() -> usize {
    widths().expect("invalid checksum configuration").cmd
}

/// Canonical XXH3-128 prefix used for log entries, outcomes and repair. The
/// unused tail stays zero so in-memory comparisons and wire comparisons agree.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Digest([u8; HASH_BYTES]);

impl Digest {
    pub fn as_slice(&self) -> &[u8] {
        &self.0[..cmd_bytes()]
    }
    pub fn from_slice(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != cmd_bytes() {
            return None;
        }
        let mut data = [0; HASH_BYTES];
        data[..bytes.len()].copy_from_slice(bytes);
        Some(Self(data))
    }
}

impl From<[u8; HASH_BYTES]> for Digest {
    fn from(mut hash: [u8; HASH_BYTES]) -> Self {
        hash[cmd_bytes()..].fill(0);
        Self(hash)
    }
}
impl Serialize for Digest {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_bytes(self.as_slice())
    }
}
impl<'de> serde::Deserialize<'de> for Digest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct DigestVisitor;
        impl serde::de::Visitor<'_> for DigestVisitor {
            type Value = Digest;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("command digest as MessagePack binary")
            }
            fn visit_bytes<E: serde::de::Error>(
                self,
                bytes: &[u8],
            ) -> std::result::Result<Digest, E> {
                Digest::from_slice(bytes)
                    .ok_or_else(|| E::custom("incorrect command digest length"))
            }
        }
        d.deserialize_bytes(DigestVisitor)
    }
}

pub fn hash(payload: &[u8]) -> [u8; HASH_BYTES] {
    xxhash_rust::xxh3::xxh3_128(payload).to_be_bytes()
}

pub fn checksum(payload: &[u8]) -> Bytes {
    Bytes::copy_from_slice(&hash(payload)[..frame_bytes()])
}

// Enforce the frame allocation bound while serializing, including opaque app
// results. Checking the final size alone would permit an oversized allocation.
struct Encoder {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for Encoder {
    fn write(&mut self, value: &[u8]) -> io::Result<usize> {
        if value.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "message exceeds frame limit",
            ));
        }
        self.bytes.extend_from_slice(value);
        Ok(value.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn encode_payload<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    let width = widths()?.frame;
    let mut writer = Encoder {
        bytes: Vec::new(),
        limit: max_frame_bytes()? - width,
    };
    value
        .serialize(&mut rmp_serde::Serializer::new(&mut writer).with_struct_map())
        .map_err(|error| Error::new(Code::FrameCorrupt, format!("message encode {error}")))?;
    Ok(writer.bytes)
}

pub fn encode_frame<T: Serialize + ?Sized>(value: &T) -> Result<Bytes> {
    let width = widths()?.frame;
    let mut writer = Encoder {
        bytes: vec![0; width],
        limit: max_frame_bytes()?,
    };
    value
        .serialize(&mut rmp_serde::Serializer::new(&mut writer).with_struct_map())
        .map_err(|error| Error::new(Code::FrameCorrupt, format!("message encode {error}")))?;
    let hash = hash(&writer.bytes[width..]);
    writer.bytes[..width].copy_from_slice(&hash[..width]);
    Ok(writer.bytes.into())
}

/// Preserve the independently computed B checksum when Gate forwards A's
/// encoded output; this function deliberately does not replace it with a hash.
pub fn frame_payload(payload: &[u8], hash: &[u8]) -> Result<Bytes> {
    let width = widths()?.frame;
    if hash.len() != width || payload.is_empty() || payload.len() > max_frame_bytes()? - width {
        return Err(Error::new(Code::FrameCorrupt, "frame length is illegal"));
    }
    let mut frame = Vec::with_capacity(width + payload.len());
    frame.extend_from_slice(hash);
    frame.extend_from_slice(payload);
    Ok(frame.into())
}

pub fn verify_frame(frame: &[u8]) -> Result<&[u8]> {
    let width = widths()?.frame;
    if frame.len() <= width || frame.len() > max_frame_bytes()? {
        return Err(Error::new(Code::FrameCorrupt, "frame length is illegal"));
    }
    let payload = &frame[width..];
    if hash(payload)[..width] != frame[..width] {
        return Err(Error::new(Code::FrameCorrupt, "frame checksum differs"));
    }
    Ok(payload)
}

pub fn decode_payload<'de, T: Deserialize<'de>>(payload: &'de [u8]) -> Result<T> {
    let width = widths()?.frame;
    if payload.is_empty() || payload.len() > max_frame_bytes()? - width {
        return Err(Error::new(Code::FrameCorrupt, "payload length is illegal"));
    }
    let mut decoder = rmp_serde::Deserializer::from_read_ref(payload);
    decoder.set_max_depth(MAX_DEPTH);
    let value = T::deserialize(&mut decoder)
        .map_err(|error| Error::new(Code::FrameCorrupt, format!("message decode {error}")))?;
    match serde::de::IgnoredAny::deserialize(&mut decoder) {
        Err(rmp_serde::decode::Error::InvalidMarkerRead(error))
            if error.kind() == io::ErrorKind::UnexpectedEof =>
        {
            Ok(value)
        }
        _ => Err(Error::new(
            Code::FrameCorrupt,
            "message decode trailing bytes",
        )),
    }
}

pub fn decode_frame<T: DeserializeOwned>(frame: &[u8]) -> Result<T> {
    decode_payload(verify_frame(frame)?)
}
