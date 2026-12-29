#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
mod distance;
mod search;
mod sql;
use distance::{Dense, Metric};
pub use search::{Candidates, search_top_k};
pub use sql::register;
use sqlite_core::Error;

fn invalid(msg: &str) -> Error {
    Error::Execution(msg.into())
}
const TAG: &[u8] = b"\x01\x00\xc0\x7fI8V1";

fn floats(data: &[u8]) -> impl Iterator<Item = f32> + '_ {
    data.as_chunks::<4>()
        .0
        .iter()
        .copied()
        .map(f32::from_le_bytes)
}
fn raw(data: &[u8]) -> Result<Dense<'_>, Error> {
    if data.is_empty() || !data.len().is_multiple_of(4) {
        return Err(invalid("expected nonempty packed f32 vector"));
    }
    Ok(Dense {
        bytes: data,
        scale: 1.,
        quantized: false,
    })
}
fn quantized(data: &[u8]) -> Result<Dense<'_>, Error> {
    let Some((scale, bytes)) = data
        .strip_prefix(TAG)
        .and_then(<[u8]>::split_first_chunk::<8>)
    else {
        return Err(invalid("invalid i8 header"));
    };
    let scale = f64::from_le_bytes(*scale);
    if bytes.is_empty()
        || !(f64::from(f32::from_bits(1)) / 127. ..=f64::from(f32::MAX) / 127.).contains(&scale)
        || bytes.contains(&128)
    {
        return Err(invalid("invalid i8 scale or payload"));
    }
    Ok(Dense {
        bytes,
        scale,
        quantized: true,
    })
}
fn dense(data: &[u8]) -> Result<Dense<'_>, Error> {
    if data.starts_with(TAG) {
        quantized(data)
    } else {
        raw(data)
    }
}
fn decode(data: &[u8]) -> Result<VectorF32, Error> {
    if data.starts_with(TAG) {
        Ok(VectorI8::from_bytes(data)?.dequantize())
    } else {
        VectorF32::from_bytes(data)
    }
}

/// Nonempty, finite little-endian single-precision vector.
#[derive(Clone, Debug, PartialEq)]
pub struct VectorF32(Vec<u8>);
/// Tagged symmetric scalar quantization with per-vector scale.
#[derive(Clone, Debug, PartialEq)]
pub struct VectorI8(Vec<u8>);
/// LSB-first binary vector with a whole number of bytes.
#[derive(Clone, Debug, PartialEq)]
pub struct VectorBit(Vec<u8>);

macro_rules! dense_api {
    ($ty:ty,$parse:ident) => {
        impl $ty {
            /// Portable BLOB representation.
            #[must_use]
            pub fn as_bytes(&self) -> &[u8] {
                &self.0
            }
            /// One minus cosine similarity. A zero norm gives distance one.
            /// # Errors
            /// Different dimensions.
            pub fn cosine_distance(&self, b: &Self) -> Result<f64, Error> {
                $parse(&self.0)?.score($parse(&b.0)?, Metric::Cosine)
            }
            /// Euclidean distance.
            /// # Errors
            /// Different dimensions.
            pub fn l2_distance(&self, b: &Self) -> Result<f64, Error> {
                Ok($parse(&self.0)?
                    .score($parse(&b.0)?, Metric::Squared)?
                    .sqrt())
            }
            /// Signed inner product.
            /// # Errors
            /// Different dimensions.
            pub fn dot_product(&self, b: &Self) -> Result<f64, Error> {
                Ok(-$parse(&self.0)?.score($parse(&b.0)?, Metric::Dot)?)
            }
        }
    };
}
dense_api!(VectorF32, raw);
dense_api!(VectorI8, quantized);
impl VectorF32 {
    /// Pack components.
    /// # Errors
    /// Empty or non-finite vector.
    pub fn from_slice(values: &[f32]) -> Result<Self, Error> {
        if values.is_empty() || !values.iter().all(|v| v.is_finite()) {
            return Err(invalid("expected finite nonempty vector"));
        }
        Ok(Self(values.iter().flat_map(|v| v.to_le_bytes()).collect()))
    }
    /// Validate and copy a packed vector.
    /// # Errors
    /// Empty, misaligned length or non-finite data.
    pub fn from_bytes(data: &[u8]) -> Result<Self, Error> {
        raw(data)?;
        if !floats(data).all(f32::is_finite) {
            return Err(invalid("non-finite vector"));
        }
        Ok(Self(data.to_vec()))
    }
    /// Parse a flat JSON number array.
    /// # Errors
    /// Malformed, empty or non-finite vector.
    pub fn parse_json(json: &str) -> Result<Self, Error> {
        let ws = [' ', '\r', '\n', '\t'];
        let body = json
            .trim_matches(ws)
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .ok_or_else(|| invalid("expected JSON array"))?;
        let mut values = vec![];
        for part in body.split(',') {
            let n = part.trim_matches(ws);
            let unsigned = n.strip_prefix('-').unwrap_or(n);
            let integer = unsigned.split(['.', 'e', 'E']).next().unwrap_or_default();
            if n.starts_with('+')
                || integer.is_empty()
                || (integer.starts_with('0') && integer.len() > 1)
                || n.ends_with('.')
                || n.contains(".e")
                || n.contains(".E")
            {
                return Err(invalid("invalid JSON number"));
            }
            values.push(n.parse().map_err(|_| invalid("invalid JSON number"))?);
        }
        Self::from_slice(&values)
    }
    /// Round-trippable JSON.
    #[must_use]
    pub fn to_json(&self) -> String {
        format!(
            "[{}]",
            floats(&self.0)
                .map(|x| x.to_string())
                .collect::<Vec<_>>()
                .join(",")
        )
    }
    /// Euclidean norm.
    #[must_use]
    pub fn norm(&self) -> f64 {
        floats(&self.0)
            .map(|x| f64::from(x).powi(2))
            .sum::<f64>()
            .sqrt()
    }
    /// Unit vector, preserving an all-zero input.
    #[must_use]
    #[allow(clippy::cast_possible_truncation)]
    pub fn normalize(&self) -> Self {
        let n = self.norm();
        if n == 0. {
            return self.clone();
        }
        Self(
            floats(&self.0)
                .flat_map(|x| ((f64::from(x) / n) as f32).to_le_bytes())
                .collect(),
        )
    }
    /// Round to the nearest signed level in -127..=127.
    #[must_use]
    #[allow(clippy::cast_possible_truncation)]
    pub fn quantize_i8(&self) -> VectorI8 {
        let max = floats(&self.0).map(f32::abs).fold(0., f32::max);
        let scale = if max == 0. { 1. } else { f64::from(max) / 127. };
        let mut data = TAG.to_vec();
        data.extend(scale.to_le_bytes());
        data.extend(
            floats(&self.0).flat_map(|x| ((f64::from(x) / scale).round() as i8).to_le_bytes()),
        );
        VectorI8(data)
    }
    /// Encode positive components as set bits.
    /// # Errors
    /// Dimension is not divisible by eight.
    pub fn quantize_bit(&self) -> Result<VectorBit, Error> {
        if !self.0.len().is_multiple_of(32) {
            return Err(invalid("binary dimensions must be multiples of 8"));
        }
        let mut bits = vec![0; self.0.len() / 32];
        for (i, v) in floats(&self.0).enumerate() {
            if v > 0. {
                bits[i / 8] |= 1 << (i % 8);
            }
        }
        Ok(VectorBit(bits))
    }
}
impl VectorI8 {
    /// Validate and copy a tagged BLOB.
    /// # Errors
    /// Invalid tag, scale or payload.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
        quantized(bytes)?;
        Ok(Self(bytes.to_vec()))
    }
    /// Reconstruct approximate components.
    #[must_use]
    #[allow(clippy::cast_possible_truncation)]
    pub fn dequantize(&self) -> VectorF32 {
        let (_, rest) = self.0.split_at(TAG.len());
        let (scale, data) = rest.split_at(8);
        let mut bytes = [0; 8];
        bytes.copy_from_slice(scale);
        let factor = f64::from_le_bytes(bytes);
        VectorF32(
            data.iter()
                .flat_map(|&x| ((f64::from(i8::from_le_bytes([x])) * factor) as f32).to_le_bytes())
                .collect(),
        )
    }
}
impl VectorBit {
    /// Copy packed bits.
    /// # Errors
    /// Empty vector.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.is_empty() {
            return Err(invalid("empty binary vector"));
        }
        Ok(Self(bytes.to_vec()))
    }
    /// Packed bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
    /// Count differing bits.
    /// # Errors
    /// Different dimensions.
    pub fn hamming_distance(&self, b: &Self) -> Result<u64, Error> {
        distance::hamming(&self.0, &b.0)
    }
}
