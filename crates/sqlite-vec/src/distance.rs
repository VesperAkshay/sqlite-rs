//! Safe distance reductions with independent lanes and scalar tails.
use crate::{Error, invalid};

#[derive(Clone, Copy)]
pub(crate) struct Dense<'a> {
    pub bytes: &'a [u8],
    pub scale: f64,
    pub quantized: bool,
}
impl Dense<'_> {
    pub fn dim(self) -> usize {
        if self.quantized {
            self.bytes.len()
        } else {
            self.bytes.len() / 4
        }
    }
    pub fn score(self, b: Self, metric: Metric) -> Result<f64, Error> {
        if self.dim() != b.dim() {
            return Err(invalid("vector dimension mismatch"));
        }
        match (self.quantized, b.quantized) {
            (false, false) => reduce::<4, 4>(self, b, metric),
            (true, true) => reduce::<1, 1>(self, b, metric),
            (true, false) => reduce::<1, 4>(self, b, metric),
            (false, true) => reduce::<4, 1>(self, b, metric),
        }
    }
}
#[derive(Clone, Copy)]
pub(crate) enum Metric {
    Cosine,
    Dot,
    Squared,
    Hamming,
}

#[inline]
fn component<const W: usize>(x: &[u8]) -> f64 {
    if W == 1 {
        f64::from(i8::from_le_bytes([x[0]]))
    } else {
        f64::from(f32::from_le_bytes([x[0], x[1], x[2], x[3]]))
    }
}
fn reduce<const A: usize, const B: usize>(
    a: Dense<'_>,
    b: Dense<'_>,
    metric: Metric,
) -> Result<f64, Error> {
    let mut sum = [0.; 8];
    let mut aa = [0.; 8];
    let mut bb = [0.; 8];
    let mut left = a.bytes.chunks_exact(8 * A);
    let mut right = b.bytes.chunks_exact(8 * B);
    for (left_chunk, right_chunk) in left.by_ref().zip(right.by_ref()) {
        for i in 0..8 {
            let lhs = component::<A>(&left_chunk[i * A..]);
            let rhs = component::<B>(&right_chunk[i * B..]);
            if matches!(metric, Metric::Squared) {
                let d = lhs * a.scale - rhs * b.scale;
                sum[i] += d * d;
            } else {
                sum[i] += lhs * rhs;
                if matches!(metric, Metric::Cosine) {
                    aa[i] += lhs * lhs;
                    bb[i] += rhs * rhs;
                }
            }
        }
    }
    let mut total = sum.iter().sum::<f64>();
    let mut xx = aa.iter().sum::<f64>();
    let mut yy = bb.iter().sum::<f64>();
    for (left_chunk, right_chunk) in left
        .remainder()
        .as_chunks::<A>()
        .0
        .iter()
        .zip(right.remainder().as_chunks::<B>().0.iter())
    {
        let lhs = component::<A>(left_chunk);
        let rhs = component::<B>(right_chunk);
        if matches!(metric, Metric::Squared) {
            let d = lhs * a.scale - rhs * b.scale;
            total += d * d;
        } else {
            total += lhs * rhs;
            xx += lhs * lhs;
            yy += rhs * rhs;
        }
    }
    if !total.is_finite() {
        return Err(invalid("non-finite vector component"));
    }
    Ok(match metric {
        Metric::Cosine if xx == 0. || yy == 0. => 1.,
        Metric::Cosine => 1. - (total / (xx * yy).sqrt()).clamp(-1., 1.),
        Metric::Dot => -total * a.scale * b.scale,
        Metric::Squared => total,
        Metric::Hamming => return Err(invalid("expected binary vectors")),
    })
}

pub(crate) fn hamming(a: &[u8], b: &[u8]) -> Result<u64, Error> {
    if a.len() != b.len() || a.is_empty() {
        return Err(invalid("invalid binary vector dimensions"));
    }
    let (a, at) = a.as_chunks::<8>();
    let (b, bt) = b.as_chunks::<8>();
    let blocks = a
        .iter()
        .zip(b)
        .map(|(&x, &y)| u64::from((u64::from_le_bytes(x) ^ u64::from_le_bytes(y)).count_ones()));
    Ok(blocks
        .chain(
            at.iter()
                .zip(bt)
                .map(|(x, y)| u64::from((x ^ y).count_ones())),
        )
        .sum())
}
