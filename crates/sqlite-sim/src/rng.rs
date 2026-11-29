//! Deterministic cross-OS PRNG primitives (`SplitMix64` and `Xoshiro256**`)
//! and typed SQL value generators.

use sqlite_types::Value;

/// 64-bit `SplitMix` state expander used to seed [`SimRng`].
#[derive(Debug, Clone)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    /// Creates a new [`SplitMix64`] generator from `seed`.
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Advances state and returns the next pseudo-random `u64`.
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// Cross-platform deterministic `Xoshiro256**` PRNG.
#[derive(Debug, Clone)]
pub struct SimRng {
    s: [u64; 4],
}

impl SimRng {
    /// Seeds [`SimRng`] cleanly via [`SplitMix64`].
    #[must_use]
    pub fn from_seed(seed: u64) -> Self {
        let mut sm = SplitMix64::new(seed ^ 0x517C_C1B7_2722_0A95);
        let mut s = [0_u64; 4];
        for slot in &mut s {
            *slot = sm.next_u64();
        }
        if s == [0, 0, 0, 0] {
            s[0] = 1;
        }
        Self { s }
    }

    /// Returns the next uniformly distributed `u64`.
    pub fn next_u64(&mut self) -> u64 {
        let result = self.s[1].wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        let t = self.s[1] << 17;

        self.s[2] ^= self.s[0];
        self.s[3] ^= self.s[1];
        self.s[1] ^= self.s[2];
        self.s[0] ^= self.s[3];

        self.s[2] ^= t;
        self.s[3] = self.s[3].rotate_left(45);

        result
    }

    /// Returns a deterministic integer in `0..upper` (`0` when `upper == 0`).
    pub fn gen_usize(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        let u = u64::try_from(upper).unwrap_or(u64::MAX);
        usize::try_from(self.next_u64() % u).unwrap_or(0)
    }

    /// Returns `true` with probability `percent / 100`.
    pub fn chance_pct(&mut self, percent: u8) -> bool {
        (self.next_u64() % 100) < u64::from(percent)
    }

    /// Picks a deterministic item from a non-empty slice.
    #[must_use]
    pub fn choose<'a, T>(&mut self, slice: &'a [T]) -> Option<&'a T> {
        if slice.is_empty() {
            return None;
        }
        let idx = self.gen_usize(slice.len());
        slice.get(idx)
    }

    /// Picks a weighted index cleanly (`weights` entries are relative weights).
    #[must_use]
    pub fn choose_weighted(&mut self, weights: &[u32]) -> usize {
        let total: u64 = weights.iter().map(|&w| u64::from(w)).sum();
        if total == 0 {
            return 0;
        }
        let mut target = self.next_u64() % total;
        for (idx, &w) in weights.iter().enumerate() {
            let weight = u64::from(w);
            if target < weight {
                return idx;
            }
            target -= weight;
        }
        0
    }

    /// Generates an ASCII printable SQL string without newlines so oracle stderr
    /// line mapping remains exact.
    #[must_use]
    pub fn gen_text(&mut self, min_len: usize, max_len: usize) -> String {
        const ALPHABET: &[u8] =
            b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 _-.,:;!?";
        let span = max_len.saturating_sub(min_len).saturating_add(1);
        let len = min_len.saturating_add(self.gen_usize(span));
        let mut out = String::with_capacity(len);
        for _ in 0..len {
            let idx = self.gen_usize(ALPHABET.len());
            out.push(char::from(ALPHABET[idx]));
        }
        out
    }

    /// Generates raw binary bytes for `BLOB` / `X'...'` tests.
    #[must_use]
    pub fn gen_bytes(&mut self, min_len: usize, max_len: usize) -> Vec<u8> {
        let span = max_len.saturating_sub(min_len).saturating_add(1);
        let len = min_len.saturating_add(self.gen_usize(span));
        let mut out = Vec::with_capacity(len);
        let mut cur = 0_u64;
        for i in 0..len {
            if i % 8 == 0 {
                cur = self.next_u64();
            }
            out.push(u8::try_from((cur >> ((i % 8) * 8)) & 0xFF).unwrap_or(0));
        }
        out
    }

    /// Generates a deterministic 64-bit integer covering normal small ints plus
    /// boundary values (`0`, `-1`, `i64::MIN`, `i64::MAX`, negative sparse ids).
    #[must_use]
    pub fn gen_i64(&mut self) -> i64 {
        match self.gen_usize(20) {
            0 => 0,
            1 => -1,
            2 => 1,
            3 => i64::MAX,
            4 => i64::MIN,
            5 => -500_000 + i64::try_from(self.gen_usize(1000)).unwrap_or(0),
            _ => i64::try_from(self.gen_usize(4000)).unwrap_or(0) - 200,
        }
    }

    /// Generates a SQL value matching a declared column affinity cleanly.
    #[must_use]
    pub fn gen_value_for_type(
        &mut self,
        col_type: &str,
        allow_null: bool,
        overflow: bool,
    ) -> Value {
        if allow_null && self.chance_pct(15) {
            return Value::Null;
        }
        if overflow {
            let len = 4600 + self.gen_usize(2400);
            if col_type.eq_ignore_ascii_case("BLOB") {
                return Value::Blob(self.gen_bytes(len, len));
            }
            let ch = char::from(b'a' + u8::try_from(self.gen_usize(26)).unwrap_or(0));
            return Value::Text(std::iter::repeat_n(ch, len).collect());
        }
        match col_type.to_ascii_uppercase().as_str() {
            "INT" | "INTEGER" => Value::Integer(self.gen_i64()),
            "REAL" => {
                let raw = i64::try_from(self.gen_usize(20_000)).unwrap_or(0) - 10_000;
                #[allow(clippy::cast_precision_loss)]
                let val = (raw as f64) / 8.0;
                Value::Real(if val == 0.0 { 0.0 } else { val })
            }
            "BLOB" => Value::Blob(self.gen_bytes(0, 24)),
            _ => Value::Text(self.gen_text(0, 24)),
        }
    }
}
