//! Exact SQLite 3.54.1 floating-point to text formatter (`%!.*g` / `vdbeMemRenderNum`).
//!
//! Ported from `upstream/sqlite/src/util.c` (`powerOfTen`, `sqlite3Fp2Convert10`,
//! `sqlite3Fp10Convert2`, `sqlite3FpDecode`) and `upstream/sqlite/src/printf.c`
//! (`etGENERIC` with `flag_altform2` `'!'`). Pure safe Rust, zero `unsafe`.
//!
//! In SQLite 3.54.1 (`main.c:3480`), `db->nFpDigit` defaults to `17`, so
//! `CAST(r AS TEXT)`, `||`, `TEXT` affinity, `GROUP_CONCAT`, `printf('%s', r)`,
//! and CLI rendering all format `REAL` values using `%!.17g`.

use std::fmt::Write as _;

const POWERS_OF_10_FIRST: i32 = -351;
const POWERS_OF_10_LAST: i32 = 350;

const A_BASE: [u64; 27] = [
    0x8000_0000_0000_0000, //  0: 1.0e+0 << 63
    0xa000_0000_0000_0000, //  1: 1.0e+1 << 60
    0xc800_0000_0000_0000, //  2: 1.0e+2 << 57
    0xfa00_0000_0000_0000, //  3: 1.0e+3 << 54
    0x9c40_0000_0000_0000, //  4: 1.0e+4 << 50
    0xc350_0000_0000_0000, //  5: 1.0e+5 << 47
    0xf424_0000_0000_0000, //  6: 1.0e+6 << 44
    0x9896_8000_0000_0000, //  7: 1.0e+7 << 40
    0xbebc_2000_0000_0000, //  8: 1.0e+8 << 37
    0xee6b_2800_0000_0000, //  9: 1.0e+9 << 34
    0x9502_f900_0000_0000, // 10: 1.0e+10 << 30
    0xba43_b740_0000_0000, // 11: 1.0e+11 << 27
    0xe8d4_a510_0000_0000, // 12: 1.0e+12 << 24
    0x9184_e72a_0000_0000, // 13: 1.0e+13 << 20
    0xb5e6_20f4_8000_0000, // 14: 1.0e+14 << 17
    0xe35f_a931_a000_0000, // 15: 1.0e+15 << 14
    0x8e1b_c9bf_0400_0000, // 16: 1.0e+16 << 10
    0xb1a2_bc2e_c500_0000, // 17: 1.0e+17 << 7
    0xde0b_6b3a_7640_0000, // 18: 1.0e+18 << 4
    0x8ac7_2304_89e8_0000, // 19: 1.0e+19 >> 0
    0xad78_ebc5_ac62_0000, // 20: 1.0e+20 >> 3
    0xd8d7_26b7_177a_8000, // 21: 1.0e+21 >> 6
    0x8786_7832_6eac_9000, // 22: 1.0e+22 >> 10
    0xa968_163f_0a57_b400, // 23: 1.0e+23 >> 13
    0xd3c2_1bce_cced_a100, // 24: 1.0e+24 >> 16
    0x8459_5161_4014_84a0, // 25: 1.0e+25 >> 20
    0xa56f_a5b9_9019_a5c8, // 26: 1.0e+26 >> 23
];

const A_SCALE: [u64; 26] = [
    0x8049_a4ac_0c58_11ae, //  0: 1.0e-351 << 1229
    0xcf42_894a_5dce_35ea, //  1: 1.0e-324 << 1140
    0xa76c_5823_38ed_2621, //  2: 1.0e-297 << 1050
    0x873e_4f75_e222_4e68, //  3: 1.0e-270 << 960
    0xda7f_5bf5_9096_6848, //  4: 1.0e-243 << 871
    0xb080_392c_c434_9dec, //  5: 1.0e-216 << 781
    0x8e93_8662_882a_f53e, //  6: 1.0e-189 << 691
    0xe658_29b3_046b_0afa, //  7: 1.0e-162 << 602
    0xba12_1a46_50e4_ddeb, //  8: 1.0e-135 << 512
    0x964e_858c_91ba_2655, //  9: 1.0e-108 << 422
    0xf2d5_6790_ab41_c2a2, // 10: 1.0e-81 << 333
    0xc428_d05a_a475_1e4c, // 11: 1.0e-54 << 243
    0x9e74_d1b7_91e0_7e48, // 12: 1.0e-27 << 153
    0xcccc_cccc_cccc_cccc, // 13: 1.0e-1 << 67
    0xcecb_8f27_f420_0f3a, // 14: 1.0e+27 >> 26
    0xa70c_3c40_a64e_6c51, // 15: 1.0e+54 >> 116
    0x86f0_ac99_b4e8_dafd, // 16: 1.0e+81 >> 206
    0xda01_ee64_1a70_8de9, // 17: 1.0e+108 >> 295
    0xb01a_e745_b101_e9e4, // 18: 1.0e+135 >> 385
    0x8e41_ade9_fbeb_c27d, // 19: 1.0e+162 >> 475
    0xe5d3_ef28_2a24_2e81, // 20: 1.0e+189 >> 564
    0xb9a7_4a06_37ce_2ee1, // 21: 1.0e+216 >> 654
    0x95f8_3d0a_1fb6_9cd9, // 22: 1.0e+243 >> 744
    0xf24a_01a7_3cf2_dccf, // 23: 1.0e+270 >> 833
    0xc3b8_3581_09e8_4f07, // 24: 1.0e+297 >> 923
    0x9e19_db92_b4e3_1ba9, // 25: 1.0e+324 >> 1013
];

const A_SCALE_LO: [u32; 26] = [
    0x205b_896d, //  0
    0x5206_4cad, //  1
    0xaf2a_f2b8, //  2
    0x5a77_44a7, //  3
    0xaf39_a475, //  4
    0xbd8d_794e, //  5
    0x547e_b47b, //  6
    0x0cb4_a5a3, //  7
    0x92f3_4d62, //  8
    0x3a6a_07f9, //  9
    0xfae2_7299, // 10
    0xaa97_e14c, // 11
    0x775e_a265, // 12
    0xcccc_cccc, // 13
    0x0000_0000, // 14
    0x9990_90b6, // 15
    0x69a0_28bb, // 16
    0xe80e_6f48, // 17
    0x5ec0_5dd0, // 18
    0x1458_8f14, // 19
    0x8f16_68c9, // 20
    0x6d95_3e2c, // 21
    0x4abd_af10, // 22
    0xbc63_3b39, // 23
    0x0a86_2f81, // 24
    0x6c07_a2c2, // 25
];

#[inline]
#[allow(clippy::cast_possible_truncation)]
fn mul128(a: u64, b: u64) -> (u64, u64) {
    let p = u128::from(a) * u128::from(b);
    ((p >> 64) as u64, p as u64)
}

#[inline]
#[allow(clippy::cast_possible_truncation)]
fn mul160(ah: u64, al: u32, b: u64) -> (u64, u32) {
    let (p1h, p1l) = mul128(ah, b);
    let (p2h, _) = mul128(u64::from(al) << 32, b);
    let mid = u128::from(p1l) + u128::from(p2h);
    let carry = (mid >> 64) as u64;
    let hi = p1h.wrapping_add(carry);
    let lo = ((mid as u64) >> 32) as u32;
    (hi, lo)
}

#[allow(clippy::many_single_char_names)]
fn power_of_ten(p: i32) -> (u64, u32) {
    debug_assert!((POWERS_OF_10_FIRST..=POWERS_OF_10_LAST).contains(&p));
    let (mut g, mut n) = if p < 0 {
        if p == -1 {
            return (A_SCALE[13], A_SCALE_LO[13]);
        }
        (p / 27, p % 27)
    } else if p < 27 {
        return (A_BASE[usize::try_from(p).unwrap_or(0)], 0);
    } else {
        (p / 27, p % 27)
    };
    if n < 0 {
        g -= 1;
        n += 27;
    }
    let s_idx = usize::try_from(g + 13).unwrap_or(0);
    let s = A_SCALE[s_idx];
    let s_lo = A_SCALE_LO[s_idx];
    if n == 0 {
        return (s, s_lo);
    }
    let (mut x, mut lo) = mul160(s, s_lo, A_BASE[usize::try_from(n).unwrap_or(0)]);
    if (x & (1_u64 << 63)) == 0 {
        x = (x << 1) | u64::from((lo >> 31) & 1);
        lo = (lo << 1) | 1;
    }
    (x, lo)
}

#[inline]
const fn pwr10to2(p: i32) -> i32 {
    (p * 108_853) >> 15
}

#[inline]
const fn pwr2to10(e: i32) -> i32 {
    (e * 78_913) >> 18
}

#[allow(clippy::many_single_char_names)]
fn fp2_convert10(m: u64, e: i32, n: i32) -> (u64, i32) {
    debug_assert!((1..=18).contains(&n));
    let p = n - 1 - pwr2to10(e + 63);
    let (p10, _) = power_of_ten(p);
    let (mut h, _) = mul128(m, p10);
    if n == 18 {
        let shift = u32::try_from(-(e + pwr10to2(p) + 2)).unwrap_or(0);
        h >>= shift;
        (u64::midpoint(h, (h << 1) & 2), -p)
    } else {
        let shift = u32::try_from(-(e + pwr10to2(p) + 1)).unwrap_or(0);
        (h >> shift, -p)
    }
}

#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::many_single_char_names,
    clippy::similar_names
)]
fn fp10_convert2(d: u64, p: i32) -> f64 {
    if p < POWERS_OF_10_FIRST {
        return 0.0;
    }
    if p > POWERS_OF_10_LAST {
        return f64::INFINITY;
    }
    let b = (64 - d.leading_zeros()) as i32;
    let lp = pwr10to2(p);
    let mut e = 53 - b - lp;
    if e > 1074 {
        if e >= 1130 {
            return 0.0;
        }
        e = 1074;
    }
    let s = -(e - (64 - b) + lp + 3);
    let (mut pwr10_hi, mut pwr10_lo) = power_of_ten(p);
    if pwr10_lo != 0 {
        pwr10_hi = pwr10_hi.wrapping_add(1);
        pwr10_lo = !pwr10_lo;
    }
    let x = d << (64 - b).cast_unsigned();
    let (mut hi, lo) = mul128(x, pwr10_hi);
    let mid1 = (lo >> 32) as u32;
    let s_u = s.cast_unsigned();
    let mask = if s_u >= 64 {
        u64::MAX
    } else {
        (1_u64 << s_u) - 1
    };
    let mut sticky = 1_u64;
    if (hi & mask) == 0 {
        let (_, lo2) = mul128(x, u64::from(pwr10_lo) << 32);
        let mid2 = (lo2 >> 32) as u32;
        sticky = u64::from(mid1.wrapping_sub(mid2) > 1);
        if mid1 < mid2 {
            hi = hi.wrapping_sub(1);
        }
    }
    let mut u = (if s_u >= 64 { 0 } else { hi >> s_u }) | sticky;
    let adj = u64::from(u >= (1_u64 << 55) - 2);
    if adj != 0 {
        u = (u >> adj) | (u & 1);
        e -= adj as i32;
    }
    let mut m = (u + 1 + ((u >> 2) & 1)) >> 2;
    if e <= -972 {
        return f64::INFINITY;
    }
    if (m & (1_u64 << 52)) != 0 {
        m = (m & !(1_u64 << 52)) | (u64::from((1075 - e).cast_unsigned()) << 52);
    }
    f64::from_bits(m)
}

#[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
fn sqlite_fp_decode(r: f64, i_round: usize, mx_round: usize) -> (bool, Vec<u8>, i32) {
    let mut neg = false;
    let abs_r = if r < 0.0 {
        neg = true;
        -r
    } else if r == 0.0 {
        return (false, vec![b'0'], 1);
    } else {
        r
    };
    let bits = abs_r.to_bits();
    let mut e = ((bits >> 52) & 0x7ff) as i32;
    let mut v = bits & 0x000f_ffff_ffff_ffff;
    if e == 0 {
        let nn = v.leading_zeros() as i32;
        v <<= nn.cast_unsigned();
        e = -1074 - nn;
    } else {
        v = (v << 11) | (1_u64 << 63);
        e -= 1086;
    }
    let req_digits = if i_round == 0 || i_round >= 16 {
        18
    } else {
        (i_round + 3) as i32
    };
    let (dec, exp) = fp2_convert10(v, e, req_digits);

    let mut digits = dec.to_string().into_bytes();
    let n_orig = digits.len();
    let mut i_dp = (n_orig as i32) + exp;
    let mut round = i_round;

    if round > 0 && (round < digits.len() || digits.len() > mx_round) {
        if round > mx_round {
            round = mx_round;
        }
        if round == 17 && digits.len() > 15 {
            if digits[15] == b'9' && digits[14] == b'9' {
                let mut jj = 14_usize;
                while jj > 0 && digits[jj - 1] == b'9' {
                    jj -= 1;
                }
                let v2 = if jj == 0 {
                    1_u64
                } else {
                    let mut acc = 0_u64;
                    for &d in &digits[..jj] {
                        acc = acc * 10 + u64::from(d - b'0');
                    }
                    acc + 1
                };
                if abs_r.to_bits() == fp10_convert2(v2, exp + (n_orig - jj) as i32).to_bits() {
                    round = jj + 1;
                }
            } else if i_dp >= (n_orig as i32)
                || (digits[15] == b'0' && digits[14] == b'0' && digits[13] == b'0')
            {
                let mut jj = 13_usize;
                while jj > 0 && digits[jj - 1] == b'0' {
                    jj -= 1;
                }
                let mut v2 = 0_u64;
                for &d in &digits[..jj] {
                    v2 = v2 * 10 + u64::from(d - b'0');
                }
                if abs_r.to_bits() == fp10_convert2(v2, exp + (n_orig - jj) as i32).to_bits() {
                    round = jj + 1;
                }
            }
        }
        let carry = digits.get(round).copied().is_some_and(|b| b >= b'5');
        digits.truncate(round);
        if carry {
            let mut j = digits.len();
            while j > 0 {
                j -= 1;
                if digits[j] < b'9' {
                    digits[j] += 1;
                    break;
                }
                digits[j] = b'0';
                if j == 0 {
                    digits.insert(0, b'1');
                    i_dp += 1;
                }
            }
        }
    }
    while digits.len() > 1 && digits.last() == Some(&b'0') {
        digits.pop();
    }
    (neg, digits, i_dp)
}

/// Formats an IEEE-754 `f64` using SQLite 3.54.1's generic `%!.*g` rules.
///
/// Matches `upstream/sqlite/src/printf.c` (`etGENERIC` with `flag_altform2` `'!'`
/// when `alt_form2` is `true`).
#[must_use]
#[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
pub fn format_sqlite_real_generic(
    r: f64,
    precision: usize,
    upper: bool,
    alt_form2: bool,
) -> String {
    if r.is_nan() {
        return "NaN".to_owned();
    }
    if r.is_infinite() {
        return if r.is_sign_negative() {
            "-Inf".to_owned()
        } else {
            "Inf".to_owned()
        };
    }
    let prec = precision.max(1);
    let mx_round = if alt_form2 { 20 } else { 16 };
    let (neg, digits, i_dp) = sqlite_fp_decode(r, prec, mx_round);
    let exp = i_dp - 1;
    let max_fixed_exp = (prec - 1) as i32;
    let use_exp = exp < -4 || exp > max_fixed_exp;
    let mut out = String::with_capacity(digits.len() + 12);
    if neg {
        out.push('-');
    }
    if use_exp {
        out.push(digits[0] as char);
        if digits.len() > 1 {
            out.push('.');
            for &d in &digits[1..] {
                out.push(d as char);
            }
        } else if alt_form2 {
            out.push_str(".0");
        }
        out.push(if upper { 'E' } else { 'e' });
        if exp < 0 {
            out.push('-');
            let e_abs = exp.unsigned_abs();
            let _ = write!(out, "{e_abs:02}");
        } else {
            out.push('+');
            let _ = write!(out, "{exp:02}");
        }
    } else if i_dp <= 0 {
        out.push_str("0.");
        for _ in 0..(-i_dp) {
            out.push('0');
        }
        for &d in &digits {
            out.push(d as char);
        }
    } else {
        let dp = usize::try_from(i_dp).unwrap_or(0);
        if dp >= digits.len() {
            for &d in &digits {
                out.push(d as char);
            }
            for _ in digits.len()..dp {
                out.push('0');
            }
            if alt_form2 {
                out.push_str(".0");
            }
        } else {
            for &d in &digits[..dp] {
                out.push(d as char);
            }
            out.push('.');
            for &d in &digits[dp..] {
                out.push(d as char);
            }
        }
    }
    out
}

/// Formats an IEEE-754 `f64` identically to SQLite 3.54.1's `vdbeMemRenderNum` (`%!.17g`).
///
/// Used canonically for `CAST(r AS TEXT)`, `||`, `TEXT` affinity storage, string scalar
/// functions, `GROUP_CONCAT`, `printf('%s', r)`, and `sqlite-cli` output rendering.
#[must_use]
pub fn format_sqlite_real(r: f64) -> String {
    format_sqlite_real_generic(r, 17, false, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_sqlite_3541_cast_text_vectors() {
        let cases = [
            (0.0, "0.0"),
            (-0.0, "0.0"),
            (1.0, "1.0"),
            (-1.0, "-1.0"),
            (12_345_678_901_234.0, "12345678901234.0"),
            (1e14, "100000000000000.0"),
            (1e15, "1000000000000000.0"),
            (1e16, "10000000000000000.0"),
            (-1e16, "-10000000000000000.0"),
            (1e17, "1.0e+17"),
            (-1e17, "-1.0e+17"),
            (1e20, "1.0e+20"),
            (1.5e20, "1.5e+20"),
            (-1e20, "-1.0e+20"),
            (0.5, "0.5"),
            (0.0001, "0.0001"),
            (0.000_099_999_999_999_999_99, "9.9999999999999991e-05"),
            (1e-4, "0.0001"),
            (1e-5, "1.0e-05"),
            (1.234_567_890_123_456_7, "1.2345678901234567"),
            (0.1 + 0.2, "0.30000000000000004"),
            (1.0 / 3.0, "0.33333333333333332"),
            (2.0 / 3.0, "0.66666666666666663"),
            (1.0 / 7.0, "0.14285714285714285"),
            (0.1, "0.1"),
            (0.2, "0.2"),
            (0.3, "0.3"),
            (std::f64::consts::PI, "3.1415926535897931"),
            (std::f64::consts::E, "2.7182818284590451"),
            (5e-324, "4.9406564584124654e-324"),
            (1.797_693_134_862_315_7e308, "1.7976931348623157e+308"),
            (f64::INFINITY, "Inf"),
            (f64::NEG_INFINITY, "-Inf"),
        ];
        for (input, expected) in cases {
            assert_eq!(
                format_sqlite_real(input),
                expected,
                "mismatch for {input:e} (bits={:016x})",
                input.to_bits()
            );
        }
    }

    #[test]
    fn matches_sqlite_3541_printf_15g_and_17g() {
        assert_eq!(
            format_sqlite_real_generic(0.1 + 0.2, 15, false, true),
            "0.3"
        );
        assert_eq!(
            format_sqlite_real_generic(1.0 / 3.0, 15, false, true),
            "0.333333333333333"
        );
        assert_eq!(format_sqlite_real_generic(1e15, 15, false, true), "1.0e+15");
        assert_eq!(
            format_sqlite_real_generic(1e15, 17, false, true),
            "1000000000000000.0"
        );
        assert_eq!(
            format_sqlite_real_generic(0.000_099_999_999_999_999_99, 15, false, true),
            "0.0001"
        );
        assert_eq!(format_sqlite_real_generic(-0.0, 15, false, true), "0.0");
        assert_eq!(format_sqlite_real_generic(-0.0, 17, false, true), "0.0");
        assert_eq!(
            format_sqlite_real_generic(5e-324, 15, false, true),
            "4.94065645841247e-324"
        );
        assert_eq!(
            format_sqlite_real_generic(1.797_693_134_862_315_7e308, 15, false, true),
            "1.79769313486232e+308"
        );
    }
}
