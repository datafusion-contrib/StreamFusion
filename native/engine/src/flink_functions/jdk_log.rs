//! The fdlibm e_log.c and e_log10.c evaluation order used by the verified JDKs.

// Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
//
// Developed at SunSoft, a Sun Microsystems, Inc. business.
// Permission to use, copy, modify, and distribute this
// software is freely granted, provided that this notice
// is preserved.

const LN2_HI: f64 = f64::from_bits(0x3fe6_2e42_fee0_0000);
const LN2_LO: f64 = f64::from_bits(0x3dea_39ef_3579_3c76);
const LOG_COEFFICIENTS: [f64; 7] = [
    f64::from_bits(0x3fe5_5555_5555_5593),
    f64::from_bits(0x3fd9_9999_9997_fa04),
    f64::from_bits(0x3fd2_4924_9422_9359),
    f64::from_bits(0x3fcc_71c5_1d8e_78af),
    f64::from_bits(0x3fc7_4664_96cb_03de),
    f64::from_bits(0x3fc3_9a09_d078_c69f),
    f64::from_bits(0x3fc2_f112_df3e_5244),
];

pub(super) fn ln(value: f64) -> f64 {
    let (bits, exponent) = match positive_significand(value) {
        Ok(components) => components,
        Err(result) => return result,
    };
    let significand = ((bits >> 32) & 0x000f_ffff) as i32;
    let half = (significand + 0x0009_5f64) & 0x0010_0000;
    let fraction = with_high_word(bits, significand | (half ^ 0x3ff0_0000)) - 1.0;
    let exponent = exponent + (half >> 20);
    let shift_hi = f64::from(exponent) * LN2_HI;
    let shift_lo = f64::from(exponent) * LN2_LO;
    if ((significand + 2) & 0x000f_ffff) < 3 {
        if fraction == 0.0 {
            return shift_hi + shift_lo;
        }
        let correction = fraction * fraction * (0.5 - (1.0 / 3.0) * fraction);
        return if exponent == 0 {
            fraction - correction
        } else {
            shift_hi - ((correction - shift_lo) - fraction)
        };
    }
    let ratio = fraction / (2.0 + fraction);
    let squared = ratio * ratio;
    let fourth = squared * squared;
    let [a, b, c, d, e, f, g] = LOG_COEFFICIENTS;
    let even = fourth * (b + fourth * (d + fourth * f));
    let odd = squared * (a + fourth * (c + fourth * (e + fourth * g)));
    let correction = odd + even;
    if ((significand - 0x0006_147a) | (0x0006_b851 - significand)) > 0 {
        let half_square = 0.5 * fraction * fraction;
        let tail = ratio * (half_square + correction);
        if exponent == 0 {
            fraction - (half_square - tail)
        } else {
            shift_hi - ((half_square - (tail + shift_lo)) - fraction)
        }
    } else {
        let tail = ratio * (fraction - correction);
        if exponent == 0 {
            fraction - tail
        } else {
            shift_hi - ((tail - shift_lo) - fraction)
        }
    }
}

pub(super) fn log10(value: f64) -> f64 {
    const INV_LN10: f64 = f64::from_bits(0x3fdb_cb7b_1526_e50e);
    const LOG10_2_HI: f64 = f64::from_bits(0x3fd3_4413_509f_6000);
    const LOG10_2_LO: f64 = f64::from_bits(0x3d59_fef3_11f1_2b36);
    let (bits, exponent) = match positive_significand(value) {
        Ok(components) => components,
        Err(result) => return result,
    };
    let shift = i32::from(exponent < 0);
    let scale = f64::from(exponent + shift);
    let high = ((bits >> 32) & 0x000f_ffff) as i32;
    let reduced = with_high_word(bits, high | ((0x3ff - shift) << 20));
    let tail = scale * LOG10_2_LO + INV_LN10 * ln(reduced);
    tail + scale * LOG10_2_HI
}

fn positive_significand(value: f64) -> Result<(u64, i32), f64> {
    if value == 0.0 {
        return Err(f64::NEG_INFINITY);
    }
    if value < 0.0 || value.is_nan() {
        return Err(f64::NAN);
    }
    if value.is_infinite() {
        return Err(value);
    }
    let (normal, shift) = if value.is_subnormal() {
        (value * f64::from_bits(0x4350_0000_0000_0000), 54)
    } else {
        (value, 0)
    };
    let bits = normal.to_bits();
    Ok((bits, (bits >> 52) as i32 - 1023 - shift))
}

fn with_high_word(bits: u64, high: i32) -> f64 {
    f64::from_bits(((high as u64) << 32) | u64::from(bits as u32))
}
