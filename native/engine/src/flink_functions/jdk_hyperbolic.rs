//! The released JDK 11 and 17 StrictMath hyperbolic rounding paths.
//! Adapted from fdlibm's e_sinh.c, e_cosh.c and s_tanh.c.

// Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
//
// Developed at SunSoft, a Sun Microsystems, Inc. business.
// Permission to use, copy, modify, and distribute this
// software is freely granted, provided that this notice
// is preserved.

const EXPONENT_LIMIT: u32 = 0x4086_2e42;
const HYPERBOLIC_LIMIT: u64 = 0x4086_33ce_8fb9_f87d;

pub(super) fn sinh(value: f64) -> f64 {
    let magnitude = value.abs();
    let high = (magnitude.to_bits() >> 32) as u32;
    let signed_half = 0.5_f64.copysign(value);
    match high {
        ..0x3e30_0000 => value,
        ..0x4036_0000 => {
            let exp_minus_one = libm::expm1(magnitude);
            let denominator = exp_minus_one + 1.0;
            let sum = if magnitude < 1.0 {
                2.0 * exp_minus_one - exp_minus_one * exp_minus_one / denominator
            } else {
                exp_minus_one + exp_minus_one / denominator
            };
            signed_half * sum
        }
        ..EXPONENT_LIMIT => signed_half * libm::exp(magnitude),
        _ if magnitude.to_bits() <= HYPERBOLIC_LIMIT => {
            let root = libm::exp(magnitude * 0.5);
            (signed_half * root) * root
        }
        _ if value.is_nan() => value,
        _ => f64::INFINITY.copysign(value),
    }
}

pub(super) fn cosh(value: f64) -> f64 {
    let magnitude = value.abs();
    let high = (magnitude.to_bits() >> 32) as u32;
    match high {
        ..0x3fd6_2e43 => {
            let exp_minus_one = libm::expm1(magnitude);
            let exp = 1.0 + exp_minus_one;
            if high < 0x3c80_0000 {
                exp
            } else {
                1.0 + exp_minus_one * exp_minus_one / (exp + exp)
            }
        }
        ..0x4036_0000 => {
            let exp = libm::exp(magnitude);
            0.5 * exp + 0.5 / exp
        }
        ..EXPONENT_LIMIT => 0.5 * libm::exp(magnitude),
        _ if magnitude.to_bits() <= HYPERBOLIC_LIMIT => {
            let root = libm::exp(magnitude * 0.5);
            (0.5 * root) * root
        }
        _ if value.is_nan() => value,
        _ => f64::INFINITY,
    }
}

pub(super) fn tanh(value: f64) -> f64 {
    let magnitude = value.abs();
    if value.is_nan() || magnitude.to_bits() < 0x3c80_0000_0000_0000 {
        return value;
    }
    let result = if magnitude < 1.0 {
        let exp_minus_one = libm::expm1(-2.0 * magnitude);
        -exp_minus_one / (exp_minus_one + 2.0)
    } else if magnitude < 22.0 {
        1.0 - 2.0 / (libm::expm1(2.0 * magnitude) + 2.0)
    } else {
        1.0
    };
    result.copysign(value)
}
