mod reduce;
mod reduce_large;

use libm::scalbn;
use reduce_large::rem_pio2_large;

const TINY: u32 = 0x3e40_0000;
const PI_OVER_FOUR: u32 = 0x3fe9_21fb;
const COS_SPLIT: u32 = 0x3fd3_3333;
const COS_FIXED_OFFSET: u32 = 0x3fe9_0000;

// The fdlibm minimax polynomials are shared by both verified releases.
const SIN: [f64; 6] = [
    f64::from_bits(0xbfc5555555555549),
    f64::from_bits(0x3f8111111110f8a6),
    f64::from_bits(0xbf2a01a019c161d5),
    f64::from_bits(0x3ec71de357b1fe7d),
    f64::from_bits(0xbe5ae5e68a2b9ceb),
    f64::from_bits(0x3de5d93a5acfd57c),
];
const COS: [f64; 6] = [
    f64::from_bits(0x3fa555555555554c),
    f64::from_bits(0xbf56c16c16c15177),
    f64::from_bits(0x3efa01a019cb1590),
    f64::from_bits(0xbe927e4f809c52ad),
    f64::from_bits(0x3e21ee9ebdb4b1c4),
    f64::from_bits(0xbda8fae9be8838d4),
];

fn high_abs(value: f64) -> u32 {
    (value.abs().to_bits() >> 32) as u32
}

fn polynomial<const FUSED: bool>(square: f64, coefficients: &[f64]) -> f64 {
    let (&last, rest) = coefficients.split_last().unwrap();
    rest.iter().rev().fold(last, |sum, &coefficient| {
        if FUSED {
            square.mul_add(sum, coefficient)
        } else {
            square * sum + coefficient
        }
    })
}

fn reduced_sine<const FUSED: bool>(value: f64, tail: Option<f64>) -> f64 {
    if !FUSED && high_abs(value) < TINY {
        return value;
    }
    let square = value * value;
    let cubic = value * square;
    let higher_terms = polynomial::<FUSED>(square, &SIN[1..]);
    match (FUSED, tail) {
        (true, Some(tail)) => {
            let tail_term = (-cubic).mul_add(higher_terms, 0.5 * tail);
            let correction = (-square).mul_add(tail_term, tail);
            value + cubic.mul_add(SIN[0], correction)
        }
        (true, None) => cubic.mul_add(square.mul_add(higher_terms, SIN[0]), value),
        (false, Some(tail)) => {
            value - ((square * (0.5 * tail - cubic * higher_terms) - tail) - cubic * SIN[0])
        }
        (false, None) => value + cubic * (SIN[0] + square * higher_terms),
    }
}

fn reduced_cosine<const FUSED: bool>(value: f64, tail: f64, high_word: u32) -> f64 {
    if !FUSED && high_word < TINY {
        return 1.0;
    }
    let square = value * value;
    let higher_terms = polynomial::<FUSED>(square, &COS);
    let tail_term = value * tail;
    let fourth = square * square;
    if FUSED && high_word <= COS_SPLIT {
        return 1.0 - 0.5f64.mul_add(square, (-fourth).mul_add(higher_terms, tail_term));
    }
    if !FUSED && high_word < COS_SPLIT {
        return 1.0 - (0.5 * square - (square * (square * higher_terms) - tail_term));
    }

    let offset = if high_word > COS_FIXED_OFFSET {
        0.28125
    } else {
        f64::from_bits(u64::from(high_word - 0x0020_0000) << 32)
    };
    let (quadratic, correction) = if FUSED {
        (
            0.5f64.mul_add(square, -offset),
            fourth.mul_add(higher_terms, -tail_term),
        )
    } else {
        (
            0.5 * square - offset,
            square * (square * higher_terms) - tail_term,
        )
    };
    (1.0 - offset) - (quadratic - correction)
}

pub(super) fn evaluate<const FUSED: bool, const COSINE: bool>(input: f64) -> f64 {
    let input_high = high_abs(input);
    if input_high < TINY {
        return if COSINE { 1.0 } else { input };
    }
    if input_high <= PI_OVER_FOUR {
        return if COSINE {
            reduced_cosine::<FUSED>(input, 0.0, input_high)
        } else {
            reduced_sine::<FUSED>(input, None)
        };
    }
    if !input.is_finite() {
        return f64::NAN;
    }

    let (quadrant, value, tail) = reduce::rem_pio2(input);
    let quadrant = (quadrant + i32::from(COSINE)) & 3;
    let result = if quadrant & 1 == 0 {
        reduced_sine::<FUSED>(value, Some(tail))
    } else {
        // Temurin 17's Arm cosine reduction selects the offset from the original
        // magnitude. Every input that reached reduction exceeds that offset threshold.
        let high_word = if FUSED { input_high } else { high_abs(value) };
        reduced_cosine::<FUSED>(value, tail, high_word)
    };
    if quadrant & 2 == 0 {
        result
    } else {
        -result
    }
}

#[cfg(test)]
mod tests {
    use super::evaluate;

    #[test]
    fn matches_both_released_arm_profiles_at_rounding_boundaries() {
        // Input, Temurin 11 sine/cosine, and Temurin 17 sine/cosine as binary64 bits.
        let cases = [
            (
                0x0000000000000000,
                0x0000000000000000,
                0x3ff0000000000000,
                0x0000000000000000,
                0x3ff0000000000000,
            ),
            (
                0x8000000000000000,
                0x8000000000000000,
                0x3ff0000000000000,
                0x8000000000000000,
                0x3ff0000000000000,
            ),
            (
                0xc000000000000000,
                0xbfed18f6ead1b446,
                0xbfdaa22657537205,
                0xbfed18f6ead1b446,
                0xbfdaa22657537205,
            ),
            (
                0x0000000000000001,
                0x0000000000000001,
                0x3ff0000000000000,
                0x0000000000000001,
                0x3ff0000000000000,
            ),
            (
                0x8000000000000001,
                0x8000000000000001,
                0x3ff0000000000000,
                0x8000000000000001,
                0x3ff0000000000000,
            ),
            (
                0x0010000000000000,
                0x0010000000000000,
                0x3ff0000000000000,
                0x0010000000000000,
                0x3ff0000000000000,
            ),
            (
                0x7fefffffffffffff,
                0x3f7452fc98b34e97,
                0xbfefffe62ecfab75,
                0x3f7452fc98b34e97,
                0xbfefffe62ecfab76,
            ),
            (
                0x400921fb54442d18,
                0x3ca1a62633145c07,
                0xbff0000000000000,
                0x3ca1a62633145c07,
                0xbff0000000000000,
            ),
            (
                0x3ff921fb54442d18,
                0x3ff0000000000000,
                0x3c91a62633145c07,
                0x3ff0000000000000,
                0x3c91a62633145c07,
            ),
            (
                0x3fefffffffffffff,
                0x3feaed548f090ced,
                0x3fe14a280fb5068c,
                0x3feaed548f090cee,
                0x3fe14a280fb5068c,
            ),
            (
                0xea74cff6c9d23c4f,
                0x3fefcd2fde7ade93,
                0x3fbc78139409f9f0,
                0x3fefcd2fde7ade94,
                0x3fbc78139409f9f0,
            ),
        ];
        for (input, sin11, cos11, sin17, cos17) in cases {
            let value = f64::from_bits(input);
            assert_eq!(evaluate::<false, false>(value).to_bits(), sin11);
            assert_eq!(evaluate::<false, true>(value).to_bits(), cos11);
            assert_eq!(evaluate::<true, false>(value).to_bits(), sin17);
            assert_eq!(evaluate::<true, true>(value).to_bits(), cos17);
        }
        assert!(evaluate::<false, false>(f64::INFINITY).is_nan());
        assert!(evaluate::<true, true>(f64::NAN).is_nan());
    }
}
