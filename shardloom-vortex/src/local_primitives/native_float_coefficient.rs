//! Signed addition for the exact moving total. A coefficient keeps one
//! fixed-size allocation and the smallest interval containing its nonzero
//! words. Integer and IEEE observations each contribute at most two words.

use super::{LIMBS, Result, failed};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Coefficient {
    words: [u64; LIMBS],
    first: u8,
    end: u8,
    negative: bool,
}

impl Default for Coefficient {
    fn default() -> Self {
        Self {
            words: [0; LIMBS],
            first: 0,
            end: 0,
            negative: false,
        }
    }
}

impl Coefficient {
    pub(super) fn is_zero(&self) -> bool {
        self.end == 0
    }

    pub(super) fn parts(&self) -> (&[u64; LIMBS], std::ops::Range<usize>, bool) {
        (
            &self.words,
            usize::from(self.first)..usize::from(self.end),
            self.negative,
        )
    }

    pub(super) fn has_carry_room(&self) -> bool {
        usize::from(self.end) < LIMBS
    }

    pub(super) fn add_term(&mut self, value: u64, shift: usize, negative: bool) -> Result<()> {
        if value == 0 {
            return Ok(());
        }
        let offset = shift % 64;
        let high = if offset == 0 {
            0
        } else {
            value >> (64 - offset)
        };
        let parts = [value << offset, high];
        let first = usize::from(parts[0] == 0);
        let end = 1 + usize::from(high != 0);
        self.combine(shift / 64 + first, &parts[first..end], negative)
    }

    pub(super) fn merge(&mut self, other: &Self) -> Result<()> {
        let first = usize::from(other.first);
        self.combine(
            first,
            &other.words[first..usize::from(other.end)],
            other.negative,
        )
    }

    /// A caller without carry room must stage any potentially overflowing sum.
    /// The incoming slice has no zero edge words, even for a shifted term.
    fn combine(&mut self, start: usize, words: &[u64], negative: bool) -> Result<()> {
        if words.is_empty() {
            return Ok(());
        }
        debug_assert_ne!(words[0], 0);
        debug_assert_ne!(words[words.len() - 1], 0);
        let end = start + words.len();
        if end > LIMBS {
            return Err(failed("wide total overflow"));
        }
        let (mut lo, mut hi) = (usize::from(self.first), usize::from(self.end));
        let writes;
        if self.is_zero() {
            self.words[start..end].copy_from_slice(words);
            writes = words.len();
            self.negative = negative;
            lo = start;
            hi = end;
        } else if self.negative == negative {
            writes = add(&mut self.words[start..], words)?;
            let stop = start + writes;
            lo = lo.min(start);
            hi = hi.max(stop);
        } else {
            // Compare from the high end. Equal high words still leave
            // the old magnitude larger if it extends below the incoming slice.
            let order = hi
                .cmp(&end)
                .then_with(|| self.words[start..end].iter().rev().cmp(words.iter().rev()))
                .then_with(|| start.cmp(&lo));
            lo = lo.min(start);
            hi = hi.max(end);
            writes = hi - lo;
            if order.is_eq() {
                self.words[lo..hi].fill(0);
                self.negative = false;
                lo = 0;
                hi = 0;
            } else {
                let reverse = order.is_lt();
                subtract(&mut self.words[lo..hi], start - lo, words, reverse);
                if reverse {
                    self.negative = negative;
                }
            }
        }
        debug_assert!((1..=LIMBS).contains(&writes));
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.window_coefficient_words += writes as u64;
        });
        // A carry can clear low words. Borrow or cancellation can clear
        // either edge. The empty value always has the same positive sign.
        while lo < hi && self.words[lo] == 0 {
            lo += 1;
        }
        while lo < hi && self.words[hi - 1] == 0 {
            hi -= 1;
        }
        debug_assert!(lo < hi || hi == 0);
        self.first = u8::try_from(lo).map_err(|_| failed("wide total overflow"))?;
        self.end = u8::try_from(hi).map_err(|_| failed("wide total overflow"))?;
        Ok(())
    }
}

fn add(target: &mut [u64], words: &[u64]) -> Result<usize> {
    let mut carry = false;
    for (left, &right) in target.iter_mut().zip(words) {
        let (sum, first) = left.overflowing_add(right);
        let (sum, second) = sum.overflowing_add(u64::from(carry));
        *left = sum;
        carry = first || second;
    }
    let mut stop = words.len();
    while carry {
        let word = target
            .get_mut(stop)
            .ok_or_else(|| failed("wide total overflow"))?;
        (*word, carry) = word.overflowing_add(1);
        stop += 1;
    }
    Ok(stop)
}

fn subtract(target: &mut [u64], start: usize, words: &[u64], reverse: bool) {
    let mut borrow = false;
    for (i, resident) in target.iter_mut().enumerate() {
        let incoming = if (start..start + words.len()).contains(&i) {
            words[i - start]
        } else {
            0
        };
        let (left, right) = if reverse {
            (incoming, *resident)
        } else {
            (*resident, incoming)
        };
        let (diff, first) = left.overflowing_sub(right);
        let (diff, second) = diff.overflowing_sub(u64::from(borrow));
        *resident = diff;
        borrow = first || second;
    }
    debug_assert!(!borrow, "magnitude comparison precedes subtraction");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_float_total_active_words_match_full_scan_after_each_move() {
        let mut value = Coefficient::default();
        // Move the low and high edges independently, including zero,
        // cross-word borrows and a carry into a previously vacant word.
        for remove in [false, true] {
            for step in 0..2048_usize {
                let shift = if remove { (step * 331) % 2048 } else { step };
                let magnitude = u64::MAX - (shift as u64 * 7919);
                value
                    .add_term(magnitude, shift, (shift % 3 == 1) ^ remove)
                    .unwrap();
                let (words, active, _) = value.parts();
                let first = words.iter().position(|&x| x != 0).unwrap_or(0);
                let end = words.iter().rposition(|&x| x != 0).map_or(0, |i| i + 1);
                assert_eq!(active, first..end);
            }
        }
        assert_eq!(value, Coefficient::default());
    }

    #[test]
    fn native_float_total_borrow_crosses_every_gap_and_carry_restores_the_edge() {
        for high in 1..LIMBS {
            for negative in [false, true] {
                let mut unit = Coefficient::default();
                unit.add_term(1, high * 64, negative).unwrap();
                let mut difference = unit;
                difference.add_term(1, 0, !negative).unwrap();
                assert_eq!(difference.first, 0);
                assert_eq!(usize::from(difference.end), high);
                assert_eq!(difference.negative, negative);
                assert!(difference.words[..high].iter().all(|&n| n == u64::MAX));
                assert!(difference.words[high..].iter().all(|&n| n == 0));

                let mut reverse = Coefficient::default();
                reverse.add_term(1, 0, !negative).unwrap();
                reverse.merge(&unit).unwrap();
                assert_eq!(reverse, difference);
                difference.add_term(1, 0, negative).unwrap();
                assert_eq!(difference, unit);
                difference.add_term(1, high * 64, !negative).unwrap();
                assert_eq!(difference, Coefficient::default());
            }
        }
    }

    #[test]
    fn native_float_total_compares_equal_high_prefixes_with_separate_low_words() {
        for shift in 0..64 {
            let mut small = Coefficient::default();
            small.add_term(1 << 63, shift, true).unwrap();
            small.add_term(u64::MAX, 1024 + shift, true).unwrap();
            let mut large = small;
            large.add_term(1, 1, true).unwrap();
            let mut opposite = Coefficient::default();
            opposite.add_term(u64::MAX, 1024 + shift, false).unwrap();
            opposite.add_term(1 << 63, shift, false).unwrap();
            let mut reverse = opposite;
            reverse.merge(&large).unwrap();
            large.merge(&opposite).unwrap();
            let mut expected = Coefficient::default();
            expected.add_term(1, 1, true).unwrap();
            assert_eq!(large, expected);
            assert_eq!(reverse, expected);
            small.merge(&opposite).unwrap();
            assert_eq!(small, Coefficient::default());
        }
    }
}
