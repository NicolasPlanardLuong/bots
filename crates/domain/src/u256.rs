//! Arithmétique entière non signée 256 bits pur `std` sans `unsafe` (`REQ-DOM-005`, `REQ-DOM-006`).

use std::cmp::Ordering;

use crate::DomainError;

/// Entier non signé 256 bits représenté en little-endian (`limbs[0]` = poids faible).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct U256(pub(crate) [u64; 4]);

impl Ord for U256 {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0[3]
            .cmp(&other.0[3])
            .then_with(|| self.0[2].cmp(&other.0[2]))
            .then_with(|| self.0[1].cmp(&other.0[1]))
            .then_with(|| self.0[0].cmp(&other.0[0]))
    }
}

impl PartialOrd for U256 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl U256 {
    pub(crate) const ZERO: Self = Self([0, 0, 0, 0]);
    pub(crate) const ONE: Self = Self([1, 0, 0, 0]);

    #[inline]
    pub(crate) const fn is_zero(self) -> bool {
        self.0[0] == 0 && self.0[1] == 0 && self.0[2] == 0 && self.0[3] == 0
    }

    #[inline]
    pub(crate) const fn from_u128(v: u128) -> Self {
        Self([v as u64, (v >> 64) as u64, 0, 0])
    }

    #[inline]
    pub(crate) const fn to_u128(self) -> Option<u128> {
        if self.0[2] == 0 && self.0[3] == 0 {
            Some(((self.0[1] as u128) << 64) | (self.0[0] as u128))
        } else {
            None
        }
    }

    pub(crate) fn checked_add(self, rhs: Self) -> Option<Self> {
        let mut out = [0u64; 4];
        let mut carry = 0u128;
        for (dst, (a, b)) in out.iter_mut().zip(self.0.iter().zip(rhs.0.iter())) {
            let sum = (*a as u128) + (*b as u128) + carry;
            *dst = sum as u64;
            carry = sum >> 64;
        }
        if carry != 0 { None } else { Some(Self(out)) }
    }

    pub(crate) fn wrapping_sub(self, rhs: Self) -> Self {
        let mut out = [0u64; 4];
        let mut borrow = 0u128;
        for (dst, (a, b)) in out.iter_mut().zip(self.0.iter().zip(rhs.0.iter())) {
            let a_val = *a as u128;
            let sub = (*b as u128) + borrow;
            if a_val >= sub {
                *dst = (a_val - sub) as u64;
                borrow = 0;
            } else {
                *dst = ((1u128 << 64) + a_val - sub) as u64;
                borrow = 1;
            }
        }
        Self(out)
    }

    pub(crate) fn checked_sub(self, rhs: Self) -> Option<Self> {
        if self < rhs {
            None
        } else {
            Some(self.wrapping_sub(rhs))
        }
    }

    /// Produit exact `u128 × u128 -> U256` (ne déborde jamais sur 256 bits).
    pub(crate) fn mul_u128(a: u128, b: u128) -> Self {
        let a0 = a as u64 as u128;
        let a1 = (a >> 64) as u64 as u128;
        let b0 = b as u64 as u128;
        let b1 = (b >> 64) as u64 as u128;

        let p00 = a0 * b0;
        let p01 = a0 * b1;
        let p10 = a1 * b0;
        let p11 = a1 * b1;

        let l0 = p00 as u64;
        let c0 = p00 >> 64;

        let mid1 = (p01 as u64 as u128) + (p10 as u64 as u128) + c0;
        let l1 = mid1 as u64;
        let c1 = mid1 >> 64;

        let mid2 = (p01 >> 64) + (p10 >> 64) + (p11 as u64 as u128) + c1;
        let l2 = mid2 as u64;
        let c2 = mid2 >> 64;

        let l3 = ((p11 >> 64) + c2) as u64;
        Self([l0, l1, l2, l3])
    }

    /// Produit vérifié `U256 × U256 -> Result<U256, DomainError>`.
    pub(crate) fn checked_mul_u256(self, rhs: Self) -> Result<Self, DomainError> {
        let mut res = [0u64; 8];
        for (i, &a) in self.0.iter().enumerate() {
            let mut carry = 0u128;
            for (j, &b) in rhs.0.iter().enumerate() {
                if let Some(slot) = res.get_mut(i + j) {
                    let prod = (a as u128) * (b as u128) + (*slot as u128) + carry;
                    *slot = prod as u64;
                    carry = prod >> 64;
                }
            }
            if let Some(slot) = res.get_mut(i + 4) {
                let sum = (*slot as u128) + carry;
                *slot = sum as u64;
            }
        }
        if res[4] != 0 || res[5] != 0 || res[6] != 0 || res[7] != 0 {
            Err(DomainError::Overflow)
        } else {
            Ok(Self([res[0], res[1], res[2], res[3]]))
        }
    }

    /// Produit vérifié `U256 × u128 -> Result<U256, DomainError>`.
    pub(crate) fn checked_mul_u128(self, rhs: u128) -> Result<Self, DomainError> {
        self.checked_mul_u256(Self::from_u128(rhs))
    }

    /// Retourne `10^exp` en `U256` (exact jusqu'à `exp = 77`).
    pub(crate) fn pow10(exp: u32) -> Result<Self, DomainError> {
        if exp <= 38 {
            return Ok(Self::from_u128(10u128.pow(exp)));
        }
        let mut acc = Self::from_u128(10u128.pow(38));
        let mut remaining = exp - 38;
        while remaining > 0 {
            let chunk = remaining.min(38);
            acc = acc.checked_mul_u128(10u128.pow(chunk))?;
            remaining -= chunk;
        }
        Ok(acc)
    }

    #[inline]
    fn bit(self, idx: usize) -> u64 {
        let word = match idx / 64 {
            0 => self.0[0],
            1 => self.0[1],
            2 => self.0[2],
            _ => self.0[3],
        };
        (word >> (idx % 64)) & 1
    }

    #[inline]
    fn set_bit(&mut self, idx: usize) {
        let mask = 1u64 << (idx % 64);
        match idx / 64 {
            0 => self.0[0] |= mask,
            1 => self.0[1] |= mask,
            2 => self.0[2] |= mask,
            _ => self.0[3] |= mask,
        }
    }

    #[inline]
    fn shl1_add_bit_with_carry(self, bit: u64) -> (Self, bool) {
        let carry_out = (self.0[3] >> 63) != 0;
        let b0 = (self.0[0] << 1) | (bit & 1);
        let b1 = (self.0[1] << 1) | (self.0[0] >> 63);
        let b2 = (self.0[2] << 1) | (self.0[1] >> 63);
        let b3 = (self.0[3] << 1) | (self.0[2] >> 63);
        (Self([b0, b1, b2, b3]), carry_out)
    }

    /// Division longue binaire exacte `num / den -> (quot, rem)`.
    pub(crate) fn div_rem_u256(num: Self, den: Self) -> Result<(Self, Self), DomainError> {
        if den.is_zero() {
            return Err(DomainError::DivisionByZero);
        }
        if num < den {
            return Ok((Self::ZERO, num));
        }

        let mut quot = Self::ZERO;
        let mut rem = Self::ZERO;
        for i in (0..256).rev() {
            let (shifted, overflow) = rem.shl1_add_bit_with_carry(num.bit(i));
            if overflow || shifted >= den {
                rem = shifted.wrapping_sub(den);
                quot.set_bit(i);
            } else {
                rem = shifted;
            }
        }
        Ok((quot, rem))
    }

    /// Division rapide limb-par-limb par un diviseur `u64` non nul.
    pub(crate) fn div_rem_u64(self, d: u64) -> (Self, u64) {
        let d128 = d as u128;
        let mut rem = 0u128;
        let mut q = [0u64; 4];
        for (dst, &src) in q.iter_mut().rev().zip(self.0.iter().rev()) {
            let cur = (rem << 64) | (src as u128);
            *dst = (cur / d128) as u64;
            rem = cur % d128;
        }
        (Self(q), rem as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn u128_max_mul_and_div_round_trip() {
        let a = u128::MAX;
        let b = u128::MAX;
        let prod = U256::mul_u128(a, b);
        assert!(prod.to_u128().is_none());

        let (q, r) = U256::div_rem_u256(prod, U256::from_u128(a)).unwrap();
        assert_eq!(q.to_u128(), Some(b));
        assert_eq!(r, U256::ZERO);
    }

    #[test]
    fn div_rem_u256_high_divisor_and_zero() {
        let num = U256([u64::MAX, u64::MAX, u64::MAX, u64::MAX]);
        let den = U256([10, 0, 0, 1u64 << 63]);
        let (q, r) = U256::div_rem_u256(num, den).unwrap();
        assert_eq!(q, U256::ONE);
        assert_eq!(r, num.checked_sub(den).unwrap());

        assert_eq!(
            U256::div_rem_u256(num, U256::ZERO),
            Err(DomainError::DivisionByZero)
        );
    }

    #[test]
    fn checked_mul_u256_overflow_boundary() {
        let two_pow_255 = U256([0, 0, 0, 1u64 << 63]);
        assert_eq!(two_pow_255.checked_mul_u128(2), Err(DomainError::Overflow));
        assert!(two_pow_255.checked_mul_u128(1).is_ok());
    }

    #[test]
    fn pow10_and_div_rem_u64() {
        let p56 = U256::pow10(56).unwrap();
        let (q, r) = p56.div_rem_u64(10);
        assert_eq!(r, 0);
        assert_eq!(q, U256::pow10(55).unwrap());
        assert_eq!(U256::pow10(78), Err(DomainError::Overflow));
    }
}
