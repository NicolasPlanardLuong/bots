//! Tampons circulaires fixes préalloués sans doublement dynamique (`REQ-OPS2-001`, `ARCHITECTURE_PHASE2.md` §4.1).

use std::fmt;

/// Drapeau `LeadSample` : échantillon valide.
pub const LEAD_FLAG_VALID: u8 = 1 << 0;
/// Drapeau `LeadSample` : carnet expiré / stale.
pub const LEAD_FLAG_STALE: u8 = 1 << 1;
/// Drapeau `LeadSample` : saut NTP détecté avant cet échantillon.
pub const LEAD_FLAG_NTP_JUMP_BEFORE: u8 = 1 << 2;
/// Drapeau `LeadSample` : horodatage venue présent.
pub const LEAD_FLAG_HAS_VENUE_TS: u8 = 1 << 3;
/// Drapeau `LeadSample` : horodatage venue figé.
pub const LEAD_FLAG_VENUE_FROZEN: u8 = 1 << 4;

/// Drapeau `MarkoutSample` : fill propre (vs proxy public).
pub const MARKOUT_FLAG_OWN_FILL: u8 = 1 << 0;
/// Drapeau `MarkoutSample` : horloge calibrée.
pub const MARKOUT_FLAG_CALIBRATED: u8 = 1 << 1;
/// Drapeau `MarkoutSample` : markout maturé disponible.
pub const MARKOUT_FLAG_HAS_MARKOUT: u8 = 1 << 2;
/// Drapeau `MarkoutSample` : exclu pour mid stale (`Delta_stale`).
pub const MARKOUT_FLAG_EXCLUDED_STALE: u8 = 1 << 3;
/// Drapeau `MarkoutSample` : exclu pour saut NTP.
pub const MARKOUT_FLAG_EXCLUDED_NTP: u8 = 1 << 4;

/// Échantillon scalaire compact de la fenêtre `W_lead` (`<= 24 B`).
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct LeadSample {
    pub t_mono_us: u64,
    pub mid: f64,
    pub spread_bps_f32: f32,
    pub flags: u8,
    pub _pad: [u8; 3],
}

/// Échantillon scalaire compact de la fenêtre `W_markout` (`<= 24 B`).
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct MarkoutSample {
    pub t_epoch_ms: u64,
    pub markout_bps: f64,
    pub notional_quote_f32: f32,
    pub flags: u8,
    pub _pad: [u8; 3],
}

const _: () = assert!(std::mem::size_of::<LeadSample>() <= 24);
const _: () = assert!(std::mem::size_of::<MarkoutSample>() <= 24);

/// Erreur de construction d'un tampon circulaire borné.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RingError {
    /// Capacité nulle interdite.
    ZeroCapacity,
}

impl fmt::Display for RingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroCapacity => f.write_str("ring buffer capacity must be >= 1"),
        }
    }
}

impl std::error::Error for RingError {}

/// Tampon circulaire borné sur `Box<[T]>` alloué en une seule fois sans réallocation ni doublement.
#[derive(Debug, Clone)]
pub struct FixedRing<T> {
    buf: Box<[T]>,
    write_pos: usize,
    len: usize,
}

impl<T> FixedRing<T> {
    /// Alloue exactement `capacity` éléments initialisés par `T::default()` sans capacité excédentaire.
    pub fn new(capacity: usize) -> Result<Self, RingError>
    where
        T: Default,
    {
        if capacity == 0 {
            return Err(RingError::ZeroCapacity);
        }
        let mut vec = Vec::with_capacity(capacity);
        vec.resize_with(capacity, T::default);
        Ok(Self {
            buf: vec.into_boxed_slice(),
            write_pos: 0,
            len: 0,
        })
    }

    /// Capacité maximale fixe du tampon (`>= 1`).
    #[inline]
    pub fn capacity(&self) -> usize {
        self.buf.len()
    }

    /// Nombre d'éléments valides stockés (`0..=capacity`).
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Indique si le tampon est vide.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Indique si le tampon est plein (`len == capacity`).
    #[inline]
    pub fn is_full(&self) -> bool {
        self.len == self.buf.len()
    }

    #[inline]
    fn oldest_index(&self) -> usize {
        let cap = self.buf.len();
        if self.write_pos >= self.len {
            self.write_pos - self.len
        } else {
            self.write_pos + (cap - self.len)
        }
    }

    /// Insère un élément en O(1), en écrasant le plus ancien si le tampon est plein.
    pub fn push(&mut self, value: T) {
        let cap = self.buf.len();
        if let Some(slot) = self.buf.get_mut(self.write_pos) {
            *slot = value;
        }
        self.write_pos = if self.write_pos + 1 == cap {
            0
        } else {
            self.write_pos + 1
        };
        if self.len < cap {
            self.len += 1;
        }
    }

    /// Retourne l'élément le plus ancien (`index = 0`), ou `None` si vide.
    #[inline]
    pub fn oldest(&self) -> Option<&T> {
        self.get_chronological(0)
    }

    /// Retourne l'élément le plus récent (`index = len - 1`), ou `None` si vide.
    #[inline]
    pub fn latest(&self) -> Option<&T> {
        self.len
            .checked_sub(1)
            .and_then(|i| self.get_chronological(i))
    }

    /// Accède à l'élément à l'indice chronologique `index` (`0` = plus ancien, `len - 1` = plus récent).
    pub fn get_chronological(&self, index: usize) -> Option<&T> {
        if index >= self.len {
            return None;
        }
        let cap = self.buf.len();
        let oldest = self.oldest_index();
        let rem = cap - oldest;
        let phys = if index < rem {
            oldest + index
        } else {
            index - rem
        };
        self.buf.get(phys)
    }

    /// Itérateur chronologique du plus ancien au plus récent.
    #[inline]
    pub fn iter(&self) -> FixedRingIter<'_, T> {
        FixedRingIter {
            ring: self,
            front: 0,
            back: self.len,
        }
    }

    /// Vide logiquement le tampon en O(1) sans désallouer `Box<[T]>`.
    #[inline]
    pub fn clear(&mut self) {
        self.write_pos = 0;
        self.len = 0;
    }
}

/// Itérateur chronologique à deux extrémités sur `FixedRing<T>`.
#[derive(Debug)]
pub struct FixedRingIter<'a, T> {
    ring: &'a FixedRing<T>,
    front: usize,
    back: usize,
}

impl<'a, T> Iterator for FixedRingIter<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        let item = self.ring.get_chronological(self.front)?;
        self.front += 1;
        Some(item)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.back.saturating_sub(self.front);
        (remaining, Some(remaining))
    }
}

impl<T> DoubleEndedIterator for FixedRingIter<'_, T> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.back -= 1;
        self.ring.get_chronological(self.back)
    }
}

impl<T> ExactSizeIterator for FixedRingIter<'_, T> {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_sizes_respect_24_byte_budget() {
        assert_eq!(std::mem::size_of::<LeadSample>(), 24);
        assert_eq!(std::mem::size_of::<MarkoutSample>(), 24);
        assert!(std::mem::size_of::<LeadSample>() <= 24);
        assert!(std::mem::size_of::<MarkoutSample>() <= 24);
    }

    #[test]
    fn zero_capacity_is_rejected() {
        assert_eq!(
            FixedRing::<LeadSample>::new(0).unwrap_err(),
            RingError::ZeroCapacity
        );
        assert_eq!(
            FixedRing::<MarkoutSample>::new(0).unwrap_err(),
            RingError::ZeroCapacity
        );
    }

    #[test]
    fn wrap_around_preserves_exact_chronological_order() {
        let mut ring = FixedRing::<u64>::new(3).unwrap();
        assert_eq!(ring.capacity(), 3);
        assert_eq!(ring.len(), 0);
        assert!(ring.is_empty());
        assert!(!ring.is_full());
        assert_eq!(ring.oldest(), None);
        assert_eq!(ring.latest(), None);
        assert_eq!(ring.get_chronological(0), None);

        ring.push(10);
        assert_eq!(ring.len(), 1);
        assert_eq!(ring.oldest(), Some(&10));
        assert_eq!(ring.latest(), Some(&10));
        assert_eq!(ring.iter().copied().collect::<Vec<_>>(), vec![10]);

        ring.push(20);
        ring.push(30);
        assert!(ring.is_full());
        assert_eq!(ring.len(), 3);
        assert_eq!(ring.capacity(), 3);
        assert_eq!(ring.oldest(), Some(&10));
        assert_eq!(ring.latest(), Some(&30));
        assert_eq!(ring.iter().copied().collect::<Vec<_>>(), vec![10, 20, 30]);
        assert_eq!(
            ring.iter().rev().copied().collect::<Vec<_>>(),
            vec![30, 20, 10]
        );

        // Overwrite oldest entries across multiple laps.
        ring.push(40);
        assert_eq!(ring.len(), 3);
        assert_eq!(ring.capacity(), 3);
        assert_eq!(ring.oldest(), Some(&20));
        assert_eq!(ring.latest(), Some(&40));
        assert_eq!(ring.iter().copied().collect::<Vec<_>>(), vec![20, 30, 40]);

        ring.push(50);
        ring.push(60);
        ring.push(70);
        assert_eq!(ring.capacity(), 3);
        assert_eq!(ring.oldest(), Some(&50));
        assert_eq!(ring.latest(), Some(&70));
        assert_eq!(ring.get_chronological(0), Some(&50));
        assert_eq!(ring.get_chronological(1), Some(&60));
        assert_eq!(ring.get_chronological(2), Some(&70));
        assert_eq!(ring.get_chronological(3), None);

        let mut it = ring.iter();
        assert_eq!(it.len(), 3);
        assert_eq!(it.next(), Some(&50));
        assert_eq!(it.next_back(), Some(&70));
        assert_eq!(it.len(), 1);
        assert_eq!(it.next(), Some(&60));
        assert_eq!(it.next(), None);

        ring.clear();
        assert!(ring.is_empty());
        assert_eq!(ring.capacity(), 3);
        assert_eq!(ring.oldest(), None);
        assert_eq!(ring.latest(), None);

        ring.push(99);
        assert_eq!(ring.len(), 1);
        assert_eq!(ring.oldest(), Some(&99));
        assert_eq!(ring.latest(), Some(&99));
        assert_eq!(ring.iter().copied().collect::<Vec<_>>(), vec![99]);
    }

    #[test]
    fn capacity_one_edge_case() {
        let mut ring = FixedRing::<LeadSample>::new(1).unwrap();
        let s1 = LeadSample {
            t_mono_us: 1,
            mid: 100.0,
            spread_bps_f32: 2.0,
            flags: LEAD_FLAG_VALID,
            _pad: [0; 3],
        };
        let s2 = LeadSample {
            t_mono_us: 2,
            mid: 101.0,
            spread_bps_f32: 2.5,
            flags: LEAD_FLAG_VALID | LEAD_FLAG_HAS_VENUE_TS,
            _pad: [0; 3],
        };
        ring.push(s1);
        assert!(ring.is_full());
        assert_eq!(ring.oldest(), Some(&s1));
        assert_eq!(ring.latest(), Some(&s1));
        ring.push(s2);
        assert_eq!(ring.len(), 1);
        assert_eq!(ring.capacity(), 1);
        assert_eq!(ring.oldest(), Some(&s2));
        assert_eq!(ring.latest(), Some(&s2));
    }
}
