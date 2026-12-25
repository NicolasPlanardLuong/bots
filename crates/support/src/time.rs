//! Helpers purs `std` d'horloge monotone et de décomposition UTC (`REQ-OBS-010`, `REQ-TEL-001`).

use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Horloge monotone partagée relative au démarrage du processus.
#[derive(Debug, Clone)]
pub struct ClockOrigin {
    start: Instant,
}

impl ClockOrigin {
    pub fn now() -> Self {
        Self {
            start: Instant::now(),
        }
    }

    #[inline]
    pub fn mono_us(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_micros()).unwrap_or(u64::MAX)
    }
}

/// Horodatage Unix UTC en millisecondes sans panique.
#[inline]
pub fn current_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Convertit un horodatage Unix UTC en millisecondes en `(année, mois, jour, heure, minute, seconde)`.
pub fn utc_components(epoch_ms: u64) -> (i64, u32, u32, u32, u32, u32) {
    let total_secs = epoch_ms / 1000;
    let second = (total_secs % 60) as u32;
    let minute = ((total_secs / 60) % 60) as u32;
    let hour = ((total_secs / 3600) % 24) as u32;
    let days = (total_secs / 86_400) as i64;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);

    (year, m as u32, d as u32, hour, minute, second)
}

/// Clé de seau horaire UTC `(année, mois, jour, heure)` dérivée de `epoch_ms`.
#[inline]
pub fn utc_hour_bucket(epoch_ms: u64) -> (i64, u32, u32, u32) {
    let (year, month, day, hour, _, _) = utc_components(epoch_ms);
    (year, month, day, hour)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clock_origin_is_monotonic_and_epoch_ms_is_nonzero() {
        let clock = ClockOrigin::now();
        let t1 = clock.mono_us();
        let t2 = clock.mono_us();
        assert!(t2 >= t1);
        assert!(current_epoch_ms() > 0);
    }

    #[test]
    fn utc_components_and_hour_bucket_handle_epoch_leap_and_century_boundaries() {
        assert_eq!(utc_components(0), (1970, 1, 1, 0, 0, 0));
        assert_eq!(utc_hour_bucket(0), (1970, 1, 1, 0));

        // 2000-02-29 23:59:59 UTC (divisible by 400 -> leap year)
        let leap_eve = 951_868_799_000;
        assert_eq!(utc_components(leap_eve), (2000, 2, 29, 23, 59, 59));
        assert_eq!(utc_hour_bucket(leap_eve), (2000, 2, 29, 23));
        assert_eq!(utc_components(leap_eve + 1000), (2000, 3, 1, 0, 0, 0));
        assert_eq!(utc_hour_bucket(leap_eve + 1000), (2000, 3, 1, 0));

        // 2100-02-28 23:59:59 UTC (divisible by 100, not 400 -> non-leap year)
        let non_leap_century_eve = 4_107_542_399_000;
        assert_eq!(
            utc_components(non_leap_century_eve),
            (2100, 2, 28, 23, 59, 59)
        );
        assert_eq!(
            utc_components(non_leap_century_eve + 1000),
            (2100, 3, 1, 0, 0, 0)
        );

        // 2023-11-14 23:59:59 UTC
        assert_eq!(
            utc_components(1_700_006_399_000),
            (2023, 11, 14, 23, 59, 59)
        );
        assert_eq!(utc_hour_bucket(1_700_006_400_500), (2023, 11, 15, 0));
    }
}
