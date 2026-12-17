//! Fenêtre glissante `trades()` et déduplication bornée ensemble/multiset (`REQ-OBS-007`).

use std::collections::{HashMap, HashSet, VecDeque};

use domain::TradeSide;
use revx_client::{Side, Trade};

pub const TRADE_DEDUP_WINDOW_MS: u64 = 60_000;
pub const TRADE_DEDUP_MAX_ENTRIES: usize = 100_000;
pub const MAX_TRADE_RANGE_MS: u64 = 2_592_000_000;
pub const MAX_TRADE_PAGES_PER_CYCLE: usize = 10;
pub const TRADE_OVERLAP_MS: u64 = 5_000;
pub const TRADE_INITIAL_LOOKBACK_MS: u64 = 60_000;

/// Calcule `(start_date, end_date)` en garantissant `end_date >= start_date` et `end_date - start_date <= 30 jours` (`REQ-OBS-007`).
pub fn compute_trade_window(watermark_ms: u64, now_epoch_ms: u64) -> (u64, u64) {
    let mut start_date = watermark_ms.saturating_sub(TRADE_OVERLAP_MS);
    let end_date = now_epoch_ms.max(start_date);
    if end_date - start_date > MAX_TRADE_RANGE_MS {
        start_date = end_date - MAX_TRADE_RANGE_MS;
    }
    (start_date, end_date)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AnonTradeKey {
    timestamp: u64,
    price: String,
    quantity: String,
    side_code: u8,
}

#[inline]
fn side_to_code(side: Option<Side>) -> u8 {
    match side {
        None => 0,
        Some(Side::Buy) => 1,
        Some(Side::Sell) => 2,
        Some(Side::Unknown) => 3,
    }
}

#[derive(Debug, Clone)]
enum CacheEntry {
    WithId { ts: u64, key: (u64, String) },
    Anon { ts: u64, key: AnonTradeKey },
}

impl CacheEntry {
    #[inline]
    fn ts(&self) -> u64 {
        match self {
            Self::WithId { ts, .. } | Self::Anon { ts, .. } => *ts,
        }
    }
}

/// Trade brut accompagné des horodatages de sa réponse HTTP.
#[derive(Debug, Clone)]
pub struct FetchedTrade {
    pub t_send_mono_us: u64,
    pub t_recv_mono_us: u64,
    pub t_send_epoch_ms: u64,
    pub t_recv_epoch_ms: u64,
    pub venue_ts_ms: Option<u64>,
    pub trade: Trade,
}

/// Déduplicateur borné en temps (`60_000 ms`) et en capacité (`100_000` entrées par flux) (`REQ-OBS-007`).
#[derive(Debug)]
pub struct TradeDeduper {
    watermark_ms: u64,
    window_ms: u64,
    max_entries: usize,
    id_set: HashSet<(u64, String)>,
    multiset_counts: HashMap<AnonTradeKey, usize>,
    fifo: VecDeque<CacheEntry>,
    min_ts: u64,
}

impl TradeDeduper {
    pub fn new(initial_watermark_ms: u64, window_ms: u64, max_entries: usize) -> Self {
        Self {
            watermark_ms: initial_watermark_ms,
            window_ms,
            max_entries: max_entries.max(1),
            id_set: HashSet::new(),
            multiset_counts: HashMap::new(),
            fifo: VecDeque::new(),
            min_ts: u64::MAX,
        }
    }

    #[inline]
    pub fn watermark_ms(&self) -> u64 {
        self.watermark_ms
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.fifo.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.fifo.is_empty()
    }

    /// Filtre les doublons sur un cycle de pagination `trades()`.
    /// Si `advance_watermark == true`, avance `watermark_ms` de manière monotone et évince par fenêtre temps + capacité.
    /// Si `advance_watermark == false` (cycle interrompu par erreur/annulation), émet et met en cache les trades reçus
    /// sans avancer `watermark_ms` ni évincer sur un watermark non confirmé (tout en gardant le plafond dur `max_entries`).
    pub fn filter_cycle(
        &mut self,
        batch: Vec<FetchedTrade>,
        advance_watermark: bool,
    ) -> Vec<FetchedTrade> {
        let mut emitted = Vec::with_capacity(batch.len());
        let mut cycle_anon_seen: HashMap<AnonTradeKey, usize> = HashMap::new();
        let mut cycle_max_ts = self.watermark_ms;

        for item in batch {
            let ts = item.trade.timestamp;
            if ts > cycle_max_ts {
                cycle_max_ts = ts;
            }

            let non_empty_id = item
                .trade
                .trade_id
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(str::to_string);

            if let Some(tid) = non_empty_id {
                let key = (ts, tid);
                if self.id_set.insert(key.clone()) {
                    self.fifo.push_back(CacheEntry::WithId { ts, key });
                    if ts < self.min_ts {
                        self.min_ts = ts;
                    }
                    emitted.push(item);
                }
            } else {
                let key = AnonTradeKey {
                    timestamp: ts,
                    price: item.trade.price.clone(),
                    quantity: item.trade.quantity.clone(),
                    side_code: side_to_code(item.trade.side),
                };
                let cached_k = self.multiset_counts.get(&key).copied().unwrap_or(0);
                let seen_count = cycle_anon_seen.entry(key.clone()).or_insert(0);
                *seen_count += 1;

                if *seen_count > cached_k {
                    self.multiset_counts.insert(key.clone(), *seen_count);
                    if cached_k == 0 && *seen_count == 1 {
                        self.fifo.push_back(CacheEntry::Anon { ts, key });
                        if ts < self.min_ts {
                            self.min_ts = ts;
                        }
                    }
                    emitted.push(item);
                }
            }
        }

        if advance_watermark {
            self.watermark_ms = cycle_max_ts;
            self.evict_expired_and_excess();
        } else {
            self.evict_excess_only();
        }
        emitted
    }

    fn evict_expired_and_excess(&mut self) {
        let cutoff = self.watermark_ms.saturating_sub(self.window_ms);

        if cutoff > 0 && self.min_ts < cutoff {
            let mut next_min = u64::MAX;
            let current_len = self.fifo.len();
            for _ in 0..current_len {
                if let Some(entry) = self.fifo.pop_front() {
                    if entry.ts() < cutoff {
                        self.remove_from_maps(&entry);
                    } else {
                        if entry.ts() < next_min {
                            next_min = entry.ts();
                        }
                        self.fifo.push_back(entry);
                    }
                }
            }
            self.min_ts = next_min;
        }

        self.evict_excess_only();
    }

    fn evict_excess_only(&mut self) {
        while self.fifo.len() > self.max_entries {
            if let Some(oldest) = self.fifo.pop_front() {
                self.remove_from_maps(&oldest);
            }
        }

        if self.fifo.is_empty() {
            self.min_ts = u64::MAX;
        }
    }

    fn remove_from_maps(&mut self, entry: &CacheEntry) {
        match entry {
            CacheEntry::WithId { key, .. } => {
                self.id_set.remove(key);
            }
            CacheEntry::Anon { key, .. } => {
                self.multiset_counts.remove(key);
            }
        }
    }
}

pub fn map_side(side: Option<Side>) -> Option<TradeSide> {
    side.map(|s| match s {
        Side::Buy => TradeSide::Buy,
        Side::Sell => TradeSide::Sell,
        Side::Unknown => TradeSide::Unknown,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_trade(
        ts: u64,
        tid: Option<&str>,
        price: &str,
        qty: &str,
        side: Option<Side>,
    ) -> FetchedTrade {
        FetchedTrade {
            t_send_mono_us: 10,
            t_recv_mono_us: 20,
            t_send_epoch_ms: ts,
            t_recv_epoch_ms: ts + 1,
            venue_ts_ms: Some(ts),
            trade: Trade {
                timestamp: ts,
                asset_id: None,
                asset_name: None,
                price: price.to_string(),
                price_currency: None,
                price_notation: None,
                quantity: qty.to_string(),
                quantity_currency: None,
                quantity_notation: None,
                venue: None,
                published_at: None,
                publication_venue: None,
                trade_id: tid.map(str::to_string),
                side,
            },
        }
    }

    #[test]
    fn compute_window_guards_clock_skew_and_30_day_cap() {
        // Clock skew backward: now < start_date
        let (start, end) = compute_trade_window(1_000_000, 900_000);
        assert_eq!(start, 995_000);
        assert_eq!(end, 995_000);

        // Over 30 days gap capped cleanly
        let (s2, e2) = compute_trade_window(10_000, 5_000_000_000);
        assert_eq!(e2, 5_000_000_000);
        assert_eq!(e2 - s2, MAX_TRADE_RANGE_MS);
    }

    #[test]
    fn deduplicates_by_trade_id_and_preserves_multiset_when_no_id() {
        let mut deduper = TradeDeduper::new(1000, 60_000, 100_000);

        // Cycle 1: two identical anonymous fills + one with trade_id
        let c1 = vec![
            mk_trade(1050, None, "100.0", "0.5", Some(Side::Buy)),
            mk_trade(1050, None, "100.0", "0.5", Some(Side::Buy)),
            mk_trade(1051, Some("t-1"), "100.1", "0.2", Some(Side::Sell)),
        ];
        let out1 = deduper.filter_cycle(c1, true);
        assert_eq!(out1.len(), 3);
        assert_eq!(deduper.watermark_ms(), 1051);

        // Cycle 2 (overlapping window): sees the same 2 anon fills + a 3rd simultaneous fill + t-1
        let c2 = vec![
            mk_trade(1050, None, "100.0", "0.5", Some(Side::Buy)),
            mk_trade(1050, None, "100.0", "0.5", Some(Side::Buy)),
            mk_trade(1050, None, "100.0", "0.5", Some(Side::Buy)),
            mk_trade(1051, Some("t-1"), "100.1", "0.2", Some(Side::Sell)),
            mk_trade(1052, Some("t-2"), "100.2", "0.1", Some(Side::Buy)),
        ];
        let out2 = deduper.filter_cycle(c2, true);
        assert_eq!(out2.len(), 2);
        assert_eq!(out2[0].trade.trade_id, None);
        assert_eq!(out2[1].trade.trade_id.as_deref(), Some("t-2"));
        assert_eq!(deduper.watermark_ms(), 1052);
    }

    #[test]
    fn evicts_entries_older_than_60s_and_above_capacity() {
        let mut deduper = TradeDeduper::new(0, 60_000, 3);

        let out1 = deduper.filter_cycle(
            vec![
                mk_trade(1000, Some("a"), "1", "1", None),
                mk_trade(2000, Some("b"), "1", "1", None),
                mk_trade(3000, Some("c"), "1", "1", None),
                mk_trade(4000, Some("d"), "1", "1", None),
            ],
            true,
        );
        assert_eq!(out1.len(), 4);
        assert_eq!(deduper.len(), 3); // 'a' evicted by capacity=3

        // Advance watermark past 62_000 -> cutoff = 2_000 (keeps >= 2000), then past 65_000 -> all old evicted
        let out2 = deduper.filter_cycle(vec![mk_trade(65_000, Some("e"), "1", "1", None)], true);
        assert_eq!(out2.len(), 1);
        assert_eq!(deduper.len(), 1); // b, c, d evicted by 60s time window
    }

    #[test]
    fn incomplete_cycle_freezes_watermark_and_preserves_older_pages_without_duplicates() {
        let mut deduper = TradeDeduper::new(100_000, 60_000, 100_000);

        // Incomplete DESC cycle: page 0 returned newest trade (170_000), page 1 failed -> advance_watermark = false
        let partial = vec![mk_trade(
            170_000,
            Some("t-new"),
            "100",
            "1",
            Some(Side::Buy),
        )];
        let out_partial = deduper.filter_cycle(partial, false);
        assert_eq!(out_partial.len(), 1);
        assert_eq!(deduper.watermark_ms(), 100_000); // frozen!

        // Complete retry cycle returns both page 0 (t-new) and page 1 (t-old at 110_000)
        let full = vec![
            mk_trade(170_000, Some("t-new"), "100", "1", Some(Side::Buy)),
            mk_trade(110_000, Some("t-old"), "99", "2", Some(Side::Sell)),
        ];
        let out_full = deduper.filter_cycle(full, true);
        assert_eq!(out_full.len(), 1);
        assert_eq!(out_full[0].trade.trade_id.as_deref(), Some("t-old"));
        assert_eq!(deduper.watermark_ms(), 170_000);
    }
}
