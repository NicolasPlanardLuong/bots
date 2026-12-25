//! Ports structurels `OrderSink` (`Live`/`DryRun`/`Replay`) & `MarketReadPort` lecture seule.
//!
//! Conforme à `REQ-EXE-003`, `REQ-EXE-004`, `REQ-EXE-008`, `REQ-EXE-009` et `ARCHITECTURE_PHASE2.md` §2.3.
//! - `DryRunOrderSink` et `ReplayOrderSink` ne possèdent **aucun champ `revx_client::Client`**.
//! - `VerifiedPlaceOrder` et `VerifiedReplaceOrder` garantissent à la construction :
//!   `OrderConfig::Limit` exclusivement, `TimeInForce::Gtc`, `execution_instructions: Some(vec![post_only])`
//!   (non vide sans whitespace, jamais `Some(vec![])`), et un `ClientOrderId::new()` UUID v4 neuf.
//! - `MarketReadPort` encapsule `Client` en privé et n'expose aucun mutateur.

use std::fmt;
use std::future::Future;

use domain::{FixedDecimal, TradingPair};
use engine_core::ExecOrderSide;
use revx_client::{
    ActiveOrdersQuery, ApiResponse, Client, ClientOrderId, HistoricalOrdersQuery, JsonResponse,
    LimitOrder, OrderBook, OrderConfig, OrderReceipt, Patch, PlaceOrder, ReplaceOrder, Side, Size,
    TimeInForce, Trade, TradeQuery,
};
use serde_json::Value;
use support::redact::redact_error;

use crate::raw_private_trades::{
    RawPrivateTradesAdapter, RawPrivateTradesError, RawPrivateTradesResponse,
};

/// Issue d'une opération d'écriture d'ordre sur un `OrderSink`.
#[derive(Debug, Clone)]
pub enum SinkOutcome {
    Executed(OrderReceipt),
    Cancelled,
    NoopDryRun,
    NoopReplay,
}

/// Erreur expurgée d'un `OrderSink` (zéro fuite de secret/corps brut dans `Debug`/`Display`).
pub enum SinkError {
    Revx(revx_client::Error),
    Validation(&'static str),
    CancelAllNotPermitted,
}

impl fmt::Debug for SinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Revx(err) => {
                let redacted = redact_error(err);
                f.debug_struct("Revx")
                    .field("kind", &redacted.kind_label)
                    .field("http_status", &redacted.http_status)
                    .field("retry_after_ms", &redacted.retry_after_ms)
                    .field("message", &redacted.message_redacted)
                    .finish()
            }
            Self::Validation(msg) => f.debug_tuple("Validation").field(msg).finish(),
            Self::CancelAllNotPermitted => f.write_str("CancelAllNotPermitted"),
        }
    }
}

impl fmt::Display for SinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Revx(err) => {
                let redacted = redact_error(err);
                write!(
                    f,
                    "revx sink error ({}, status={:?}): {}",
                    redacted.kind_label, redacted.http_status, redacted.message_redacted
                )
            }
            Self::Validation(msg) => write!(f, "order sink validation error: {msg}"),
            Self::CancelAllNotPermitted => {
                f.write_str("cancel_all_orders denied (requires verified mono-pair and opt-in)")
            }
        }
    }
}

impl std::error::Error for SinkError {}

/// Valide le littéral `post_only_instruction` : non vide, sans whitespace ni caractère de contrôle.
pub fn validate_post_only_instruction(instr: &str) -> Result<String, SinkError> {
    if instr.is_empty() || instr.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(SinkError::Validation(
            "post_only_instruction must be non-empty without whitespace",
        ));
    }
    Ok(instr.to_string())
}

/// Requête `PlaceOrder` vérifiée à la construction (`Limit` + `Gtc` + `post_only` + UUID v4 neuf).
#[derive(Debug, Clone)]
pub struct VerifiedPlaceOrder {
    inner: PlaceOrder,
}

impl VerifiedPlaceOrder {
    /// Construit un ordre limite `Gtc` `post_only` avec `ClientOrderId::new()` UUID v4 neuf.
    pub fn new_post_only_gtc(
        symbol: &TradingPair,
        side: ExecOrderSide,
        base_size: FixedDecimal,
        price: FixedDecimal,
        post_only_instruction: &str,
    ) -> Result<Self, SinkError> {
        let post_only = validate_post_only_instruction(post_only_instruction)?;
        if base_size.is_zero() {
            return Err(SinkError::Validation("base_size must be > 0"));
        }
        if price.is_zero() {
            return Err(SinkError::Validation("price must be > 0"));
        }
        let revx_side = match side {
            ExecOrderSide::Buy => Side::Buy,
            ExecOrderSide::Sell => Side::Sell,
        };
        let inner = PlaceOrder {
            client_order_id: ClientOrderId::new(),
            symbol: symbol.as_hyphenated(),
            side: revx_side,
            order_configuration: OrderConfig::Limit(LimitOrder {
                size: Size::base(base_size.to_canonical_string()),
                price: price.to_canonical_string(),
                time_in_force: Some(TimeInForce::Gtc),
                execution_instructions: Some(vec![post_only]),
            }),
        };
        Ok(Self { inner })
    }

    #[inline]
    pub fn client_order_id(&self) -> ClientOrderId {
        self.inner.client_order_id
    }

    #[inline]
    pub fn as_place_order(&self) -> &PlaceOrder {
        &self.inner
    }

    #[inline]
    pub fn into_place_order(self) -> PlaceOrder {
        self.inner
    }
}

/// Requête `ReplaceOrder` vérifiée à la construction (`Gtc` + `post_only` non vide + UUID v4 neuf).
///
/// Corrige structurellement `crates/revx-client/src/types.rs:735-738` où `ReplaceOrder::validate()`
/// tolère `execution_instructions: Some(vec![])`.
#[derive(Debug, Clone)]
pub struct VerifiedReplaceOrder {
    inner: ReplaceOrder,
}

impl VerifiedReplaceOrder {
    /// Construit un remplacement limite `Gtc` `post_only` (jamais `Some(vec![])`) avec UUID v4 neuf.
    pub fn new_post_only_gtc(
        base_size: Option<FixedDecimal>,
        price: Option<FixedDecimal>,
        post_only_instruction: &str,
    ) -> Result<Self, SinkError> {
        let post_only = validate_post_only_instruction(post_only_instruction)?;
        if base_size.is_none() && price.is_none() {
            return Err(SinkError::Validation(
                "replace order must specify base_size and/or price",
            ));
        }
        if let Some(q) = base_size
            && q.is_zero()
        {
            return Err(SinkError::Validation("replace base_size must be > 0"));
        }
        if let Some(p) = price
            && p.is_zero()
        {
            return Err(SinkError::Validation("replace price must be > 0"));
        }

        let inner = ReplaceOrder {
            client_order_id: ClientOrderId::new(),
            size: base_size.map(|q| Size::base(q.to_canonical_string())),
            price: price.map(|p| p.to_canonical_string()),
            time_in_force: Some(TimeInForce::Gtc),
            execution_instructions: Some(vec![post_only]),
            conditional: None,
            take_profit: Patch::Unchanged,
            stop_loss: Patch::Unchanged,
        };
        Ok(Self { inner })
    }

    #[inline]
    pub fn client_order_id(&self) -> ClientOrderId {
        self.inner.client_order_id
    }

    #[inline]
    pub fn as_replace_order(&self) -> &ReplaceOrder {
        &self.inner
    }

    #[inline]
    pub fn into_replace_order(self) -> ReplaceOrder {
        self.inner
    }
}

/// Frontière structurelle empêchant à la compilation toute mutation HTTP en `--dry-run` et `--replay`.
pub trait OrderSink: Send + Sync + 'static {
    fn place_order(
        &self,
        req: VerifiedPlaceOrder,
    ) -> impl Future<Output = Result<SinkOutcome, SinkError>> + Send;
    fn replace_order(
        &self,
        venue_order_id: String,
        req: VerifiedReplaceOrder,
    ) -> impl Future<Output = Result<SinkOutcome, SinkError>> + Send;
    fn cancel_order(
        &self,
        venue_order_id: String,
    ) -> impl Future<Output = Result<SinkOutcome, SinkError>> + Send;
    fn cancel_all_orders(
        &self,
        mono_pair_verified: bool,
        opt_in: bool,
    ) -> impl Future<Output = Result<SinkOutcome, SinkError>> + Send;
}

/// Implémentation live instanciée **exclusivement** en `EngineMode::LiveMicro`.
#[derive(Clone)]
pub struct LiveOrderSink {
    client: Client,
}

impl LiveOrderSink {
    pub fn new(client: Client) -> Self {
        Self { client }
    }
}

impl OrderSink for LiveOrderSink {
    async fn place_order(&self, req: VerifiedPlaceOrder) -> Result<SinkOutcome, SinkError> {
        let receipt = self
            .client
            .place_order(req.into_place_order())
            .await
            .map_err(SinkError::Revx)?;
        Ok(SinkOutcome::Executed(receipt.data))
    }

    async fn replace_order(
        &self,
        venue_order_id: String,
        req: VerifiedReplaceOrder,
    ) -> Result<SinkOutcome, SinkError> {
        if venue_order_id.trim().is_empty() {
            return Err(SinkError::Validation("venue_order_id must be non-empty"));
        }
        let receipt = self
            .client
            .replace_order(&venue_order_id, req.into_replace_order())
            .await
            .map_err(SinkError::Revx)?;
        Ok(SinkOutcome::Executed(receipt.data))
    }

    async fn cancel_order(&self, venue_order_id: String) -> Result<SinkOutcome, SinkError> {
        if venue_order_id.trim().is_empty() {
            return Err(SinkError::Validation("venue_order_id must be non-empty"));
        }
        self.client
            .cancel_order(&venue_order_id)
            .await
            .map_err(SinkError::Revx)?;
        Ok(SinkOutcome::Cancelled)
    }

    async fn cancel_all_orders(
        &self,
        mono_pair_verified: bool,
        opt_in: bool,
    ) -> Result<SinkOutcome, SinkError> {
        if !mono_pair_verified || !opt_in {
            return Err(SinkError::CancelAllNotPermitted);
        }
        self.client
            .cancel_all_orders()
            .await
            .map_err(SinkError::Revx)?;
        Ok(SinkOutcome::Cancelled)
    }
}

/// Sink structurellement lecture seule pour `--dry-run` (**0 champ `Client`**).
#[derive(Debug, Clone, Copy, Default)]
pub struct DryRunOrderSink;

impl OrderSink for DryRunOrderSink {
    async fn place_order(&self, _req: VerifiedPlaceOrder) -> Result<SinkOutcome, SinkError> {
        Ok(SinkOutcome::NoopDryRun)
    }

    async fn replace_order(
        &self,
        _venue_order_id: String,
        _req: VerifiedReplaceOrder,
    ) -> Result<SinkOutcome, SinkError> {
        Ok(SinkOutcome::NoopDryRun)
    }

    async fn cancel_order(&self, _venue_order_id: String) -> Result<SinkOutcome, SinkError> {
        Ok(SinkOutcome::NoopDryRun)
    }

    async fn cancel_all_orders(
        &self,
        mono_pair_verified: bool,
        opt_in: bool,
    ) -> Result<SinkOutcome, SinkError> {
        if !mono_pair_verified || !opt_in {
            return Err(SinkError::CancelAllNotPermitted);
        }
        Ok(SinkOutcome::NoopDryRun)
    }
}

/// Sink structurellement hors réseau pour `--replay` (**0 champ `Client`**, **0 réseau**).
#[derive(Debug, Clone, Copy, Default)]
pub struct ReplayOrderSink;

impl OrderSink for ReplayOrderSink {
    async fn place_order(&self, _req: VerifiedPlaceOrder) -> Result<SinkOutcome, SinkError> {
        Ok(SinkOutcome::NoopReplay)
    }

    async fn replace_order(
        &self,
        _venue_order_id: String,
        _req: VerifiedReplaceOrder,
    ) -> Result<SinkOutcome, SinkError> {
        Ok(SinkOutcome::NoopReplay)
    }

    async fn cancel_order(&self, _venue_order_id: String) -> Result<SinkOutcome, SinkError> {
        Ok(SinkOutcome::NoopReplay)
    }

    async fn cancel_all_orders(
        &self,
        mono_pair_verified: bool,
        opt_in: bool,
    ) -> Result<SinkOutcome, SinkError> {
        if !mono_pair_verified || !opt_in {
            return Err(SinkError::CancelAllNotPermitted);
        }
        Ok(SinkOutcome::NoopReplay)
    }
}

/// Port de lecture marché/compte encapsulant `Client` en privé (zéro mutateur exposé).
#[derive(Clone)]
pub struct MarketReadPort {
    client: Client,
    raw_private_trades: Option<RawPrivateTradesAdapter>,
}

impl fmt::Debug for MarketReadPort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MarketReadPort")
            .field("client", &"<redacted>")
            .field("has_raw_private_trades", &self.raw_private_trades.is_some())
            .finish()
    }
}

impl MarketReadPort {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            raw_private_trades: None,
        }
    }

    pub fn with_raw_private_trades(
        client: Client,
        raw_private_trades: RawPrivateTradesAdapter,
    ) -> Self {
        Self {
            client,
            raw_private_trades: Some(raw_private_trades),
        }
    }

    #[inline]
    pub fn has_raw_private_trades(&self) -> bool {
        self.raw_private_trades.is_some()
    }

    #[inline]
    pub fn raw_private_trades_adapter(&self) -> Option<&RawPrivateTradesAdapter> {
        self.raw_private_trades.as_ref()
    }

    pub async fn pairs(&self) -> Result<Value, revx_client::Error> {
        self.client.pairs().await
    }

    pub async fn order_book(
        &self,
        symbol: &str,
        limit: Option<u32>,
    ) -> Result<ApiResponse<OrderBook>, revx_client::Error> {
        self.client.order_book(symbol, limit).await
    }

    pub async fn trades(
        &self,
        symbol: &str,
        query: TradeQuery,
    ) -> Result<ApiResponse<Vec<Trade>>, revx_client::Error> {
        self.client.trades(symbol, query).await
    }

    pub async fn balances(&self) -> Result<Value, revx_client::Error> {
        self.client.balances().await
    }

    pub async fn active_orders(
        &self,
        query: ActiveOrdersQuery,
    ) -> Result<JsonResponse, revx_client::Error> {
        self.client.active_orders(query).await
    }

    pub async fn historical_orders(
        &self,
        query: HistoricalOrdersQuery,
    ) -> Result<JsonResponse, revx_client::Error> {
        self.client.historical_orders(query).await
    }

    pub async fn order(&self, venue_order_id: &str) -> Result<JsonResponse, revx_client::Error> {
        self.client.order(venue_order_id).await
    }

    pub async fn private_trades(
        &self,
        symbol: &str,
        query: TradeQuery,
    ) -> Result<ApiResponse<Vec<Trade>>, revx_client::Error> {
        self.client.private_trades(symbol, query).await
    }

    /// Délégation optionnelle vers `RawPrivateTradesAdapter` (`None` si non configuré).
    pub async fn private_trades_raw(
        &self,
        symbol: &str,
        query: TradeQuery,
    ) -> Result<Option<RawPrivateTradesResponse>, RawPrivateTradesError> {
        match &self.raw_private_trades {
            Some(adapter) => adapter.fetch_private_trades(symbol, query).await.map(Some),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const _: () = assert!(std::mem::size_of::<DryRunOrderSink>() == 0);
    const _: () = assert!(std::mem::size_of::<ReplayOrderSink>() == 0);

    #[test]
    fn verified_place_order_enforces_limit_gtc_post_only_and_fresh_uuid_v4() {
        let pair = TradingPair::parse("AAA-BBB").unwrap();
        let o1 = VerifiedPlaceOrder::new_post_only_gtc(
            &pair,
            ExecOrderSide::Buy,
            FixedDecimal::parse("0.25").unwrap(),
            FixedDecimal::parse("100.5").unwrap(),
            "post_only",
        )
        .unwrap();
        let o2 = VerifiedPlaceOrder::new_post_only_gtc(
            &pair,
            ExecOrderSide::Buy,
            FixedDecimal::parse("0.25").unwrap(),
            FixedDecimal::parse("100.5").unwrap(),
            "post_only",
        )
        .unwrap();

        assert_ne!(o1.client_order_id(), o2.client_order_id());
        let inner = o1.as_place_order();
        assert_eq!(inner.symbol, "AAA-BBB");
        assert_eq!(inner.side, Side::Buy);
        match &inner.order_configuration {
            OrderConfig::Limit(lim) => {
                assert_eq!(lim.time_in_force, Some(TimeInForce::Gtc));
                assert_eq!(
                    lim.execution_instructions,
                    Some(vec!["post_only".to_string()])
                );
                assert_ne!(lim.execution_instructions, Some(vec![]));
                assert_eq!(lim.price, "100.5");
                assert_eq!(lim.size, Size::BaseSize("0.25".to_string()));
            }
            other => panic!("expected OrderConfig::Limit, got {other:?}"),
        }

        for bad in ["", " ", "post only", "post\tonly", "post\nonly"] {
            assert!(
                VerifiedPlaceOrder::new_post_only_gtc(
                    &pair,
                    ExecOrderSide::Sell,
                    FixedDecimal::parse("0.1").unwrap(),
                    FixedDecimal::parse("10.0").unwrap(),
                    bad,
                )
                .is_err(),
                "expected rejection for instruction {bad:?}"
            );
        }
        assert!(
            VerifiedPlaceOrder::new_post_only_gtc(
                &pair,
                ExecOrderSide::Sell,
                FixedDecimal::ZERO,
                FixedDecimal::parse("10.0").unwrap(),
                "post_only",
            )
            .is_err()
        );
        assert!(
            VerifiedPlaceOrder::new_post_only_gtc(
                &pair,
                ExecOrderSide::Sell,
                FixedDecimal::parse("0.1").unwrap(),
                FixedDecimal::ZERO,
                "post_only",
            )
            .is_err()
        );
    }

    #[test]
    fn verified_replace_order_never_produces_empty_execution_instructions() {
        let r1 = VerifiedReplaceOrder::new_post_only_gtc(
            Some(FixedDecimal::parse("0.5").unwrap()),
            Some(FixedDecimal::parse("99.9").unwrap()),
            "post_only",
        )
        .unwrap();
        let r2 = VerifiedReplaceOrder::new_post_only_gtc(
            None,
            Some(FixedDecimal::parse("100.1").unwrap()),
            "post_only",
        )
        .unwrap();

        assert_ne!(r1.client_order_id(), r2.client_order_id());
        let inner = r1.as_replace_order();
        assert_eq!(inner.time_in_force, Some(TimeInForce::Gtc));
        assert_eq!(
            inner.execution_instructions,
            Some(vec!["post_only".to_string()])
        );
        assert_ne!(inner.execution_instructions, Some(vec![]));

        for bad in ["", " ", "post only", "post\tonly"] {
            assert!(
                VerifiedReplaceOrder::new_post_only_gtc(
                    None,
                    Some(FixedDecimal::parse("10.0").unwrap()),
                    bad,
                )
                .is_err()
            );
        }
        assert!(VerifiedReplaceOrder::new_post_only_gtc(None, None, "post_only").is_err());
        assert!(
            VerifiedReplaceOrder::new_post_only_gtc(
                Some(FixedDecimal::ZERO),
                Some(FixedDecimal::parse("10.0").unwrap()),
                "post_only",
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn dry_run_and_replay_sinks_perform_no_network_io() {
        let pair = TradingPair::parse("AAA-BBB").unwrap();
        let place = VerifiedPlaceOrder::new_post_only_gtc(
            &pair,
            ExecOrderSide::Buy,
            FixedDecimal::parse("0.1").unwrap(),
            FixedDecimal::parse("10.0").unwrap(),
            "post_only",
        )
        .unwrap();
        let replace = VerifiedReplaceOrder::new_post_only_gtc(
            None,
            Some(FixedDecimal::parse("10.1").unwrap()),
            "post_only",
        )
        .unwrap();

        let dry = DryRunOrderSink;
        assert!(matches!(
            dry.place_order(place.clone()).await,
            Ok(SinkOutcome::NoopDryRun)
        ));
        assert!(matches!(
            dry.replace_order("v1".to_string(), replace.clone()).await,
            Ok(SinkOutcome::NoopDryRun)
        ));
        assert!(matches!(
            dry.cancel_order("v1".to_string()).await,
            Ok(SinkOutcome::NoopDryRun)
        ));
        assert!(matches!(
            dry.cancel_all_orders(false, true).await,
            Err(SinkError::CancelAllNotPermitted)
        ));
        assert!(matches!(
            dry.cancel_all_orders(true, false).await,
            Err(SinkError::CancelAllNotPermitted)
        ));
        assert!(matches!(
            dry.cancel_all_orders(true, true).await,
            Ok(SinkOutcome::NoopDryRun)
        ));

        let replay = ReplayOrderSink;
        assert!(matches!(
            replay.place_order(place).await,
            Ok(SinkOutcome::NoopReplay)
        ));
        assert!(matches!(
            replay.replace_order("v1".to_string(), replace).await,
            Ok(SinkOutcome::NoopReplay)
        ));
        assert!(matches!(
            replay.cancel_order("v1".to_string()).await,
            Ok(SinkOutcome::NoopReplay)
        ));
        assert!(matches!(
            replay.cancel_all_orders(true, true).await,
            Ok(SinkOutcome::NoopReplay)
        ));
    }

    #[test]
    fn market_read_port_exposes_no_mutator_methods() {
        let src = include_str!("sink.rs");
        let after_marker = src.split("pub struct MarketReadPort").nth(1).unwrap_or("");
        let port_section = after_marker.split("#[cfg(test)]").next().unwrap_or("");
        assert!(!port_section.contains("pub fn client"));
        assert!(!port_section.contains("place_order"));
        assert!(!port_section.contains("replace_order"));
        assert!(!port_section.contains("cancel_order"));
        assert!(!port_section.contains("cancel_all_orders"));
    }

    #[test]
    fn sink_error_debug_and_display_redact_secrets_paths_and_bodies() {
        let json_err = serde_json::from_str::<serde_json::Value>("{").unwrap_err();
        let errors = [
            SinkError::Revx(revx_client::Error::EnvFile(
                "/vault/sub1/.env: REVX_API_KEY=supersecret".to_string(),
            )),
            SinkError::Revx(revx_client::Error::SigningKeyIo {
                path: std::path::PathBuf::from("/vault/sub1/ed25519.pem"),
                source: std::io::Error::new(std::io::ErrorKind::NotFound, "missing"),
            }),
            SinkError::Revx(revx_client::Error::InvalidSigningKey(
                "private_key.key raw_key_marker".to_string(),
            )),
            SinkError::Revx(revx_client::Error::Api {
                status: 401,
                body: "Bearer tok_secret_xyz /etc/keys/a.key raw_body_marker".to_string(),
            }),
            SinkError::Revx(revx_client::Error::RateLimited {
                body: "rate_raw_body_marker secret_token".to_string(),
                retry_after_ms: Some(150),
                retry_after_raw: Some("150".to_string()),
            }),
            SinkError::Revx(revx_client::Error::JsonDeserialize {
                source: json_err,
                body_snippet: "{\"api_secret\":\"raw_json_marker\"}".to_string(),
            }),
        ];

        let forbidden = [
            "supersecret",
            "REVX_API_KEY",
            ".env",
            ".pem",
            ".key",
            "/vault/",
            "raw_key_marker",
            "Bearer",
            "tok_secret_xyz",
            "raw_body_marker",
            "rate_raw_body_marker",
            "secret_token",
            "raw_json_marker",
        ];

        for err in &errors {
            let dbg = format!("{err:?}");
            let disp = format!("{err}");
            for needle in forbidden {
                assert!(!dbg.contains(needle), "Debug leaked {needle:?}: {dbg}");
                assert!(!disp.contains(needle), "Display leaked {needle:?}: {disp}");
            }
        }
        assert!(format!("{:?}", errors[4]).contains("150"));
        assert!(format!("{:?}", errors[3]).contains("401"));
    }
}
