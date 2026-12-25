//! Machine à états d'ordre par slot `(pair, side)` (`REQ-EXE-001`).
//!
//! Distingue strictement `OrderState::Quarantined` (niveau slot, sortie par condition `(a)` seule)
//! de `PairRole::Quarantined` (niveau rôle de paire, escaladé uniformément par règle fail-closed `REQ-ROL-004`).
//! Zéro `unsafe`, zéro `.unwrap()`/`.expect()`/`panic!()`.

use std::fmt;

use domain::{DomainError, FixedDecimal, TradingPair};

use crate::exec_record::ExecOrderSide;
use crate::pricing::RestingPriceRange;
use crate::private_trades::WayIiProof;
use crate::role_allocator::QuarantineReason;

/// État terminal exact d'un ordre (`REQ-EXE-001`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TerminalStatus {
    Filled,
    Canceled,
    Rejected,
    ExpiredUnknown,
}

/// Version d'ordre suivie localement (horodatages `sent_ts_ms` stockés en epoch local ms).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderVersion {
    pub client_order_id: String,
    pub venue_order_id: Option<String>,
    pub parent_client_order_id: Option<String>,
    pub local_order_seq: u64,
    pub side: ExecOrderSide,
    pub price: FixedDecimal,
    pub original_qty: FixedDecimal,
    pub remaining_qty: FixedDecimal,
    pub filled_qty_confirmed: Option<FixedDecimal>,
    pub accounted_fills: FixedDecimal,
    pub sent_mono_us: u64,
    pub sent_ts_ms: u64,
    pub t_ack_mono_us: Option<u64>,
    pub fee_quote_reserved: FixedDecimal,
}

impl OrderVersion {
    pub fn remaining_or_zero(&self) -> FixedDecimal {
        self.remaining_qty
    }
}

/// Origine exacte d'un état `OrderState::Ambiguous` (`REQ-EXE-001`, `REQ-EXE-005`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AmbiguousOrigin {
    Place {
        v: OrderVersion,
    },
    Cancel {
        v: OrderVersion,
    },
    Replace {
        v1: OrderVersion,
        v2: Box<OrderVersion>,
    },
}

impl AmbiguousOrigin {
    #[inline]
    pub const fn is_from_replace(&self) -> bool {
        matches!(self, Self::Replace { .. })
    }

    pub fn resting_price_range(&self) -> RestingPriceRange {
        match self {
            Self::Place { v } | Self::Cancel { v } => {
                RestingPriceRange::from_versions(v.price, None)
            }
            Self::Replace { v1, v2 } => RestingPriceRange::from_versions(v1.price, Some(v2.price)),
        }
    }

    pub fn total_remaining_qty(&self) -> Result<FixedDecimal, DomainError> {
        match self {
            Self::Place { v } | Self::Cancel { v } => Ok(v.remaining_qty),
            Self::Replace { v1, v2 } => v1.remaining_qty.checked_add(v2.remaining_qty),
        }
    }

    pub fn order_sent_ts_ms(&self) -> u64 {
        match self {
            Self::Place { v } | Self::Cancel { v } => v.sent_ts_ms,
            Self::Replace { v1, v2 } => v1.sent_ts_ms.min(v2.sent_ts_ms),
        }
    }
}

/// Origine exacte d'un état `OrderState::Quarantined` (niveau slot).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuarantinedOrigin {
    Place {
        v: OrderVersion,
    },
    Cancel {
        v: OrderVersion,
    },
    Replace {
        v1: OrderVersion,
        v2: Box<OrderVersion>,
    },
    TerminalTimeout {
        v: OrderVersion,
        status: TerminalStatus,
    },
    StartupOrphan {
        v: OrderVersion,
    },
}

impl QuarantinedOrigin {
    #[inline]
    pub const fn is_from_replace(&self) -> bool {
        matches!(self, Self::Replace { .. })
    }

    pub fn resting_price_range(&self) -> RestingPriceRange {
        match self {
            Self::Place { v }
            | Self::Cancel { v }
            | Self::TerminalTimeout { v, .. }
            | Self::StartupOrphan { v } => RestingPriceRange::from_versions(v.price, None),
            Self::Replace { v1, v2 } => RestingPriceRange::from_versions(v1.price, Some(v2.price)),
        }
    }

    pub fn total_remaining_qty(&self) -> Result<FixedDecimal, DomainError> {
        match self {
            Self::Place { v }
            | Self::Cancel { v }
            | Self::TerminalTimeout { v, .. }
            | Self::StartupOrphan { v } => Ok(v.remaining_qty),
            Self::Replace { v1, v2 } => v1.remaining_qty.checked_add(v2.remaining_qty),
        }
    }
}

/// États complets d'un slot d'ordre `(pair, side)` (`REQ-EXE-001`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderState {
    Idle,
    PendingPlace {
        v: OrderVersion,
        intent_ts_ms: u64,
    },
    Live {
        v: OrderVersion,
    },
    PendingCancel {
        v: OrderVersion,
        intent_ts_ms: u64,
    },
    PendingReplace {
        v1: OrderVersion,
        v2: Box<OrderVersion>,
        intent_ts_ms: u64,
    },
    Ambiguous {
        origin: AmbiguousOrigin,
        started_mono_us: u64,
        intent_ts_ms: u64,
        order_sent_ts_ms: u64,
    },
    Terminal {
        v: OrderVersion,
        status: TerminalStatus,
        closed_mono_us: u64,
        closed_ts_ms: u64,
        filled_size_confirmed: Option<FixedDecimal>,
        accounted_fills: FixedDecimal,
    },
    Quarantined {
        origin: QuarantinedOrigin,
        reason: String,
        sticky: bool,
        entered_mono_us: u64,
    },
}

/// Erreur de transition illégale de la machine à états d'ordre.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderSmError {
    IllegalTransition {
        from: &'static str,
        action: &'static str,
    },
    SideMismatch,
    FilledSizeMismatch,
    ArithmeticOverflow,
    Overfill,
}

impl fmt::Display for OrderSmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IllegalTransition { from, action } => {
                write!(f, "illegal order transition '{action}' from state '{from}'")
            }
            Self::SideMismatch => f.write_str("order version side does not match slot side"),
            Self::FilledSizeMismatch => {
                f.write_str("accounted_fills does not match confirmed filled_size")
            }
            Self::ArithmeticOverflow => {
                f.write_str("arithmetic overflow updating order accounted_fills")
            }
            Self::Overfill => f.write_str("fill quantity exceeds order remaining_qty"),
        }
    }
}

impl std::error::Error for OrderSmError {}

/// Effet secondaire normatif produit par une transition d'état d'ordre.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotTransitionOutcome {
    pub prev_state: &'static str,
    pub new_state: &'static str,
    pub escalate_pair_role: Option<QuarantineReason>,
    pub replaced_v1: Option<OrderVersion>,
    pub lifts_pair_quarantine: bool,
}

/// Slot unique `(pair, side)` portant au plus `1` ordre actif (`REQ-EXE-001`).
#[derive(Debug, Clone)]
pub struct OrderSlot {
    pub pair: TradingPair,
    pub side: ExecOrderSide,
    state: OrderState,
}

impl OrderSlot {
    pub fn new(pair: TradingPair, side: ExecOrderSide) -> Self {
        Self {
            pair,
            side,
            state: OrderState::Idle,
        }
    }

    pub fn state(&self) -> &OrderState {
        &self.state
    }

    pub fn state_label(&self) -> &'static str {
        match self.state {
            OrderState::Idle => "idle",
            OrderState::PendingPlace { .. } => "pending_place",
            OrderState::Live { .. } => "live",
            OrderState::PendingCancel { .. } => "pending_cancel",
            OrderState::PendingReplace { .. } => "pending_replace",
            OrderState::Ambiguous { .. } => "ambiguous",
            OrderState::Terminal { .. } => "terminal",
            OrderState::Quarantined { .. } => "quarantined",
        }
    }

    /// Indique si le slot est « en vol » (`REQ-RSK-010` : `Live` est explicitement exclu).
    #[inline]
    pub fn is_in_flight(&self) -> bool {
        matches!(
            self.state,
            OrderState::PendingPlace { .. }
                | OrderState::PendingCancel { .. }
                | OrderState::PendingReplace { .. }
                | OrderState::Ambiguous { .. }
        )
    }

    /// Indique si le slot est non-`Idle` pour le calcul d'exposition pire cas (`REQ-RSK-002`).
    #[inline]
    pub fn is_non_idle_for_exposure(&self) -> bool {
        !matches!(self.state, OrderState::Idle)
    }

    /// Enveloppe de prix pour la garde anti-croisement propre (`min/max(V1, V2)` si `Replace` non clos).
    pub fn resting_price_range(&self) -> Option<RestingPriceRange> {
        match &self.state {
            OrderState::Idle => None,
            OrderState::PendingPlace { v, .. }
            | OrderState::Live { v }
            | OrderState::PendingCancel { v, .. }
            | OrderState::Terminal { v, .. } => {
                Some(RestingPriceRange::from_versions(v.price, None))
            }
            OrderState::PendingReplace { v1, v2, .. } => {
                Some(RestingPriceRange::from_versions(v1.price, Some(v2.price)))
            }
            OrderState::Ambiguous { origin, .. } => Some(origin.resting_price_range()),
            OrderState::Quarantined { origin, .. } => Some(origin.resting_price_range()),
        }
    }

    /// Quantité restante pire cas (`V1.remaining + V2.remaining` si `Replace` non clos).
    /// Propage explicitement tout débordement `DomainError::Overflow` en fail-closed.
    pub fn worst_remaining_qty(&self) -> Result<FixedDecimal, DomainError> {
        match &self.state {
            OrderState::Idle => Ok(FixedDecimal::ZERO),
            OrderState::PendingPlace { v, .. }
            | OrderState::Live { v }
            | OrderState::PendingCancel { v, .. }
            | OrderState::Terminal { v, .. } => Ok(v.remaining_qty),
            OrderState::PendingReplace { v1, v2, .. } => {
                v1.remaining_qty.checked_add(v2.remaining_qty)
            }
            OrderState::Ambiguous { origin, .. } => origin.total_remaining_qty(),
            OrderState::Quarantined { origin, .. } => origin.total_remaining_qty(),
        }
    }

    /// `Idle -> PendingPlace`.
    pub fn begin_place(
        &mut self,
        v: OrderVersion,
        intent_ts_ms: u64,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        if v.side != self.side {
            return Err(OrderSmError::SideMismatch);
        }
        if !matches!(self.state, OrderState::Idle) {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "begin_place",
            });
        }
        self.state = OrderState::PendingPlace { v, intent_ts_ms };
        Ok(SlotTransitionOutcome {
            prev_state: "idle",
            new_state: "pending_place",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// Reçu `place_order` : valide `client_order_id == sent && !venue_order_id.trim().is_empty()` (`REQ-EXE-002`).
    /// Si invalide, verrouille immédiatement en `Ambiguous`.
    pub fn on_place_receipt(
        &mut self,
        receipt_client_order_id: &str,
        venue_order_id: &str,
        t_ack_mono_us: u64,
        now_mono_us: u64,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        let OrderState::PendingPlace { v, intent_ts_ms } = &self.state else {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "on_place_receipt",
            });
        };
        let mut next_v = v.clone();
        let intent_ts = *intent_ts_ms;
        if receipt_client_order_id == next_v.client_order_id && !venue_order_id.trim().is_empty() {
            next_v.venue_order_id = Some(venue_order_id.to_string());
            next_v.t_ack_mono_us = Some(t_ack_mono_us);
            self.state = OrderState::Live { v: next_v };
            Ok(SlotTransitionOutcome {
                prev_state: "pending_place",
                new_state: "live",
                escalate_pair_role: None,
                replaced_v1: None,
                lifts_pair_quarantine: false,
            })
        } else {
            let sent_ts = next_v.sent_ts_ms;
            self.state = OrderState::Ambiguous {
                origin: AmbiguousOrigin::Place { v: next_v },
                started_mono_us: now_mono_us,
                intent_ts_ms: intent_ts,
                order_sent_ts_ms: sent_ts,
            };
            Ok(SlotTransitionOutcome {
                prev_state: "pending_place",
                new_state: "ambiguous",
                escalate_pair_role: None,
                replaced_v1: None,
                lifts_pair_quarantine: false,
            })
        }
    }

    /// Rejet synchrone `place_order` sans `V1` (`400/422`, `429`, `InvalidRequest`, `is_connect()`) :
    /// `PendingPlace -> Idle` immédiat sans `post_terminal_grace_ms` (`REQ-EXE-001`, `REQ-RSK-009`).
    pub fn on_place_sync_reject_to_idle(&mut self) -> Result<SlotTransitionOutcome, OrderSmError> {
        if !matches!(self.state, OrderState::PendingPlace { .. }) {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "on_place_sync_reject_to_idle",
            });
        }
        self.state = OrderState::Idle;
        Ok(SlotTransitionOutcome {
            prev_state: "pending_place",
            new_state: "idle",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// `HTTP 404` sur `place_order` : `PendingPlace -> OrderState::Quarantined` + escalade
    /// `PairRole::Quarantined` **sticky** (`REQ-EXE-001`, `REQ-RSK-009`, `REQ-ROL-004 (3)`).
    pub fn on_place_404_quarantine(
        &mut self,
        now_mono_us: u64,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        let OrderState::PendingPlace { v, .. } = &self.state else {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "on_place_404_quarantine",
            });
        };
        let v_clone = v.clone();
        self.state = OrderState::Quarantined {
            origin: QuarantinedOrigin::Place { v: v_clone },
            reason: "place_order_404_sticky".to_string(),
            sticky: true,
            entered_mono_us: now_mono_us,
        };
        Ok(SlotTransitionOutcome {
            prev_state: "pending_place",
            new_state: "quarantined",
            escalate_pair_role: Some(QuarantineReason::PlaceOrderNotFound),
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// `Live -> PendingCancel`.
    pub fn begin_cancel(
        &mut self,
        intent_ts_ms: u64,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        let OrderState::Live { v } = &self.state else {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "begin_cancel",
            });
        };
        let v_clone = v.clone();
        self.state = OrderState::PendingCancel {
            v: v_clone,
            intent_ts_ms,
        };
        Ok(SlotTransitionOutcome {
            prev_state: "live",
            new_state: "pending_cancel",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// `PendingCancel -> Terminal { Canceled }` après `DELETE 200 OK` (attente voie `(i)` ou `(ii)`).
    pub fn on_cancel_200_ok(
        &mut self,
        closed_mono_us: u64,
        closed_ts_ms: u64,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        let OrderState::PendingCancel { v, .. } = &self.state else {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "on_cancel_200_ok",
            });
        };
        let v_clone = v.clone();
        let accounted = v_clone.accounted_fills;
        self.state = OrderState::Terminal {
            v: v_clone,
            status: TerminalStatus::Canceled,
            closed_mono_us,
            closed_ts_ms,
            filled_size_confirmed: None,
            accounted_fills: accounted,
        };
        Ok(SlotTransitionOutcome {
            prev_state: "pending_cancel",
            new_state: "terminal",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// `PendingCancel -> Live` (rejet non-404 confirmé ouvert ou retry `429`/pré-TCP `is_connect()`).
    pub fn on_cancel_back_to_live(&mut self) -> Result<SlotTransitionOutcome, OrderSmError> {
        let OrderState::PendingCancel { v, .. } = &self.state else {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "on_cancel_back_to_live",
            });
        };
        let v_clone = v.clone();
        self.state = OrderState::Live { v: v_clone };
        Ok(SlotTransitionOutcome {
            prev_state: "pending_cancel",
            new_state: "live",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// `Live -> PendingReplace { v1, v2 }`.
    pub fn begin_replace(
        &mut self,
        mut v2: OrderVersion,
        intent_ts_ms: u64,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        if v2.side != self.side {
            return Err(OrderSmError::SideMismatch);
        }
        let OrderState::Live { v: v1 } = &self.state else {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "begin_replace",
            });
        };
        let v1_clone = v1.clone();
        v2.parent_client_order_id = Some(v1_clone.client_order_id.clone());
        self.state = OrderState::PendingReplace {
            v1: v1_clone,
            v2: Box::new(v2),
            intent_ts_ms,
        };
        Ok(SlotTransitionOutcome {
            prev_state: "live",
            new_state: "pending_replace",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// Reçu `replace_order` : met immédiatement à jour `venue_order_id` de `V2` et retourne `replaced_v1`.
    pub fn on_replace_receipt(
        &mut self,
        receipt_client_order_id: &str,
        new_venue_order_id: &str,
        t_ack_mono_us: u64,
        now_mono_us: u64,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        let OrderState::PendingReplace {
            v1,
            v2,
            intent_ts_ms,
        } = &self.state
        else {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "on_replace_receipt",
            });
        };
        let v1_clone = v1.clone();
        let mut v2_next = (**v2).clone();
        let intent_ts = *intent_ts_ms;
        if receipt_client_order_id == v2_next.client_order_id
            && !new_venue_order_id.trim().is_empty()
        {
            v2_next.venue_order_id = Some(new_venue_order_id.to_string());
            v2_next.t_ack_mono_us = Some(t_ack_mono_us);
            self.state = OrderState::Live { v: v2_next };
            Ok(SlotTransitionOutcome {
                prev_state: "pending_replace",
                new_state: "live",
                escalate_pair_role: None,
                replaced_v1: Some(v1_clone),
                lifts_pair_quarantine: false,
            })
        } else {
            let order_sent_ts_ms = v1_clone.sent_ts_ms.min(v2_next.sent_ts_ms);
            self.state = OrderState::Ambiguous {
                origin: AmbiguousOrigin::Replace {
                    v1: v1_clone,
                    v2: Box::new(v2_next),
                },
                started_mono_us: now_mono_us,
                intent_ts_ms: intent_ts,
                order_sent_ts_ms,
            };
            Ok(SlotTransitionOutcome {
                prev_state: "pending_replace",
                new_state: "ambiguous",
                escalate_pair_role: None,
                replaced_v1: None,
                lifts_pair_quarantine: false,
            })
        }
    }

    /// Verrouille `PendingPlace | PendingCancel | PendingReplace -> OrderState::Ambiguous`.
    pub fn enter_ambiguous(
        &mut self,
        started_mono_us: u64,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        let prev = self.state_label();
        let (origin, intent_ts_ms) = match &self.state {
            OrderState::PendingPlace { v, intent_ts_ms } => {
                (AmbiguousOrigin::Place { v: v.clone() }, *intent_ts_ms)
            }
            OrderState::PendingCancel { v, intent_ts_ms } => {
                (AmbiguousOrigin::Cancel { v: v.clone() }, *intent_ts_ms)
            }
            OrderState::PendingReplace {
                v1,
                v2,
                intent_ts_ms,
            } => (
                AmbiguousOrigin::Replace {
                    v1: v1.clone(),
                    v2: v2.clone(),
                },
                *intent_ts_ms,
            ),
            _ => {
                return Err(OrderSmError::IllegalTransition {
                    from: prev,
                    action: "enter_ambiguous",
                });
            }
        };
        let order_sent_ts_ms = origin.order_sent_ts_ms();
        self.state = OrderState::Ambiguous {
            origin,
            started_mono_us,
            intent_ts_ms,
            order_sent_ts_ms,
        };
        Ok(SlotTransitionOutcome {
            prev_state: prev,
            new_state: "ambiguous",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// `Ambiguous -> Live` : initialise impérativement `t_ack_mono_us = Some(t_reconcile_mono_us)` (`REQ-RSK-011 (c)`).
    pub fn adopt_live_from_ambiguous(
        &mut self,
        mut v: OrderVersion,
        t_reconcile_mono_us: u64,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        if v.side != self.side {
            return Err(OrderSmError::SideMismatch);
        }
        if !matches!(self.state, OrderState::Ambiguous { .. }) {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "adopt_live_from_ambiguous",
            });
        }
        v.t_ack_mono_us = Some(t_reconcile_mono_us);
        self.state = OrderState::Live { v };
        Ok(SlotTransitionOutcome {
            prev_state: "ambiguous",
            new_state: "live",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// `Ambiguous -> Terminal`.
    pub fn adopt_terminal_from_ambiguous(
        &mut self,
        v: OrderVersion,
        status: TerminalStatus,
        closed_mono_us: u64,
        closed_ts_ms: u64,
        filled_size_confirmed: Option<FixedDecimal>,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        if v.side != self.side {
            return Err(OrderSmError::SideMismatch);
        }
        if !matches!(self.state, OrderState::Ambiguous { .. }) {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "adopt_terminal_from_ambiguous",
            });
        }
        let accounted_fills = v.accounted_fills;
        self.state = OrderState::Terminal {
            v,
            status,
            closed_mono_us,
            closed_ts_ms,
            filled_size_confirmed,
            accounted_fills,
        };
        Ok(SlotTransitionOutcome {
            prev_state: "ambiguous",
            new_state: "terminal",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// `Ambiguous -> OrderState::Quarantined` (+ escalade immédiate `PairRole::Quarantined`, `REQ-ROL-004`).
    pub fn quarantine_from_ambiguous(
        &mut self,
        reason: QuarantineReason,
        now_mono_us: u64,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        let OrderState::Ambiguous { origin, .. } = &self.state else {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "quarantine_from_ambiguous",
            });
        };
        let q_origin = match origin.clone() {
            AmbiguousOrigin::Place { v } => QuarantinedOrigin::Place { v },
            AmbiguousOrigin::Cancel { v } => QuarantinedOrigin::Cancel { v },
            AmbiguousOrigin::Replace { v1, v2 } => QuarantinedOrigin::Replace { v1, v2 },
        };
        self.state = OrderState::Quarantined {
            origin: q_origin,
            reason: reason.code().to_string(),
            sticky: reason.is_sticky(),
            entered_mono_us: now_mono_us,
        };
        Ok(SlotTransitionOutcome {
            prev_state: "ambiguous",
            new_state: "quarantined",
            escalate_pair_role: Some(reason),
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// Enregistre un fill attribué `Exact` sur le slot `Terminal` (ou `Live`/`PendingCancel`/`PendingPlace`).
    /// Rejette atomiquement tout débordement `accounted_fills` (`ArithmeticOverflow`) et tout
    /// sur-fill `fill_qty > remaining_qty` (`Overfill`) sans muter le slot en cas d'erreur.
    pub fn record_accounted_fill(&mut self, fill_qty: FixedDecimal) -> Result<(), OrderSmError> {
        match &mut self.state {
            OrderState::Live { v }
            | OrderState::PendingCancel { v, .. }
            | OrderState::PendingPlace { v, .. } => {
                let next_accounted = v
                    .accounted_fills
                    .checked_add(fill_qty)
                    .map_err(|_| OrderSmError::ArithmeticOverflow)?;
                let next_remaining = v
                    .remaining_qty
                    .checked_sub(fill_qty)
                    .map_err(|_| OrderSmError::Overfill)?;
                v.accounted_fills = next_accounted;
                v.remaining_qty = next_remaining;
                Ok(())
            }
            OrderState::Terminal {
                v, accounted_fills, ..
            } => {
                let next_accounted = accounted_fills
                    .checked_add(fill_qty)
                    .map_err(|_| OrderSmError::ArithmeticOverflow)?;
                let next_remaining = v
                    .remaining_qty
                    .checked_sub(fill_qty)
                    .map_err(|_| OrderSmError::Overfill)?;
                *accounted_fills = next_accounted;
                v.accounted_fills = next_accounted;
                v.remaining_qty = next_remaining;
                Ok(())
            }
            _ => Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "record_accounted_fill",
            }),
        }
    }

    /// **Voie `(i)`** de clôture `Terminal -> Idle` : confirmation autoritative d'état terminal
    /// avec `filled_size` numérique (`== 0` ou `== accounted_fills`) (`REQ-EXE-001`, `REQ-EXE-006`).
    pub fn try_close_terminal_way_i(
        &mut self,
        confirmed_filled_size: FixedDecimal,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        let OrderState::Terminal {
            accounted_fills,
            filled_size_confirmed,
            ..
        } = &mut self.state
        else {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "try_close_terminal_way_i",
            });
        };
        *filled_size_confirmed = Some(confirmed_filled_size);
        if confirmed_filled_size.is_zero() || *accounted_fills == confirmed_filled_size {
            self.state = OrderState::Idle;
            Ok(SlotTransitionOutcome {
                prev_state: "terminal",
                new_state: "idle",
                escalate_pair_role: None,
                replaced_v1: None,
                lifts_pair_quarantine: false,
            })
        } else {
            Err(OrderSmError::FilledSizeMismatch)
        }
    }

    /// **Voie `(ii)`** de clôture `Terminal -> Idle` : exige un jeton `WayIiProof` émis
    /// exclusivement par `private_trades::verify_terminal_close_way_ii` (`REQ-EXE-001`, `REQ-EXE-006`).
    pub fn close_terminal_way_ii(
        &mut self,
        _proof: WayIiProof,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        if !matches!(self.state, OrderState::Terminal { .. }) {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "close_terminal_way_ii",
            });
        }
        self.state = OrderState::Idle;
        Ok(SlotTransitionOutcome {
            prev_state: "terminal",
            new_state: "idle",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// Transition bornée obligatoire `Terminal -> OrderState::Quarantined` à `terminal_deadline_ms`
    /// (`REQ-EXE-001`, `REQ-EXE-006`, débloque tout live-lock `REQ-RSK-010`).
    pub fn check_terminal_deadline(
        &mut self,
        now_mono_us: u64,
        terminal_deadline_ms: u64,
    ) -> Option<SlotTransitionOutcome> {
        let expired = matches!(&self.state, OrderState::Terminal { closed_mono_us, .. }
            if now_mono_us.saturating_sub(*closed_mono_us)
                >= terminal_deadline_ms.saturating_mul(1_000));
        if !expired {
            return None;
        }
        let OrderState::Terminal { v, status, .. } = &self.state else {
            return None;
        };
        let v_clone = v.clone();
        let st = *status;
        self.state = OrderState::Quarantined {
            origin: QuarantinedOrigin::TerminalTimeout {
                v: v_clone,
                status: st,
            },
            reason: "terminal_deadline_exceeded".to_string(),
            sticky: false,
            entered_mono_us: now_mono_us,
        };
        Some(SlotTransitionOutcome {
            prev_state: "terminal",
            new_state: "quarantined",
            escalate_pair_role: Some(QuarantineReason::OrderSlotQuarantined {
                detail_code: "terminal_deadline_exceeded",
            }),
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// Escalade forcée d'un slot (ex. orphelin démarrage ou anomalie `private_trades`).
    pub fn force_quarantine_orphan(
        &mut self,
        v: OrderVersion,
        now_mono_us: u64,
    ) -> SlotTransitionOutcome {
        let prev = self.state_label();
        self.state = OrderState::Quarantined {
            origin: QuarantinedOrigin::StartupOrphan { v },
            reason: "startup_orphan_quarantine_sticky".to_string(),
            sticky: true,
            entered_mono_us: now_mono_us,
        };
        SlotTransitionOutcome {
            prev_state: prev,
            new_state: "quarantined",
            escalate_pair_role: Some(QuarantineReason::StartupOrphan),
            replaced_v1: None,
            lifts_pair_quarantine: false,
        }
    }

    /// Sortie `OrderState::Quarantined -> Idle` (condition `(a)` seule : absence prouvée).
    /// **Ne lève jamais `PairRole::Quarantined` !**
    pub fn recover_quarantined_to_idle(&mut self) -> Result<SlotTransitionOutcome, OrderSmError> {
        if !matches!(self.state, OrderState::Quarantined { .. }) {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "recover_quarantined_to_idle",
            });
        }
        self.state = OrderState::Idle;
        Ok(SlotTransitionOutcome {
            prev_state: "quarantined",
            new_state: "idle",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// Sortie `OrderState::Quarantined -> Live` (condition `(a)` seule : ordre confirmé actif).
    /// Initialise `t_ack_mono_us = Some(t_reconcile_mono_us)` (`REQ-RSK-011 (c)`).
    /// **Ne lève jamais `PairRole::Quarantined` !**
    pub fn recover_quarantined_to_live(
        &mut self,
        mut v: OrderVersion,
        t_reconcile_mono_us: u64,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        if v.side != self.side {
            return Err(OrderSmError::SideMismatch);
        }
        if !matches!(self.state, OrderState::Quarantined { .. }) {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "recover_quarantined_to_live",
            });
        }
        v.t_ack_mono_us = Some(t_reconcile_mono_us);
        self.state = OrderState::Live { v };
        Ok(SlotTransitionOutcome {
            prev_state: "quarantined",
            new_state: "live",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }

    /// Sortie `OrderState::Quarantined -> Terminal` (condition `(a)` seule : état terminal + `filled_size`).
    /// **Ne lève jamais `PairRole::Quarantined` !**
    pub fn recover_quarantined_to_terminal(
        &mut self,
        v: OrderVersion,
        status: TerminalStatus,
        closed_mono_us: u64,
        closed_ts_ms: u64,
        filled_size_confirmed: FixedDecimal,
    ) -> Result<SlotTransitionOutcome, OrderSmError> {
        if v.side != self.side {
            return Err(OrderSmError::SideMismatch);
        }
        if !matches!(self.state, OrderState::Quarantined { .. }) {
            return Err(OrderSmError::IllegalTransition {
                from: self.state_label(),
                action: "recover_quarantined_to_terminal",
            });
        }
        let accounted = v.accounted_fills;
        self.state = OrderState::Terminal {
            v,
            status,
            closed_mono_us,
            closed_ts_ms,
            filled_size_confirmed: Some(filled_size_confirmed),
            accounted_fills: accounted,
        };
        Ok(SlotTransitionOutcome {
            prev_state: "quarantined",
            new_state: "terminal",
            escalate_pair_role: None,
            replaced_v1: None,
            lifts_pair_quarantine: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(s: &str) -> FixedDecimal {
        FixedDecimal::parse(s).unwrap()
    }

    fn version(cid: &str, price: &str, qty: &str) -> OrderVersion {
        OrderVersion {
            client_order_id: cid.to_string(),
            venue_order_id: None,
            parent_client_order_id: None,
            local_order_seq: 1,
            side: ExecOrderSide::Buy,
            price: dec(price),
            original_qty: dec(qty),
            remaining_qty: dec(qty),
            filled_qty_confirmed: None,
            accounted_fills: FixedDecimal::ZERO,
            sent_mono_us: 1_000_000,
            sent_ts_ms: 1_700_000_000_000,
            t_ack_mono_us: None,
            fee_quote_reserved: FixedDecimal::ZERO,
        }
    }

    #[test]
    fn sync_reject_to_idle_404_sticky_and_terminal_deadline() {
        let pair = TradingPair::parse("AAA-QQQ").unwrap();
        let mut slot = OrderSlot::new(pair, ExecOrderSide::Buy);

        // Rejet synchrone -> Idle immédiat sans post_terminal_grace_ms
        slot.begin_place(version("cid-1", "100", "0.01"), 1_000)
            .unwrap();
        assert!(slot.is_in_flight());
        let out = slot.on_place_sync_reject_to_idle().unwrap();
        assert_eq!(out.new_state, "idle");
        assert!(!slot.is_in_flight());

        // 404 place_order -> OrderState::Quarantined + escalade sticky
        slot.begin_place(version("cid-2", "100", "0.01"), 2_000)
            .unwrap();
        let q = slot.on_place_404_quarantine(2_000_000).unwrap();
        assert_eq!(
            q.escalate_pair_role,
            Some(QuarantineReason::PlaceOrderNotFound)
        );
        assert!(q.escalate_pair_role.unwrap().is_sticky());

        // Sortie slot (a) seule NE lève PAS PairRole::Quarantined
        let rec = slot.recover_quarantined_to_idle().unwrap();
        assert_eq!(rec.new_state, "idle");
        assert!(!rec.lifts_pair_quarantine);

        // Live -> PendingCancel -> Terminal -> dépassement terminal_deadline_ms (15_000 ms)
        slot.begin_place(version("cid-3", "100", "0.01"), 3_000)
            .unwrap();
        slot.on_place_receipt("cid-3", "vid-3", 3_100_000, 3_100_000)
            .unwrap();
        assert!(!slot.is_in_flight());
        slot.begin_cancel(3_200).unwrap();
        slot.on_cancel_200_ok(3_300_000, 3_300).unwrap();

        assert!(
            slot.check_terminal_deadline(3_300_000 + 14_999_000, 15_000)
                .is_none()
        );
        let td = slot
            .check_terminal_deadline(3_300_000 + 15_000_000, 15_000)
            .unwrap();
        assert_eq!(td.new_state, "quarantined");
        assert!(td.escalate_pair_role.is_some());
    }

    #[test]
    fn way_i_immediate_close_and_ambiguous_replace_price_envelope() {
        let pair = TradingPair::parse("AAA-QQQ").unwrap();
        let mut slot = OrderSlot::new(pair, ExecOrderSide::Buy);

        let v1 = version("cid-v1", "99.90", "0.01");
        slot.begin_place(v1, 1_000).unwrap();
        slot.on_place_receipt("cid-v1", "vid-v1", 1_100_000, 1_100_000)
            .unwrap();
        let v2 = version("cid-v2", "100.05", "0.01");
        slot.begin_replace(v2, 1_200).unwrap();
        assert_eq!(slot.worst_remaining_qty(), Ok(dec("0.02")));
        let rng = slot.resting_price_range().unwrap();
        assert_eq!(rng.min_price, dec("99.90"));
        assert_eq!(rng.max_price, dec("100.05"));

        // Passage en Ambiguous(Replace) conserve l'enveloppe V1/V2 et le double-quantum
        slot.enter_ambiguous(1_300_000).unwrap();
        assert_eq!(slot.worst_remaining_qty(), Ok(dec("0.02")));
        assert_eq!(slot.resting_price_range(), Some(rng));

        // Adoption Live initialise t_ack_mono_us = t_reconcile_mono_us
        let v2_adopted = version("cid-v2", "100.05", "0.01");
        slot.adopt_live_from_ambiguous(v2_adopted, 2_500_000)
            .unwrap();
        if let OrderState::Live { v } = slot.state() {
            assert_eq!(v.t_ack_mono_us, Some(2_500_000));
        } else {
            panic!("expected Live");
        }

        // Voie (i) refuse fermeture si accounted_fills != filled_size
        slot.begin_cancel(3_000).unwrap();
        slot.on_cancel_200_ok(3_100_000, 3_100).unwrap();
        assert_eq!(
            slot.try_close_terminal_way_i(dec("0.005")),
            Err(OrderSmError::FilledSizeMismatch)
        );
        slot.record_accounted_fill(dec("0.005")).unwrap();
        let closed = slot.try_close_terminal_way_i(dec("0.005")).unwrap();
        assert_eq!(closed.new_state, "idle");
    }

    #[test]
    fn overflow_and_overfill_rejected_atomically_fail_closed() {
        let pair = TradingPair::parse("AAA-QQQ").unwrap();
        let mut slot = OrderSlot::new(pair, ExecOrderSide::Buy);
        let max_dec = FixedDecimal::from_parts(u128::MAX, 0).unwrap();

        // Overflow V1.remaining + V2.remaining en PendingReplace / Ambiguous / Quarantined
        let mut v1 = version("cid-max-1", "100", "1");
        v1.remaining_qty = max_dec;
        v1.original_qty = max_dec;
        slot.begin_place(v1, 1_000).unwrap();
        slot.on_place_receipt("cid-max-1", "vid-max-1", 1_100_000, 1_100_000)
            .unwrap();
        let mut v2 = version("cid-max-2", "101", "1");
        v2.remaining_qty = dec("1");
        slot.begin_replace(v2, 1_200).unwrap();
        assert_eq!(slot.worst_remaining_qty(), Err(DomainError::Overflow));

        slot.enter_ambiguous(1_300_000).unwrap();
        assert_eq!(slot.worst_remaining_qty(), Err(DomainError::Overflow));
        if let OrderState::Ambiguous { origin, .. } = slot.state() {
            assert_eq!(origin.total_remaining_qty(), Err(DomainError::Overflow));
        } else {
            panic!("expected Ambiguous");
        }

        slot.quarantine_from_ambiguous(
            QuarantineReason::OrderSlotQuarantined {
                detail_code: "replace_timeout",
            },
            2_000_000,
        )
        .unwrap();
        assert_eq!(slot.worst_remaining_qty(), Err(DomainError::Overflow));
        if let OrderState::Quarantined { origin, .. } = slot.state() {
            assert_eq!(origin.total_remaining_qty(), Err(DomainError::Overflow));
        } else {
            panic!("expected Quarantined");
        }

        // record_accounted_fill : Overfill et ArithmeticOverflow rejetés sans mutation
        let mut slot2 = OrderSlot::new(TradingPair::parse("BBB-QQQ").unwrap(), ExecOrderSide::Buy);
        slot2
            .begin_place(version("cid-f", "100", "0.01"), 1_000)
            .unwrap();
        slot2
            .on_place_receipt("cid-f", "vid-f", 1_100_000, 1_100_000)
            .unwrap();
        assert_eq!(
            slot2.record_accounted_fill(dec("0.011")),
            Err(OrderSmError::Overfill)
        );
        if let OrderState::Live { v } = slot2.state() {
            assert_eq!(v.accounted_fills, FixedDecimal::ZERO);
            assert_eq!(v.remaining_qty, dec("0.01"));
        } else {
            panic!("expected Live");
        }

        // Overflow accounted_fills en Terminal
        let mut v_ovf = version("cid-ovf", "100", "1");
        v_ovf.accounted_fills = max_dec;
        v_ovf.remaining_qty = dec("1");
        slot2.force_quarantine_orphan(v_ovf.clone(), 1_200_000);
        slot2
            .recover_quarantined_to_terminal(
                v_ovf,
                TerminalStatus::Canceled,
                1_300_000,
                1_300,
                dec("1"),
            )
            .unwrap();
        assert_eq!(
            slot2.record_accounted_fill(dec("1")),
            Err(OrderSmError::ArithmeticOverflow)
        );
        if let OrderState::Terminal {
            v, accounted_fills, ..
        } = slot2.state()
        {
            assert_eq!(*accounted_fills, max_dec);
            assert_eq!(v.remaining_qty, dec("1"));
        } else {
            panic!("expected Terminal");
        }

        // Sur-fill en Terminal
        let mut slot3 = OrderSlot::new(TradingPair::parse("CCC-QQQ").unwrap(), ExecOrderSide::Buy);
        slot3
            .begin_place(version("cid-t", "100", "0.01"), 1_000)
            .unwrap();
        slot3
            .on_place_receipt("cid-t", "vid-t", 1_100_000, 1_100_000)
            .unwrap();
        slot3.begin_cancel(1_200).unwrap();
        slot3.on_cancel_200_ok(1_300_000, 1_300).unwrap();
        assert_eq!(
            slot3.record_accounted_fill(dec("0.02")),
            Err(OrderSmError::Overfill)
        );
    }

    #[test]
    fn receipts_mismatch_cancel_back_to_live_way_ii_orphan_and_quarantine_recoveries() {
        use crate::clock::ClockSnapshot;
        use crate::config::EngineConfig;
        use crate::private_trades::PrivateTradesTracker;

        let pair = TradingPair::parse("AAA-QQQ").unwrap();
        let mut slot = OrderSlot::new(pair, ExecOrderSide::Buy);

        // on_place_receipt mismatch -> Ambiguous(Place)
        slot.begin_place(version("cid-1", "100", "0.01"), 1_000)
            .unwrap();
        let pm = slot
            .on_place_receipt("wrong-cid", "vid-1", 1_100_000, 1_100_000)
            .unwrap();
        assert_eq!(pm.new_state, "ambiguous");
        assert!(matches!(
            slot.state(),
            OrderState::Ambiguous {
                origin: AmbiguousOrigin::Place { .. },
                ..
            }
        ));
        let qa_place = slot
            .quarantine_from_ambiguous(
                QuarantineReason::OrderSlotQuarantined {
                    detail_code: "place_timeout",
                },
                2_000_000,
            )
            .unwrap();
        assert_eq!(qa_place.new_state, "quarantined");
        assert!(qa_place.escalate_pair_role.is_some());

        // recover_quarantined_to_live initialise t_ack_mono_us sans lever PairRole::Quarantined
        let rl = slot
            .recover_quarantined_to_live(version("cid-1", "100", "0.01"), 3_000_000)
            .unwrap();
        assert_eq!(rl.new_state, "live");
        assert!(!rl.lifts_pair_quarantine);
        if let OrderState::Live { v } = slot.state() {
            assert_eq!(v.t_ack_mono_us, Some(3_000_000));
        } else {
            panic!("expected Live");
        }

        // on_cancel_back_to_live
        slot.begin_cancel(3_100).unwrap();
        let back = slot.on_cancel_back_to_live().unwrap();
        assert_eq!(back.new_state, "live");

        // on_replace_receipt valide -> met à jour venue_order_id et retourne replaced_v1
        slot.begin_replace(version("cid-2", "101", "0.01"), 3_200)
            .unwrap();
        let rr_ok = slot
            .on_replace_receipt("cid-2", "vid-2", 3_300_000, 3_300_000)
            .unwrap();
        assert_eq!(rr_ok.new_state, "live");
        assert_eq!(
            rr_ok
                .replaced_v1
                .as_ref()
                .map(|v| v.client_order_id.as_str()),
            Some("cid-1")
        );
        if let OrderState::Live { v } = slot.state() {
            assert_eq!(v.venue_order_id.as_deref(), Some("vid-2"));
        } else {
            panic!("expected Live");
        }

        // on_replace_receipt mismatch (empty venue_order_id) -> Ambiguous(Replace)
        slot.begin_replace(version("cid-3", "102", "0.01"), 3_400)
            .unwrap();
        let rr_bad = slot
            .on_replace_receipt("cid-3", "", 3_500_000, 3_500_000)
            .unwrap();
        assert_eq!(rr_bad.new_state, "ambiguous");
        assert!(rr_bad.replaced_v1.is_none());
        assert!(matches!(
            slot.state(),
            OrderState::Ambiguous {
                origin: AmbiguousOrigin::Replace { .. },
                ..
            }
        ));

        // force_quarantine_orphan + recover_quarantined_to_terminal
        let q_orph = slot.force_quarantine_orphan(version("cid-orph", "99", "0.02"), 4_000_000);
        assert_eq!(
            q_orph.escalate_pair_role,
            Some(QuarantineReason::StartupOrphan)
        );
        let rt = slot
            .recover_quarantined_to_terminal(
                version("cid-orph", "99", "0.02"),
                TerminalStatus::Filled,
                4_100_000,
                1_001_000,
                dec("0.02"),
            )
            .unwrap();
        assert_eq!(rt.new_state, "terminal");
        assert!(!rt.lifts_pair_quarantine);

        // close_terminal_way_ii avec un vrai jeton WayIiProof
        let cfg = EngineConfig::default();
        let clock = ClockSnapshot::from_estimate(true, 0.0, 0.0, 25.0, 4_000);
        let mut pt = PrivateTradesTracker::new(1_000_000, &clock, 100);
        let closed_mono = 4_100_000;
        let closed_ts = 1_001_000;
        let poll = pt
            .prepare_poll(closed_mono + 5_100_000, closed_ts + 5_100, &clock, &cfg)
            .unwrap();
        pt.on_poll_response(poll, vec![], false, &cfg).unwrap();
        let proof = pt
            .verify_terminal_close_way_ii(1_000_000, closed_ts, closed_mono, &clock, &cfg)
            .unwrap();
        let closed_ii = slot.close_terminal_way_ii(proof).unwrap();
        assert_eq!(closed_ii.new_state, "idle");
        assert!(matches!(
            slot.close_terminal_way_ii(proof),
            Err(OrderSmError::IllegalTransition { .. })
        ));

        // Reçu place_order et replace_order avec venue_order_id whitespace-only -> Ambiguous
        let mut slot_ws =
            OrderSlot::new(TradingPair::parse("DDD-QQQ").unwrap(), ExecOrderSide::Buy);
        slot_ws
            .begin_place(version("cid-ws-1", "100", "0.01"), 1_000)
            .unwrap();
        let p_ws = slot_ws
            .on_place_receipt("cid-ws-1", "   ", 1_100_000, 1_100_000)
            .unwrap();
        assert_eq!(p_ws.new_state, "ambiguous");
        assert!(matches!(
            slot_ws.state(),
            OrderState::Ambiguous {
                origin: AmbiguousOrigin::Place { .. },
                ..
            }
        ));

        slot_ws
            .recover_quarantined_to_idle()
            .expect_err("ambiguous is not quarantined");
        let mut slot_ws2 =
            OrderSlot::new(TradingPair::parse("EEE-QQQ").unwrap(), ExecOrderSide::Buy);
        slot_ws2
            .begin_place(version("cid-ws-2", "100", "0.01"), 1_000)
            .unwrap();
        slot_ws2
            .on_place_receipt("cid-ws-2", "vid-ws-2", 1_100_000, 1_100_000)
            .unwrap();
        slot_ws2
            .begin_replace(version("cid-ws-3", "101", "0.01"), 1_200)
            .unwrap();
        let r_ws = slot_ws2
            .on_replace_receipt("cid-ws-3", " \t ", 1_300_000, 1_300_000)
            .unwrap();
        assert_eq!(r_ws.new_state, "ambiguous");
        assert!(r_ws.replaced_v1.is_none());
        assert!(matches!(
            slot_ws2.state(),
            OrderState::Ambiguous {
                origin: AmbiguousOrigin::Replace { .. },
                ..
            }
        ));
    }
}
