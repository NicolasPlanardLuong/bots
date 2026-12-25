//! Classification pure des erreurs mutateurs (`REQ-RSK-009`, `REQ-EXE-005`)
//! et matrice complète de décision de réconciliation (`PendingPlace`, `PendingReplace (1)..(5)`, `PendingCancel`).
//!
//! Zéro dépendance vers `revx-client`, zéro `unsafe`, zéro `.unwrap()`/`.expect()`/`panic!()`.

use domain::FixedDecimal;

use crate::config::EngineConfig;
use crate::exec_record::ExecOrderSide;
use crate::order_sm::{AmbiguousOrigin, TerminalStatus};
use crate::role_allocator::QuarantineReason;
use crate::signed_decimal::SignedDecimal;

/// Opération mutatrice soumise à classification et réconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutatorOp {
    Place,
    Replace,
    Cancel,
}

/// Classification pure sans dépendance `revx-client` des erreurs mutateurs (`REQ-RSK-009`, `REQ-EXE-005`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutatorErrorClass {
    /// `ErrorKind::Fatal` (`3xx/401/403/405/410`, PEM/URL/config/builder/horloge).
    Fatal { sub_account_wide: bool },
    /// `HTTP 429` (`RateLimited`).
    RateLimited { retry_after_ms: Option<u64> },
    /// `ErrorKind::InvalidRequest`.
    InvalidRequest,
    /// `ErrorKind::Transient` avec `is_connect() == true` (prouvé pré-TCP).
    TransientPreConnect,
    /// `ErrorKind::Transient` avec `is_connect() == false` (`408/425/418/423/500/501/505+`, timeout/body/decode/request).
    TransientOther,
    /// `ErrorKind::AmbiguousExecution` (`502..=504`, `JsonDeserialize`, etc.).
    AmbiguousExecution,
    /// `ErrorKind::OrderRejected` discriminé par `status_code()` et `is_insufficient_funds()`.
    OrderRejected {
        http_status: u16,
        is_insufficient_funds: bool,
    },
}

/// Compteur local de rejets consécutifs `400/422` hors `is_insufficient_funds()` (`REQ-RSK-009`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RejectCounter {
    pub consecutive_rejects: u32,
    pub paused_for_insufficient_funds: bool,
}

impl RejectCounter {
    /// Remise à zéro sur reçu `place_order` validé (`REQ-EXE-002`) ou sortie de `PairRole::Quarantined`.
    pub fn reset_consecutive_rejects(&mut self) {
        self.consecutive_rejects = 0;
    }

    /// Reprise après un `balances()` réussi suite à `is_insufficient_funds()`.
    pub fn clear_insufficient_funds_pause(&mut self) {
        self.paused_for_insufficient_funds = false;
    }
}

/// Action normative décidée face à une erreur mutatrice (`REQ-RSK-009`, `REQ-EXE-005`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutatorErrorDecision {
    /// `PendingPlace -> Idle` immédiat sans `post_terminal_grace_ms`.
    ReturnToIdleNoGrace {
        pause_insufficient_funds: bool,
        escalate_pair_role: Option<QuarantineReason>,
    },
    /// Retour `Live` (ou retry respectant `Retry-After`/backoff).
    RetryBackToLive {
        retry_after_ms: Option<u64>,
        pause_insufficient_funds: bool,
        escalate_pair_role: Option<QuarantineReason>,
    },
    /// Verrouillage immédiat en `OrderState::Ambiguous` (zéro retry aveugle).
    EnterAmbiguous {
        escalate_pair_role: Option<QuarantineReason>,
    },
    /// `404 place_order` ou `Fatal` : quarantaine sticky immédiate.
    QuarantineSticky { reason: QuarantineReason },
}

/// Dispatch pur des erreurs mutateurs (`REQ-RSK-009`, `REQ-EXE-005`).
///
/// Garantit :
/// - `Transient` non-`is_connect()` => `EnterAmbiguous` ;
/// - `is_insufficient_funds()` évalué **en priorité avant** `consecutive_rejects++` sur `400/422` ;
/// - `404 place_order` => `QuarantineSticky(PlaceOrderNotFound)`.
pub fn classify_mutator_error(
    op: MutatorOp,
    err: MutatorErrorClass,
    counter: &mut RejectCounter,
    max_consecutive_rejects: u32,
) -> MutatorErrorDecision {
    match err {
        MutatorErrorClass::Fatal { sub_account_wide } => MutatorErrorDecision::QuarantineSticky {
            reason: QuarantineReason::FatalError { sub_account_wide },
        },
        MutatorErrorClass::RateLimited { retry_after_ms } => match op {
            MutatorOp::Place => MutatorErrorDecision::ReturnToIdleNoGrace {
                pause_insufficient_funds: false,
                escalate_pair_role: None,
            },
            MutatorOp::Cancel | MutatorOp::Replace => MutatorErrorDecision::RetryBackToLive {
                retry_after_ms,
                pause_insufficient_funds: false,
                escalate_pair_role: None,
            },
        },
        MutatorErrorClass::InvalidRequest | MutatorErrorClass::TransientPreConnect => match op {
            MutatorOp::Place => MutatorErrorDecision::ReturnToIdleNoGrace {
                pause_insufficient_funds: false,
                escalate_pair_role: None,
            },
            MutatorOp::Cancel | MutatorOp::Replace => MutatorErrorDecision::RetryBackToLive {
                retry_after_ms: None,
                pause_insufficient_funds: false,
                escalate_pair_role: None,
            },
        },
        MutatorErrorClass::TransientOther | MutatorErrorClass::AmbiguousExecution => {
            MutatorErrorDecision::EnterAmbiguous {
                escalate_pair_role: None,
            }
        }
        MutatorErrorClass::OrderRejected {
            http_status,
            is_insufficient_funds,
        } => match http_status {
            400 | 422 => {
                // Priorité stricte is_insufficient_funds() AVANT consecutive_rejects++.
                let escalate_pair_role = if is_insufficient_funds {
                    counter.paused_for_insufficient_funds = true;
                    None
                } else {
                    counter.consecutive_rejects = counter.consecutive_rejects.saturating_add(1);
                    if counter.consecutive_rejects >= max_consecutive_rejects {
                        Some(QuarantineReason::ConsecutiveRejects)
                    } else {
                        None
                    }
                };
                match op {
                    MutatorOp::Place => MutatorErrorDecision::ReturnToIdleNoGrace {
                        pause_insufficient_funds: is_insufficient_funds,
                        escalate_pair_role,
                    },
                    MutatorOp::Replace => {
                        MutatorErrorDecision::EnterAmbiguous { escalate_pair_role }
                    }
                    MutatorOp::Cancel => MutatorErrorDecision::RetryBackToLive {
                        retry_after_ms: None,
                        pause_insufficient_funds: is_insufficient_funds,
                        escalate_pair_role,
                    },
                }
            }
            404 => match op {
                MutatorOp::Place => MutatorErrorDecision::QuarantineSticky {
                    reason: QuarantineReason::PlaceOrderNotFound,
                },
                MutatorOp::Cancel | MutatorOp::Replace => MutatorErrorDecision::EnterAmbiguous {
                    escalate_pair_role: None,
                },
            },
            409 => MutatorErrorDecision::EnterAmbiguous {
                escalate_pair_role: None,
            },
            _ => MutatorErrorDecision::EnterAmbiguous {
                escalate_pair_role: None,
            },
        },
    }
}

/// Calcule la fenêtre de scan `historical_orders` (`REQ-EXE-005`).
pub fn compute_reconcile_query_window(
    origin: &AmbiguousOrigin,
    intent_ts_ms: u64,
    now_epoch_ms: u64,
    reconcile_margin_ms: u64,
) -> (u64, u64) {
    let base_ts = match origin {
        AmbiguousOrigin::Place { .. } => intent_ts_ms,
        AmbiguousOrigin::Cancel { v } => v.sent_ts_ms.min(intent_ts_ms),
        AmbiguousOrigin::Replace { v1, .. } => v1.sent_ts_ms.min(intent_ts_ms),
    };
    let start_date = base_ts.saturating_sub(reconcile_margin_ms);
    let end_date = now_epoch_ms.max(start_date);
    (start_date, end_date)
}

/// Observation d'un ordre dans les scans paginés `active_orders` / `historical_orders`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObservedOrderState {
    Absent,
    Live {
        venue_order_id: String,
    },
    Terminal {
        venue_order_id: String,
        status: TerminalStatus,
        filled_size: Option<FixedDecimal>,
    },
}

/// Preuve synchrone `400/422` du sort de `V1` sur `replace_order` (lignes `(3)` et `(4)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum V1SyncRejectProof {
    StillLive,
    Terminal {
        status: TerminalStatus,
        filled_size: Option<FixedDecimal>,
    },
}

/// Entrée de la matrice de décision de réconciliation (`REQ-EXE-005`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileScanInput {
    pub is_replace: bool,
    pub is_cancel: bool,
    pub v1_obs: Option<ObservedOrderState>,
    pub c_new_obs: ObservedOrderState,
    pub sync_reject_v1_proof: Option<V1SyncRejectProof>,
    pub pagination_truncated: bool,
    pub elapsed_ms: u64,
    pub reconcile_timeout_ms: u64,
    /// Pour ligne `(1)` : indique si un fill partiel de `V1` enfreint `(a)` Sell ou `(b)` Buy sur `V2`.
    pub v1_partial_fill_breaks_v2: bool,
    /// Pour ligne `(1)` : indique si `terminal_deadline_ms` depuis `V1.closed_mono_us` est dépassé.
    pub v1_sync_terminal_deadline_exceeded: bool,
}

/// Décision complète issue de la matrice `REQ-EXE-005`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileDecision {
    /// Poursuivre la boucle de scans/retries en état `OrderState::Ambiguous` avec backoff.
    ContinueScanning,
    /// `PendingPlace`: adopter `V_new` via `Ambiguous -> Live` (`t_ack_mono_us = t_reconcile_mono_us`).
    AdoptNewLive { venue_order_id: String },
    /// `PendingPlace`: adopter `Terminal` (+ sync `private_trades`).
    AdoptNewTerminal {
        venue_order_id: String,
        status: TerminalStatus,
        filled_size: Option<FixedDecimal>,
        sync_private_trades: bool,
    },
    /// `PendingReplace (1)`: `V1` confirmé fermé, `C_new` `Live` -> adopter `V2` en gelant les 2 côtés
    /// pour sync `V1` (borné par `terminal_deadline_ms` depuis `V1.closed_mono_us`),
    /// et annuler `V2` immédiatement si `cancel_v2_immediately == true`.
    AdoptV2LiveWithV1SyncFreeze {
        v2_venue_order_id: String,
        cancel_v2_immediately: bool,
        freeze_both_sides: bool,
    },
    /// `PendingReplace (1)`: double-live (`V1` ET `V2` actifs) -> annuler `V1`, `V2` et quarantaine trigger `(2)`.
    DoubleLiveCancelBothAndQuarantine {
        v1_venue_order_id: String,
        v2_venue_order_id: String,
        escalate: QuarantineReason,
    },
    /// `PendingReplace (2)`: `C_new` terminal avec `V1` encore `Live` -> annuler `V1` + sync + quarantaine.
    CancelV1AndQuarantine {
        v1_venue_order_id: String,
        escalate: QuarantineReason,
    },
    /// `PendingReplace (2)`: `C_new` terminal avec `V1` confirmé fermé -> adopter `V2` terminal + sync.
    AdoptV2TerminalWithSync {
        v2_venue_order_id: String,
        status: TerminalStatus,
        filled_size: Option<FixedDecimal>,
    },
    /// `PendingCancel` / `PendingReplace (3)`: restaurer `V1 -> Live`.
    RestoreV1Live { relaunch_cancel: bool },
    /// `PendingCancel` / `PendingReplace (4)`: adopter l'état terminal exact de `V1`.
    AdoptV1Terminal {
        status: TerminalStatus,
        filled_size: Option<FixedDecimal>,
        sync_private_trades: bool,
    },
    /// Escalade obligatoire `OrderState::Quarantined` + `PairRole::Quarantined` (`REQ-ROL-004`).
    QuarantineSlotAndPair { escalate: QuarantineReason },
    /// `PendingReplace (1)` avec `v1_sync_terminal_deadline_exceeded && v1_partial_fill_breaks_v2` :
    /// escalade `OrderState::Quarantined` + `PairRole::Quarantined` **ET** annulation protectrice
    /// immédiate de `V2` déjà `Live` (`cancel_v2_immediately == true`).
    QuarantineSlotAndPairAndCancelV2 {
        v2_venue_order_id: String,
        cancel_v2_immediately: bool,
        escalate: QuarantineReason,
    },
}

fn is_rejected_zero_confirmed(obs: &ObservedOrderState) -> bool {
    matches!(
        obs,
        ObservedOrderState::Terminal {
            status: TerminalStatus::Rejected,
            filled_size: Some(q),
            ..
        } if q.is_zero()
    )
}

fn is_rejected_missing_filled_size(obs: &ObservedOrderState) -> bool {
    matches!(
        obs,
        ObservedOrderState::Terminal {
            status: TerminalStatus::Rejected,
            filled_size: None,
            ..
        }
    )
}

fn is_row2_terminal(obs: &ObservedOrderState) -> bool {
    match obs {
        ObservedOrderState::Terminal {
            status:
                TerminalStatus::Filled | TerminalStatus::Canceled | TerminalStatus::ExpiredUnknown,
            ..
        } => true,
        ObservedOrderState::Terminal {
            status: TerminalStatus::Rejected,
            filled_size: Some(q),
            ..
        } => !q.is_zero(),
        _ => false,
    }
}

/// Évalue la matrice normative complète `REQ-EXE-005` (`PendingPlace`, `PendingReplace (1)..(5)`, `PendingCancel`).
pub fn evaluate_reconcile_matrix(input: &ReconcileScanInput) -> ReconcileDecision {
    let timed_out = input.elapsed_ms >= input.reconcile_timeout_ms;

    if !input.is_replace && !input.is_cancel {
        // PendingPlace
        return match &input.c_new_obs {
            ObservedOrderState::Live { venue_order_id } => ReconcileDecision::AdoptNewLive {
                venue_order_id: venue_order_id.clone(),
            },
            ObservedOrderState::Terminal {
                venue_order_id,
                status,
                filled_size,
            } => ReconcileDecision::AdoptNewTerminal {
                venue_order_id: venue_order_id.clone(),
                status: *status,
                filled_size: *filled_size,
                sync_private_trades: !(*status == TerminalStatus::Rejected
                    && *filled_size == Some(FixedDecimal::ZERO)),
            },
            ObservedOrderState::Absent => {
                // Jamais conclure « absent » avant échéance ou si pagination tronquée.
                if timed_out {
                    ReconcileDecision::QuarantineSlotAndPair {
                        escalate: QuarantineReason::OrderSlotQuarantined {
                            detail_code: if input.pagination_truncated {
                                "reconcile_place_truncated"
                            } else {
                                "reconcile_place_absent_timeout"
                            },
                        },
                    }
                } else {
                    ReconcileDecision::ContinueScanning
                }
            }
        };
    }

    if input.is_cancel && !input.is_replace {
        // PendingCancel
        let v1 = input.v1_obs.as_ref().unwrap_or(&ObservedOrderState::Absent);
        return match v1 {
            ObservedOrderState::Live { .. } => ReconcileDecision::RestoreV1Live {
                relaunch_cancel: true,
            },
            ObservedOrderState::Terminal {
                status,
                filled_size,
                ..
            } => ReconcileDecision::AdoptV1Terminal {
                status: *status,
                filled_size: *filled_size,
                sync_private_trades: !(*status == TerminalStatus::Rejected
                    && *filled_size == Some(FixedDecimal::ZERO)),
            },
            ObservedOrderState::Absent => {
                if timed_out {
                    ReconcileDecision::QuarantineSlotAndPair {
                        escalate: QuarantineReason::OrderSlotQuarantined {
                            detail_code: if input.pagination_truncated {
                                "reconcile_cancel_truncated"
                            } else {
                                "reconcile_cancel_absent_timeout"
                            },
                        },
                    }
                } else {
                    ReconcileDecision::ContinueScanning
                }
            }
        };
    }

    // PendingReplace (lignes (1)..(5)).
    let v1 = input.v1_obs.as_ref().unwrap_or(&ObservedOrderState::Absent);
    let c_new = &input.c_new_obs;

    // Ligne (1) : C_new trouvé Live.
    if let ObservedOrderState::Live {
        venue_order_id: v2_id,
    } = c_new
    {
        return match v1 {
            ObservedOrderState::Live {
                venue_order_id: v1_id,
            } => ReconcileDecision::DoubleLiveCancelBothAndQuarantine {
                v1_venue_order_id: v1_id.clone(),
                v2_venue_order_id: v2_id.clone(),
                escalate: QuarantineReason::DoubleLiveReplace,
            },
            ObservedOrderState::Terminal { .. } => {
                if input.v1_sync_terminal_deadline_exceeded {
                    if input.v1_partial_fill_breaks_v2 {
                        ReconcileDecision::QuarantineSlotAndPairAndCancelV2 {
                            v2_venue_order_id: v2_id.clone(),
                            cancel_v2_immediately: true,
                            escalate: QuarantineReason::OrderSlotQuarantined {
                                detail_code: "replace_v1_sync_terminal_deadline",
                            },
                        }
                    } else {
                        ReconcileDecision::QuarantineSlotAndPair {
                            escalate: QuarantineReason::OrderSlotQuarantined {
                                detail_code: "replace_v1_sync_terminal_deadline",
                            },
                        }
                    }
                } else {
                    ReconcileDecision::AdoptV2LiveWithV1SyncFreeze {
                        v2_venue_order_id: v2_id.clone(),
                        cancel_v2_immediately: input.v1_partial_fill_breaks_v2,
                        freeze_both_sides: true,
                    }
                }
            }
            ObservedOrderState::Absent => {
                if timed_out {
                    ReconcileDecision::QuarantineSlotAndPair {
                        escalate: QuarantineReason::OrderSlotQuarantined {
                            detail_code: "replace_v1_unverifiable_timeout",
                        },
                    }
                } else {
                    ReconcileDecision::ContinueScanning
                }
            }
        };
    }

    // Ligne (2) : C_new Terminal (Filled/Canceled/ExpiredUnknown ou filled_size > 0).
    if is_row2_terminal(c_new)
        && let ObservedOrderState::Terminal {
            venue_order_id: v2_id,
            status,
            filled_size,
        } = c_new
    {
        return match v1 {
            ObservedOrderState::Live {
                venue_order_id: v1_id,
            } => ReconcileDecision::CancelV1AndQuarantine {
                v1_venue_order_id: v1_id.clone(),
                escalate: QuarantineReason::OrderSlotQuarantined {
                    detail_code: "replace_cnew_terminal_v1_live",
                },
            },
            ObservedOrderState::Terminal { .. } => ReconcileDecision::AdoptV2TerminalWithSync {
                v2_venue_order_id: v2_id.clone(),
                status: *status,
                filled_size: *filled_size,
            },
            ObservedOrderState::Absent => {
                if timed_out {
                    ReconcileDecision::QuarantineSlotAndPair {
                        escalate: QuarantineReason::OrderSlotQuarantined {
                            detail_code: "replace_cnew_terminal_v1_unverifiable",
                        },
                    }
                } else {
                    ReconcileDecision::ContinueScanning
                }
            }
        };
    }

    // C_new == Terminal(Rejected, filled_size == None) -> routé vers ligne (5) (escalade immédiate).
    if is_rejected_missing_filled_size(c_new) {
        return ReconcileDecision::QuarantineSlotAndPair {
            escalate: QuarantineReason::OrderSlotQuarantined {
                detail_code: "replace_rejected_missing_filled_size",
            },
        };
    }

    let c_new_rejected_zero = is_rejected_zero_confirmed(c_new);
    let c_new_absent = matches!(c_new, ObservedOrderState::Absent);

    // Ligne (3) : V1 encore Live.
    if matches!(v1, ObservedOrderState::Live { .. }) {
        if input.sync_reject_v1_proof == Some(V1SyncRejectProof::StillLive) {
            return ReconcileDecision::RestoreV1Live {
                relaunch_cancel: false,
            };
        }
        if c_new_rejected_zero && !input.pagination_truncated {
            return ReconcileDecision::RestoreV1Live {
                relaunch_cancel: false,
            };
        }
        if c_new_absent && !input.pagination_truncated && timed_out {
            return ReconcileDecision::RestoreV1Live {
                relaunch_cancel: false,
            };
        }
        if input.pagination_truncated && timed_out {
            return ReconcileDecision::QuarantineSlotAndPair {
                escalate: QuarantineReason::OrderSlotQuarantined {
                    detail_code: "replace_row3_truncated_timeout",
                },
            };
        }
        return ReconcileDecision::ContinueScanning;
    }

    // Ligne (4) : V1 trouvé Terminal.
    if let ObservedOrderState::Terminal {
        status,
        filled_size,
        ..
    } = v1
    {
        if matches!(
            input.sync_reject_v1_proof,
            Some(V1SyncRejectProof::Terminal { .. })
        ) || (c_new_rejected_zero && !input.pagination_truncated)
            || (c_new_absent && !input.pagination_truncated && timed_out)
        {
            return ReconcileDecision::AdoptV1Terminal {
                status: *status,
                filled_size: *filled_size,
                sync_private_trades: !(*status == TerminalStatus::Rejected
                    && *filled_size == Some(FixedDecimal::ZERO)),
            };
        }
        if input.pagination_truncated && timed_out {
            return ReconcileDecision::QuarantineSlotAndPair {
                escalate: QuarantineReason::OrderSlotQuarantined {
                    detail_code: "replace_row4_truncated_timeout",
                },
            };
        }
        return ReconcileDecision::ContinueScanning;
    }

    // Ligne (5) : V1 absent ET (C_new absent OU Rejected(filled_size == 0) confirmé).
    if timed_out {
        return ReconcileDecision::QuarantineSlotAndPair {
            escalate: QuarantineReason::OrderSlotQuarantined {
                detail_code: if input.pagination_truncated {
                    "replace_row5_truncated_timeout"
                } else {
                    "replace_row5_absent_timeout"
                },
            },
        };
    }
    ReconcileDecision::ContinueScanning
}

/// Vérifie pour la ligne `(1)` de `REQ-EXE-005` si un fill partiel de `V1` impose
/// l'annulation protectrice immédiate de `V2` déjà `Live`.
#[allow(clippy::too_many_arguments)]
pub fn check_v1_partial_fill_breaks_v2(
    side: ExecOrderSide,
    v2_remaining: FixedDecimal,
    v2_price: FixedDecimal,
    inv_base_signed: SignedDecimal,
    available_base: FixedDecimal,
    available_quote: FixedDecimal,
    projected_pair_quote: FixedDecimal,
    projected_gross_quote: FixedDecimal,
    reduce_only_blocks_buy: bool,
    cfg: &EngineConfig,
) -> bool {
    match side {
        ExecOrderSide::Sell => {
            let max_inv = if inv_base_signed.is_positive() {
                inv_base_signed.magnitude()
            } else {
                FixedDecimal::ZERO
            };
            v2_remaining > max_inv || v2_remaining > available_base
        }
        ExecOrderSide::Buy => {
            let req_quote_ok = v2_remaining
                .cmp_mul(v2_price, available_quote)
                .is_ok_and(std::cmp::Ordering::is_le);
            reduce_only_blocks_buy
                || !req_quote_ok
                || projected_pair_quote > cfg.max_abs_inventory_quote
                || projected_gross_quote > cfg.max_gross_exposure_quote
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(s: &str) -> FixedDecimal {
        FixedDecimal::parse(s).unwrap()
    }

    #[test]
    fn mutator_error_dispatch_priority_insufficient_funds_and_404_sticky() {
        let mut ctr = RejectCounter::default();

        // 400 avec is_insufficient_funds() ne DOIT PAS incrémenter consecutive_rejects
        let d1 = classify_mutator_error(
            MutatorOp::Place,
            MutatorErrorClass::OrderRejected {
                http_status: 400,
                is_insufficient_funds: true,
            },
            &mut ctr,
            3,
        );
        assert_eq!(
            d1,
            MutatorErrorDecision::ReturnToIdleNoGrace {
                pause_insufficient_funds: true,
                escalate_pair_role: None
            }
        );
        assert_eq!(ctr.consecutive_rejects, 0);
        assert!(ctr.paused_for_insufficient_funds);

        // 3 rejets 422 non-insufficient_funds -> escalade ConsecutiveRejects
        for expected in 1..=3 {
            let d = classify_mutator_error(
                MutatorOp::Place,
                MutatorErrorClass::OrderRejected {
                    http_status: 422,
                    is_insufficient_funds: false,
                },
                &mut ctr,
                3,
            );
            assert_eq!(ctr.consecutive_rejects, expected);
            if expected == 3 {
                assert_eq!(
                    d,
                    MutatorErrorDecision::ReturnToIdleNoGrace {
                        pause_insufficient_funds: false,
                        escalate_pair_role: Some(QuarantineReason::ConsecutiveRejects)
                    }
                );
            }
        }
        ctr.reset_consecutive_rejects();
        assert_eq!(ctr.consecutive_rejects, 0);

        // 404 place_order -> sticky PlaceOrderNotFound
        assert_eq!(
            classify_mutator_error(
                MutatorOp::Place,
                MutatorErrorClass::OrderRejected {
                    http_status: 404,
                    is_insufficient_funds: false
                },
                &mut ctr,
                3
            ),
            MutatorErrorDecision::QuarantineSticky {
                reason: QuarantineReason::PlaceOrderNotFound
            }
        );

        // Transient non-is_connect() -> EnterAmbiguous (jamais retry aveugle)
        assert_eq!(
            classify_mutator_error(
                MutatorOp::Place,
                MutatorErrorClass::TransientOther,
                &mut ctr,
                3
            ),
            MutatorErrorDecision::EnterAmbiguous {
                escalate_pair_role: None
            }
        );
    }

    #[test]
    fn pending_replace_matrix_rows_1_to_5_and_truncated_pagination() {
        // Ligne (1) double-live V1 + V2
        let r1_double = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Live {
                venue_order_id: "v1".to_string(),
            }),
            c_new_obs: ObservedOrderState::Live {
                venue_order_id: "v2".to_string(),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 500,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert!(matches!(
            r1_double,
            ReconcileDecision::DoubleLiveCancelBothAndQuarantine {
                escalate: QuarantineReason::DoubleLiveReplace,
                ..
            }
        ));

        // Ligne (1) V1 fermé + C_new Live avec fill partiel cassant V2 -> gel + annulation protectrice V2
        let r1_freeze = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Terminal {
                venue_order_id: "v1".to_string(),
                status: TerminalStatus::Filled,
                filled_size: Some(dec("0.01")),
            }),
            c_new_obs: ObservedOrderState::Live {
                venue_order_id: "v2".to_string(),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 500,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: true,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert_eq!(
            r1_freeze,
            ReconcileDecision::AdoptV2LiveWithV1SyncFreeze {
                v2_venue_order_id: "v2".to_string(),
                cancel_v2_immediately: true,
                freeze_both_sides: true
            }
        );

        // Ligne (2) C_new terminal avec V1 Live -> cancel V1 + quarantaine
        let r2 = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Live {
                venue_order_id: "v1".to_string(),
            }),
            c_new_obs: ObservedOrderState::Terminal {
                venue_order_id: "v2".to_string(),
                status: TerminalStatus::Filled,
                filled_size: Some(dec("0.01")),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 500,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert!(matches!(
            r2,
            ReconcileDecision::CancelV1AndQuarantine { .. }
        ));

        // Ligne (3) pagination tronquée à échéance -> interdit de restaurer/conclure absent
        let r3_trunc = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Live {
                venue_order_id: "v1".to_string(),
            }),
            c_new_obs: ObservedOrderState::Absent,
            sync_reject_v1_proof: None,
            pagination_truncated: true,
            elapsed_ms: 15_000,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert!(matches!(
            r3_trunc,
            ReconcileDecision::QuarantineSlotAndPair { .. }
        ));

        // Ligne (4) V1 Terminal + C_new Rejected(0) -> AdoptV1Terminal
        let r4 = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Terminal {
                venue_order_id: "v1".to_string(),
                status: TerminalStatus::Canceled,
                filled_size: Some(FixedDecimal::ZERO),
            }),
            c_new_obs: ObservedOrderState::Terminal {
                venue_order_id: "v2".to_string(),
                status: TerminalStatus::Rejected,
                filled_size: Some(FixedDecimal::ZERO),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 500,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert_eq!(
            r4,
            ReconcileDecision::AdoptV1Terminal {
                status: TerminalStatus::Canceled,
                filled_size: Some(FixedDecimal::ZERO),
                sync_private_trades: true
            }
        );

        // Ligne (5) Rejected(filled_size == None) -> quarantaine immédiate
        let r5_none = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Live {
                venue_order_id: "v1".to_string(),
            }),
            c_new_obs: ObservedOrderState::Terminal {
                venue_order_id: "v2".to_string(),
                status: TerminalStatus::Rejected,
                filled_size: None,
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 100,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert!(matches!(
            r5_none,
            ReconcileDecision::QuarantineSlotAndPair { .. }
        ));
    }

    #[test]
    fn row1_deadline_preserves_cancel_v2_and_all_remaining_matrix_branches() {
        use crate::order_sm::OrderVersion;

        // Ligne (1) : v1_sync_terminal_deadline_exceeded == true && v1_partial_fill_breaks_v2 == true
        // -> quarantaine slot+paire ET cancel_v2_immediately == true !
        let r1_dl_break = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Terminal {
                venue_order_id: "v1".to_string(),
                status: TerminalStatus::Filled,
                filled_size: Some(dec("0.01")),
            }),
            c_new_obs: ObservedOrderState::Live {
                venue_order_id: "v2".to_string(),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 15_000,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: true,
            v1_sync_terminal_deadline_exceeded: true,
        });
        assert_eq!(
            r1_dl_break,
            ReconcileDecision::QuarantineSlotAndPairAndCancelV2 {
                v2_venue_order_id: "v2".to_string(),
                cancel_v2_immediately: true,
                escalate: QuarantineReason::OrderSlotQuarantined {
                    detail_code: "replace_v1_sync_terminal_deadline",
                },
            }
        );

        // Ligne (1) : v1_sync_terminal_deadline_exceeded == true && v1_partial_fill_breaks_v2 == false
        let r1_dl_ok = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Terminal {
                venue_order_id: "v1".to_string(),
                status: TerminalStatus::Filled,
                filled_size: Some(dec("0.001")),
            }),
            c_new_obs: ObservedOrderState::Live {
                venue_order_id: "v2".to_string(),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 15_000,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: true,
        });
        assert_eq!(
            r1_dl_ok,
            ReconcileDecision::QuarantineSlotAndPair {
                escalate: QuarantineReason::OrderSlotQuarantined {
                    detail_code: "replace_v1_sync_terminal_deadline",
                },
            }
        );

        // Ligne (1) : V1 Absent avant échéance vs à échéance
        let r1_abs_wait = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Absent),
            c_new_obs: ObservedOrderState::Live {
                venue_order_id: "v2".to_string(),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 14_999,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert_eq!(r1_abs_wait, ReconcileDecision::ContinueScanning);
        let r1_abs_to = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Absent),
            c_new_obs: ObservedOrderState::Live {
                venue_order_id: "v2".to_string(),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 15_000,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert!(matches!(
            r1_abs_to,
            ReconcileDecision::QuarantineSlotAndPair { .. }
        ));

        // Ligne (2) : V1 Terminal -> AdoptV2TerminalWithSync ; V1 Absent -> wait/quarantine ; Rejected(filled > 0)
        let r2_v1_term = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Terminal {
                venue_order_id: "v1".to_string(),
                status: TerminalStatus::Canceled,
                filled_size: Some(FixedDecimal::ZERO),
            }),
            c_new_obs: ObservedOrderState::Terminal {
                venue_order_id: "v2".to_string(),
                status: TerminalStatus::Rejected,
                filled_size: Some(dec("0.005")),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 500,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert_eq!(
            r2_v1_term,
            ReconcileDecision::AdoptV2TerminalWithSync {
                v2_venue_order_id: "v2".to_string(),
                status: TerminalStatus::Rejected,
                filled_size: Some(dec("0.005")),
            }
        );
        let r2_v1_abs_wait = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Absent),
            c_new_obs: ObservedOrderState::Terminal {
                venue_order_id: "v2".to_string(),
                status: TerminalStatus::Filled,
                filled_size: Some(dec("0.01")),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 1_000,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert_eq!(r2_v1_abs_wait, ReconcileDecision::ContinueScanning);
        let r2_v1_abs_to = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Absent),
            c_new_obs: ObservedOrderState::Terminal {
                venue_order_id: "v2".to_string(),
                status: TerminalStatus::Filled,
                filled_size: Some(dec("0.01")),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 15_000,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert!(matches!(
            r2_v1_abs_to,
            ReconcileDecision::QuarantineSlotAndPair { .. }
        ));

        // Ligne (3) : RestoreV1Live (sync_reject_v1_proof, Rejected(0), Absent à échéance)
        let r3_sync = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Live {
                venue_order_id: "v1".to_string(),
            }),
            c_new_obs: ObservedOrderState::Absent,
            sync_reject_v1_proof: Some(V1SyncRejectProof::StillLive),
            pagination_truncated: false,
            elapsed_ms: 100,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert_eq!(
            r3_sync,
            ReconcileDecision::RestoreV1Live {
                relaunch_cancel: false
            }
        );
        let r3_rej0 = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Live {
                venue_order_id: "v1".to_string(),
            }),
            c_new_obs: ObservedOrderState::Terminal {
                venue_order_id: "v2".to_string(),
                status: TerminalStatus::Rejected,
                filled_size: Some(FixedDecimal::ZERO),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 100,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert_eq!(
            r3_rej0,
            ReconcileDecision::RestoreV1Live {
                relaunch_cancel: false
            }
        );

        // Ligne (5) : Rejected(0) avec V1 Absent avant échéance (ContinueScanning) vs à échéance
        let r5_rej0_wait = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Absent),
            c_new_obs: ObservedOrderState::Terminal {
                venue_order_id: "v2".to_string(),
                status: TerminalStatus::Rejected,
                filled_size: Some(FixedDecimal::ZERO),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 5_000,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert_eq!(r5_rej0_wait, ReconcileDecision::ContinueScanning);
        let r5_rej0_to = evaluate_reconcile_matrix(&ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Absent),
            c_new_obs: ObservedOrderState::Terminal {
                venue_order_id: "v2".to_string(),
                status: TerminalStatus::Rejected,
                filled_size: Some(FixedDecimal::ZERO),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: false,
            elapsed_ms: 15_000,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        });
        assert!(matches!(
            r5_rej0_to,
            ReconcileDecision::QuarantineSlotAndPair { .. }
        ));

        // Branches PendingPlace
        assert_eq!(
            evaluate_reconcile_matrix(&ReconcileScanInput {
                is_replace: false,
                is_cancel: false,
                v1_obs: None,
                c_new_obs: ObservedOrderState::Live {
                    venue_order_id: "vp".to_string()
                },
                sync_reject_v1_proof: None,
                pagination_truncated: false,
                elapsed_ms: 100,
                reconcile_timeout_ms: 15_000,
                v1_partial_fill_breaks_v2: false,
                v1_sync_terminal_deadline_exceeded: false,
            }),
            ReconcileDecision::AdoptNewLive {
                venue_order_id: "vp".to_string()
            }
        );
        assert_eq!(
            evaluate_reconcile_matrix(&ReconcileScanInput {
                is_replace: false,
                is_cancel: false,
                v1_obs: None,
                c_new_obs: ObservedOrderState::Terminal {
                    venue_order_id: "vp".to_string(),
                    status: TerminalStatus::Rejected,
                    filled_size: Some(FixedDecimal::ZERO),
                },
                sync_reject_v1_proof: None,
                pagination_truncated: false,
                elapsed_ms: 100,
                reconcile_timeout_ms: 15_000,
                v1_partial_fill_breaks_v2: false,
                v1_sync_terminal_deadline_exceeded: false,
            }),
            ReconcileDecision::AdoptNewTerminal {
                venue_order_id: "vp".to_string(),
                status: TerminalStatus::Rejected,
                filled_size: Some(FixedDecimal::ZERO),
                sync_private_trades: false,
            }
        );
        assert_eq!(
            evaluate_reconcile_matrix(&ReconcileScanInput {
                is_replace: false,
                is_cancel: false,
                v1_obs: None,
                c_new_obs: ObservedOrderState::Absent,
                sync_reject_v1_proof: None,
                pagination_truncated: true,
                elapsed_ms: 15_000,
                reconcile_timeout_ms: 15_000,
                v1_partial_fill_breaks_v2: false,
                v1_sync_terminal_deadline_exceeded: false,
            }),
            ReconcileDecision::QuarantineSlotAndPair {
                escalate: QuarantineReason::OrderSlotQuarantined {
                    detail_code: "reconcile_place_truncated"
                }
            }
        );

        // Branches PendingCancel
        assert_eq!(
            evaluate_reconcile_matrix(&ReconcileScanInput {
                is_replace: false,
                is_cancel: true,
                v1_obs: Some(ObservedOrderState::Live {
                    venue_order_id: "vc".to_string()
                }),
                c_new_obs: ObservedOrderState::Absent,
                sync_reject_v1_proof: None,
                pagination_truncated: false,
                elapsed_ms: 100,
                reconcile_timeout_ms: 15_000,
                v1_partial_fill_breaks_v2: false,
                v1_sync_terminal_deadline_exceeded: false,
            }),
            ReconcileDecision::RestoreV1Live {
                relaunch_cancel: true
            }
        );
        assert_eq!(
            evaluate_reconcile_matrix(&ReconcileScanInput {
                is_replace: false,
                is_cancel: true,
                v1_obs: Some(ObservedOrderState::Terminal {
                    venue_order_id: "vc".to_string(),
                    status: TerminalStatus::Filled,
                    filled_size: Some(dec("0.01")),
                }),
                c_new_obs: ObservedOrderState::Absent,
                sync_reject_v1_proof: None,
                pagination_truncated: false,
                elapsed_ms: 100,
                reconcile_timeout_ms: 15_000,
                v1_partial_fill_breaks_v2: false,
                v1_sync_terminal_deadline_exceeded: false,
            }),
            ReconcileDecision::AdoptV1Terminal {
                status: TerminalStatus::Filled,
                filled_size: Some(dec("0.01")),
                sync_private_trades: true,
            }
        );
        assert_eq!(
            evaluate_reconcile_matrix(&ReconcileScanInput {
                is_replace: false,
                is_cancel: true,
                v1_obs: Some(ObservedOrderState::Absent),
                c_new_obs: ObservedOrderState::Absent,
                sync_reject_v1_proof: None,
                pagination_truncated: false,
                elapsed_ms: 15_000,
                reconcile_timeout_ms: 15_000,
                v1_partial_fill_breaks_v2: false,
                v1_sync_terminal_deadline_exceeded: false,
            }),
            ReconcileDecision::QuarantineSlotAndPair {
                escalate: QuarantineReason::OrderSlotQuarantined {
                    detail_code: "reconcile_cancel_absent_timeout"
                }
            }
        );

        // check_v1_partial_fill_breaks_v2 (dont overflow cmp_mul Buy)
        let cfg = EngineConfig::default();
        assert!(check_v1_partial_fill_breaks_v2(
            ExecOrderSide::Sell,
            dec("0.02"),
            dec("100"),
            SignedDecimal::parse("0.01").unwrap(),
            dec("0.05"),
            dec("10"),
            dec("1"),
            dec("1"),
            false,
            &cfg
        ));
        assert!(!check_v1_partial_fill_breaks_v2(
            ExecOrderSide::Sell,
            dec("0.01"),
            dec("100"),
            SignedDecimal::parse("0.02").unwrap(),
            dec("0.02"),
            dec("10"),
            dec("1"),
            dec("1"),
            false,
            &cfg
        ));
        let huge = FixedDecimal::from_parts(u128::MAX, 0).unwrap();
        let tiny = FixedDecimal::from_parts(1, 28).unwrap();
        // Overflow cmp_mul côté Buy -> fail-closed true
        assert!(check_v1_partial_fill_breaks_v2(
            ExecOrderSide::Buy,
            tiny,
            tiny,
            SignedDecimal::ZERO,
            dec("0"),
            huge,
            dec("1"),
            dec("1"),
            false,
            &cfg
        ));
        assert!(check_v1_partial_fill_breaks_v2(
            ExecOrderSide::Buy,
            dec("0.01"),
            dec("100"),
            SignedDecimal::ZERO,
            dec("0"),
            dec("10"),
            dec("1"),
            dec("1"),
            true,
            &cfg
        ));
        assert!(!check_v1_partial_fill_breaks_v2(
            ExecOrderSide::Buy,
            dec("0.01"),
            dec("100"),
            SignedDecimal::ZERO,
            dec("0"),
            dec("10"),
            dec("5"),
            dec("10"),
            false,
            &cfg
        ));

        // compute_reconcile_query_window
        let mk_ver = |sent_ts_ms: u64| OrderVersion {
            client_order_id: "c".to_string(),
            venue_order_id: None,
            parent_client_order_id: None,
            local_order_seq: 1,
            side: ExecOrderSide::Buy,
            price: dec("100"),
            original_qty: dec("0.01"),
            remaining_qty: dec("0.01"),
            filled_qty_confirmed: None,
            accounted_fills: FixedDecimal::ZERO,
            sent_mono_us: 1_000,
            sent_ts_ms,
            t_ack_mono_us: None,
            fee_quote_reserved: FixedDecimal::ZERO,
        };
        assert_eq!(
            compute_reconcile_query_window(
                &AmbiguousOrigin::Place { v: mk_ver(50_000) },
                100_000,
                120_000,
                10_000
            ),
            (90_000, 120_000)
        );
        assert_eq!(
            compute_reconcile_query_window(
                &AmbiguousOrigin::Cancel { v: mk_ver(80_000) },
                100_000,
                120_000,
                10_000
            ),
            (70_000, 120_000)
        );
        assert_eq!(
            compute_reconcile_query_window(
                &AmbiguousOrigin::Replace {
                    v1: mk_ver(75_000),
                    v2: Box::new(mk_ver(99_000)),
                },
                100_000,
                50_000,
                10_000
            ),
            (65_000, 65_000)
        );
    }

    #[test]
    fn row3_rejected_zero_truncated_pagination_quarantines_at_timeout() {
        let base_input = |elapsed_ms: u64| ReconcileScanInput {
            is_replace: true,
            is_cancel: false,
            v1_obs: Some(ObservedOrderState::Live {
                venue_order_id: "v1".to_string(),
            }),
            c_new_obs: ObservedOrderState::Terminal {
                venue_order_id: "v2".to_string(),
                status: TerminalStatus::Rejected,
                filled_size: Some(FixedDecimal::ZERO),
            },
            sync_reject_v1_proof: None,
            pagination_truncated: true,
            elapsed_ms,
            reconcile_timeout_ms: 15_000,
            v1_partial_fill_breaks_v2: false,
            v1_sync_terminal_deadline_exceeded: false,
        };

        assert_eq!(
            evaluate_reconcile_matrix(&base_input(14_999)),
            ReconcileDecision::ContinueScanning
        );
        assert_eq!(
            evaluate_reconcile_matrix(&base_input(15_000)),
            ReconcileDecision::QuarantineSlotAndPair {
                escalate: QuarantineReason::OrderSlotQuarantined {
                    detail_code: "replace_row3_truncated_timeout",
                },
            }
        );
        assert_eq!(
            evaluate_reconcile_matrix(&base_input(20_000)),
            ReconcileDecision::QuarantineSlotAndPair {
                escalate: QuarantineReason::OrderSlotQuarantined {
                    detail_code: "replace_row3_truncated_timeout",
                },
            }
        );
    }
}
