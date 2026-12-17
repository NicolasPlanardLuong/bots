#![forbid(unsafe_code)]

//! Crate `diagnostics` — Analyseur streaming offline des sessions NDJSON vers Markdown & JSON (`REQ-DIA-001`..`012`, `REQ-OPS-001`, `REQ-OPS-002`, `REQ-OPS-004`).

pub mod cli;
pub mod clock;
pub mod ingest;
pub mod leadlag;
pub mod markout;
pub mod microstructure;
pub mod report;
pub mod stats;

use std::fmt;

use domain::SCHEMA_VERSION;

use crate::cli::DiagnosticsConfig;
use crate::clock::compute_clock_analysis;
use crate::ingest::{IngestError, ingest_session_dir};
use crate::leadlag::{LeadLagError, compute_leadlag_report};
use crate::markout::compute_markout_report;
use crate::microstructure::{MicrostructureError, compute_microstructure_analysis};
use crate::report::{DiagnosticsReport, ReportError, write_reports};
use crate::stats::compute_transport_report;

/// Erreur globale du pipeline `diagnostics`.
#[derive(Debug)]
pub enum DiagnosticsError {
    Ingest(IngestError),
    Microstructure(MicrostructureError),
    LeadLag(LeadLagError),
    Report(ReportError),
}

impl fmt::Display for DiagnosticsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ingest(e) => write!(f, "{e}"),
            Self::Microstructure(e) => write!(f, "{e}"),
            Self::LeadLag(e) => write!(f, "{e}"),
            Self::Report(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for DiagnosticsError {}

impl From<IngestError> for DiagnosticsError {
    fn from(value: IngestError) -> Self {
        Self::Ingest(value)
    }
}

impl From<MicrostructureError> for DiagnosticsError {
    fn from(value: MicrostructureError) -> Self {
        Self::Microstructure(value)
    }
}

impl From<LeadLagError> for DiagnosticsError {
    fn from(value: LeadLagError) -> Self {
        Self::LeadLag(value)
    }
}

impl From<ReportError> for DiagnosticsError {
    fn from(value: ReportError) -> Self {
        Self::Report(value)
    }
}

/// Exécute le pipeline analytique complet en mémoire sans écrire sur disque (`REQ-DIA-002`..`012`).
pub fn analyze_session(config: &DiagnosticsConfig) -> Result<DiagnosticsReport, DiagnosticsError> {
    let mut session = ingest_session_dir(&config.session_dir)?;
    let volet_1_transport = compute_transport_report(&session);
    let clock_analysis = compute_clock_analysis(&session);
    let micro = compute_microstructure_analysis(&mut session)?;
    let volet_6_markout = compute_markout_report(
        &session,
        &micro.pair_series,
        &clock_analysis,
        &volet_1_transport,
        config.seed,
    );
    let volet_8_leadlag =
        compute_leadlag_report(&session, &micro.pair_series, config.leader_symbol.as_ref())?;

    Ok(DiagnosticsReport {
        schema_version: SCHEMA_VERSION,
        volet_1_transport,
        volet_2_clock: clock_analysis.report,
        volet_3_book_structure: micro.section3_book_structure,
        volet_4_mid_dynamics: micro.section4_mid_dynamics,
        volet_5_trade_flow: micro.section5_trade_flow,
        volet_6_markout,
        volet_7_obi_predictability: micro.section7_obi,
        volet_8_leadlag,
    })
}

/// Exécute l'analyse et écrit les rapports Markdown et JSON (`REQ-DIA-001`, `REQ-DIA-012`).
pub fn run_diagnostics(config: &DiagnosticsConfig) -> Result<DiagnosticsReport, DiagnosticsError> {
    let report = analyze_session(config)?;
    write_reports(&report, &config.out_md, &config.out_json)?;
    Ok(report)
}
