#![forbid(unsafe_code)]

//! Utilitaires transverses partagés (`redact`, `disk`, `pairs_parser`, `time`) sans dépendance vers `observer`.

pub mod disk;
pub mod pairs_parser;
pub mod redact;
pub mod time;
