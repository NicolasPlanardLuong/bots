//! Erreurs typées de validation et d'arithmétique exacte du domaine (`REQ-DOM-003`, `REQ-DOM-005`, `REQ-DOM-006`, `REQ-DOM-008`, `REQ-DOM-010`).

use std::fmt;

/// Erreur métier ou arithmétique retournée par les primitives de `domain`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DomainError {
    /// Chaîne décimale vide.
    EmptyDecimal,
    /// Format décimal invalide (espaces, signes, point initial/final, notation scientifique, etc.).
    InvalidDecimalFormat,
    /// Valeur nulle interdite lorsque la positivité stricte est requise.
    ZeroNotAllowed,
    /// Échelle décimale supérieure à `MAX_DECIMAL_SCALE` (28) après normalisation.
    ScaleOverflow,
    /// Dépassement de capacité `u128` ou `U256`.
    Overflow,
    /// Soustraction donnant un résultat négatif (`lhs < rhs`).
    Underflow,
    /// Division ou quantification par zéro.
    DivisionByZero,
    /// Chaîne de paire invalide (format attendu `BASE-QUOTE` ou `BASE/QUOTE`).
    InvalidTradingPair,
    /// Règles de paire incohérentes (ex. pas nul).
    InvalidPairRules(&'static str),
    /// Paire inactive pour la soumission/validation d'ordre.
    InactivePair,
    /// Prix non aligné sur `price_step`.
    UnalignedPrice,
    /// Taille non alignée sur `base_step`.
    UnalignedSize,
    /// Taille de base inférieure à `min_order_size`.
    BelowMinOrderSize,
    /// Montant notionnel inférieur à `min_order_size_quote`.
    BelowMinNotional,
}

impl fmt::Display for DomainError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyDecimal => f.write_str("empty decimal string"),
            Self::InvalidDecimalFormat => f.write_str("invalid decimal string format"),
            Self::ZeroNotAllowed => f.write_str("zero value is not allowed"),
            Self::ScaleOverflow => f.write_str("decimal scale exceeds maximum (28)"),
            Self::Overflow => f.write_str("decimal arithmetic overflow"),
            Self::Underflow => f.write_str("decimal subtraction underflow"),
            Self::DivisionByZero => f.write_str("division or quantization by zero"),
            Self::InvalidTradingPair => f.write_str("invalid trading pair format"),
            Self::InvalidPairRules(msg) => write!(f, "invalid pair rules: {msg}"),
            Self::InactivePair => f.write_str("trading pair is not active"),
            Self::UnalignedPrice => f.write_str("price is not aligned to price_step"),
            Self::UnalignedSize => f.write_str("base size is not aligned to base_step"),
            Self::BelowMinOrderSize => f.write_str("base size is below min_order_size"),
            Self::BelowMinNotional => f.write_str("order notional is below min_order_size_quote"),
        }
    }
}

impl std::error::Error for DomainError {}
