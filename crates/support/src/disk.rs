//! Garde d'espace disque libre via `create_dir_all` et `df -Pk` en pur `std` (`REQ-OBS-011`, `REQ-OPS-001`, `REQ-TEL-006`).

use std::fmt;
use std::path::Path;
use std::process::Command;

/// Erreurs du contrôle d'espace disque libre au démarrage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiskCheckError {
    CreateDirFailed(String),
    DfCommandFailed(String),
    DfOutputUnparseable(String),
    InsufficientSpace {
        available_mib: u64,
        required_mib: u64,
    },
}

impl fmt::Display for DiskCheckError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CreateDirFailed(msg) => write!(f, "failed to create output directory: {msg}"),
            Self::DfCommandFailed(msg) => write!(f, "df -Pk execution failed: {msg}"),
            Self::DfOutputUnparseable(msg) => write!(f, "failed to parse df -Pk output: {msg}"),
            Self::InsufficientSpace {
                available_mib,
                required_mib,
            } => write!(
                f,
                "insufficient free disk space: {available_mib} MiB available < {required_mib} MiB required"
            ),
        }
    }
}

impl std::error::Error for DiskCheckError {}

/// Crée `out_dir` si absent et vérifie que l'espace disponible est `>= min_free_mib` via `df -Pk` (`REQ-OBS-011`, `REQ-TEL-006`).
pub fn ensure_out_dir_and_check_free_space(
    out_dir: &Path,
    min_free_mib: u64,
) -> Result<u64, DiskCheckError> {
    std::fs::create_dir_all(out_dir).map_err(|e| DiskCheckError::CreateDirFailed(e.to_string()))?;

    let output = Command::new("df")
        .args(["-Pk"])
        .arg(out_dir)
        .output()
        .map_err(|e| DiskCheckError::DfCommandFailed(e.to_string()))?;

    if !output.status.success() {
        return Err(DiskCheckError::DfCommandFailed(format!(
            "exit status {}",
            output.status
        )));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let available_mib = parse_df_pk_available_mib(&stdout)?;
    if available_mib < min_free_mib {
        return Err(DiskCheckError::InsufficientSpace {
            available_mib,
            required_mib: min_free_mib,
        });
    }

    Ok(available_mib)
}

/// Extrait la 4e colonne (`Available`, en blocs de 1024 octets) de `df -Pk` et la convertit en MiB.
pub fn parse_df_pk_available_mib(stdout: &str) -> Result<u64, DiskCheckError> {
    let lines: Vec<&str> = stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();

    if lines.len() < 2 {
        return Err(DiskCheckError::DfOutputUnparseable(
            "expected header and data row".to_string(),
        ));
    }

    let data_line = lines
        .last()
        .ok_or_else(|| DiskCheckError::DfOutputUnparseable("missing data row".to_string()))?;
    let cols: Vec<&str> = data_line.split_whitespace().collect();
    if cols.len() < 6 {
        return Err(DiskCheckError::DfOutputUnparseable(
            "expected at least 6 POSIX df columns".to_string(),
        ));
    }

    let avail_kib_str = cols
        .get(3)
        .ok_or_else(|| DiskCheckError::DfOutputUnparseable("missing 4th column".to_string()))?;
    let avail_kib = avail_kib_str.parse::<u64>().map_err(|_| {
        DiskCheckError::DfOutputUnparseable("non-numeric available KiB".to_string())
    })?;

    Ok(avail_kib / 1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_posix_df_pk_available_kib_to_mib() {
        let sample = "\
Filesystem     1024-blocks      Used Available Capacity Mounted on
/dev/nvme0n1p2   487654321  12345678  475308643       3% /srv/titan/repos
";
        let mib = parse_df_pk_available_mib(sample).unwrap();
        assert_eq!(mib, 475_308_643 / 1024);

        let wrapped_mount = "\
Filesystem     1024-blocks      Used Available Capacity Mounted on
nfs-server:/srv/titan/repos   10485760  2097152   8388608      20% /mnt/my mount
";
        assert_eq!(parse_df_pk_available_mib(wrapped_mount).unwrap(), 8192);
    }

    #[test]
    fn rejects_malformed_df_output() {
        assert!(parse_df_pk_available_mib("").is_err());
        assert!(
            parse_df_pk_available_mib(
                "Filesystem 1024-blocks Used Available Capacity Mounted on\n"
            )
            .is_err()
        );
        assert!(parse_df_pk_available_mib("header\n/dev/sda1 100 50 not_a_num 50% /\n").is_err());
        assert!(parse_df_pk_available_mib("header\n/dev/sda1 100 50\n").is_err());
    }

    #[test]
    fn ensure_out_dir_checks_current_temp_space() {
        let dir = std::env::temp_dir().join(format!("support_disk_test_{}", std::process::id()));
        let ok = ensure_out_dir_and_check_free_space(&dir, 1);
        assert!(ok.is_ok());

        let too_high = ensure_out_dir_and_check_free_space(&dir, u64::MAX);
        assert!(matches!(
            too_high,
            Err(DiskCheckError::InsufficientSpace { .. })
        ));
        let _ = std::fs::remove_dir(&dir);
    }
}
