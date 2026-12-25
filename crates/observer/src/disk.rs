//! Ré-export compatible de `support::disk` (`REQ-OBS-011`, `REQ-TEL-006`, `REQ-OPS-001`).

pub use support::disk::*;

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
        let dir = std::env::temp_dir().join(format!("observer_disk_test_{}", std::process::id()));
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
