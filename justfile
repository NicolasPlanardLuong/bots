set shell := ["bash", "-eo", "pipefail", "-c"]

titan_repo := "/srv/titan/repos/trading_bot"
titan_env := "source ~/.cargo/env && export CARGO_TARGET_DIR=/srv/titan/cargo-shared/target RUSTC_WRAPPER=sccache SCCACHE_DIR=/srv/titan/cargo-shared/sccache"

# List available recipes
default:
    @just --list

[private]
_titan cmd:
    @if [ "$(uname -m)" = "riscv64" ]; then \
        bash -eo pipefail -c '{{titan_env}} && cd "{{invocation_directory()}}" && {{cmd}}'; \
    else \
        ssh -o BatchMode=yes titan "bash -eo pipefail -c '{{titan_env}} && cd {{titan_repo}} && {{cmd}}'"; \
    fi

# Check Rust formatting without modifying files
fmt:
    @just _titan "cargo fmt --all -- --check"

# Format all Rust files in the workspace
fmt-fix:
    @just _titan "cargo fmt --all"

# Type-check all workspace targets on titan
check:
    @just _titan "cargo check --workspace --all-targets"

# Run Clippy with warnings denied on titan
clippy:
    @just _titan "cargo clippy --workspace --all-targets -- -D warnings"

# Run unit and integration tests via cargo-nextest (excludes #[ignore] live tests)
test:
    @just _titan "cargo nextest run --workspace"

# Check dependency licenses, bans, advisories, and sources
deny:
    @just _titan "cargo deny check"

# Check Cargo.lock against RustSec advisories
audit:
    @just _titan "cargo audit"

# Verify frozen revx-client crate and docs are unmodified
check-frozen:
    @git diff --exit-code -- crates/revx-client docs/revx-client.md

# Verify no secrets or key files are tracked by Git
check-secrets:
    @test -z "$(git ls-files -- '*.pem' '*.key' '.env' '.env.*' ':(glob)**/.env' ':(glob)**/.env.*' ':(exclude).env.example' ':(exclude,glob)**/.env.example')"

# Run standard CI gates
ci: check-secrets fmt clippy test

# Run supply-chain security gates
security: deny audit
