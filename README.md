# KelolaKelas Billing in Rust

Rust workspace for the local Billing rewrite. The Go service defines the existing behavior and persisted contracts.

- [Go baseline](https://github.com/kelolakelas/kelolakelas-billing-service)
- [System documentation](https://github.com/kelolakelas/kelolakelas-docs)

The initial crate establishes the toolchain and required CI gate. The migration project tracks implementation and local parity.

Run the repository checks with the pinned toolchain:

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-features
cargo build --locked --all-features
```

## Billing reads (KEL-256)

Run `cargo run --locked --bin billing-server` with JWT_SECRET, the migrated
Go database (DATABASE_URL or DB_*), and the Go Identity permission service
(IDENTITY_GRPC_HOST, default localhost:50051). The binary opens read-only
PostgreSQL sessions and serves six GET routes on PORT (default 8082).
Parents can read their own transactions. Tenant reads require billing:read
with a verified role, tenant and membership. The fixture and differential
runner live in Gateway Rust under ops/local/finance.
