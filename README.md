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

## Operator and tenant reads (KEL-261)

The tenant bank and withdrawal routes require billing:withdraw and mask
account numbers. Voucher reads require voucher:read. The platform queue
checks the live assignment and factor version through Identity on each call.
Set INTERNAL_SERVICE_CREDENTIAL for the two diagnostics GETs under
/internal/billing. Empty credentials disable access. The two internal POST
contracts are measured against Go in the Gateway fixture, with implementation
owned by the invoice work.

## Internal invoice profile (KEL-260)

Set `BILLING_INVOICE_ENABLED=true` and `INTERNAL_SERVICE_CREDENTIAL` to
enable the four internal POST contracts and writable PostgreSQL sessions.
The default profile remains read-only. Configure `DUITKU_API_BASE_URL`,
`DUITKU_API_KEY`, `DUITKU_MERCHANT_CODE` and the optional Resend transport
for the local simulator. The provider call runs after the enrollment claim
commits. A retry uses the stored order, amount and payment method. The
profile starts no background workers.

## Finance mutations (KEL-266)

The writable invoice profile also enables voucher and bank account changes,
withdrawal holds, cancellation, platform decisions and manual refunds.
`WITHDRAWAL_MINIMUM_AMOUNT` defaults to 50000 for missing or nonpositive
values. Wallet and ledger updates share one transaction. A refund records
pending cleanup for the existing Go worker. Use the Gateway Rust fixture in
`ops/local/platform-finance` with a disposable migrated database.
