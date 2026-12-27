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
profile starts background jobs only with the additional worker opt-in below.

## Finance mutations (KEL-266)

The writable invoice profile also enables voucher and bank account changes,
withdrawal holds, cancellation, platform decisions and manual refunds.
`WITHDRAWAL_MINIMUM_AMOUNT` defaults to 50000 for missing or nonpositive
values. Wallet and ledger updates share one transaction. A refund records
pending cleanup for the active Billing worker. Use the Gateway Rust fixture in
`ops/local/platform-finance` with a disposable migrated database.

## Local Billing workers (KEL-268)

Use a single worker owner per fixture. Stop and drain Go before starting
Rust with both `BILLING_INVOICE_ENABLED=true` and `BILLING_WORKERS_ENABLED=true`.
The read profile rejects the worker flag. The invoice profile on its own
serves requests without starting the pollers.

Each enabled job runs at startup and then on its interval. Private invoice
mail polls every minute with a ten-minute lease and the same Resend
idempotency key as the immediate checkout path. The provider deduplicates
that key for 24 hours. Expiry runs every five minutes in batches of 200.
Recovery runs every minute, draining refunds, subscription transitions and
payment reconciliations. Processing leases expire after five minutes.
Renewals are opt-in and run daily by default. Use the existing Go
`TRANSACTION_EXPIRY_WORKER_*`, `PAYMENT_RECONCILIATION_WORKER_*` and
`SUBSCRIPTION_WORKER_*` settings to change the schedules.

The Go migrations supply the voucher accounting trigger. A renewal uses the
current platform fee and excludes checkout vouchers. A late callback can
settle an expired invoice. Refund and lifecycle calls use the internal
Academic credential. Logs report sweep counts and failures without personal
data. On SIGTERM the server stops taking work and allows up to ten seconds
for the current job to finish. Verify the process has exited before handing
ownership back. The Gateway Rust fixture in `ops/local/billing` exercises
the local switch and rollback.
