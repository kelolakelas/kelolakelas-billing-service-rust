mod common;

use common::{
    INTERNAL_CRED, INTERNAL_CRED_PREV, JWT_SECRET, JWT_SECRET_PREV, TestApp, parent_token,
    platform_token, seed_paid_transaction, seed_wallet, tenant_token,
};
use reqwest::StatusCode;
use serde_json::Value;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn health_and_ready_report_healthy() {
    let Some(app) = TestApp::start_read_only().await else {
        return;
    };

    let health: Value = app
        .client
        .get(app.url("/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "healthy");
    assert_eq!(health["service"], "billing-service");

    let ready_res = app.client.get(app.url("/ready")).send().await.unwrap();
    assert_eq!(ready_res.status(), StatusCode::OK);
    let ready: Value = ready_res.json().await.unwrap();
    assert_eq!(ready["status"], "healthy");
    assert_eq!(ready["components"]["database"], "healthy");
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn wallet_ledger_transactions_rbac_and_tenant_isolation() {
    let Some(app) = TestApp::start_read_only().await else {
        return;
    };

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    let parent_id = Uuid::new_v4();
    let student_id = Uuid::new_v4();
    let enrollment_id = Uuid::new_v4();

    let wallet_a = seed_wallet(&app.db, tenant_a, 250_000, 10_000).await;
    seed_wallet(&app.db, tenant_b, 999_000, 0).await;
    sqlx::query(
        "INSERT INTO ledger_entries(id,wallet_id,reference_id,reference_type,amount,entry_type,description)
         VALUES ($1,$2,$3,'transaction',250000,'credit','Test credit')",
    )
    .bind(Uuid::new_v4())
    .bind(wallet_a)
    .bind(Uuid::new_v4())
    .execute(&app.db)
    .await
    .unwrap();

    let tx_a = seed_paid_transaction(
        &app.db,
        tenant_a,
        parent_id,
        student_id,
        enrollment_id,
        100_000,
    )
    .await;
    let tx_b = seed_paid_transaction(
        &app.db,
        tenant_b,
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        200_000,
    )
    .await;

    // 1. Unauthenticated rejected 401.
    let unauth = app
        .client
        .get(app.url("/api/v1/billing/wallet"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Parent cannot read tenant wallet/summary/export.
    let ptok = parent_token(parent_id);
    for path in [
        "/api/v1/billing/wallet",
        "/api/v1/billing/transactions/summary",
        "/api/v1/billing/transactions/export",
    ] {
        let res = app
            .client
            .get(app.url(path))
            .bearer_auth(&ptok)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN, "{path}");
    }

    // 3. Creator (billing:read) gets tenant A wallet only; dual-key previous JWT also works.
    let tok_a = tenant_token(tenant_a, JWT_SECRET);
    let tok_a_prev = tenant_token(tenant_a, JWT_SECRET_PREV);
    for tok in [&tok_a, &tok_a_prev] {
        let res = app
            .client
            .get(app.url("/api/v1/billing/wallet"))
            .bearer_auth(tok)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body: Value = res.json().await.unwrap();
        assert_eq!(body["data"]["available_balance"], 250_000);
        assert_eq!(body["data"]["pending_balance"], 10_000);
    }

    // 4. Ledger returns tenant A entries.
    let ledger: Value = app
        .client
        .get(app.url("/api/v1/billing/ledger?page=1&page_size=10"))
        .bearer_auth(&tok_a)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ledger["data"]["pagination"]["total_items"], 1);
    assert_eq!(ledger["data"]["items"][0]["amount"], 250_000);

    // 5. Transactions list, detail, and cross-tenant isolation.
    let list: Value = app
        .client
        .get(app.url("/api/v1/billing/transactions?status=paid"))
        .bearer_auth(&tok_a)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list["data"]["pagination"]["total_items"], 1);
    assert_eq!(list["data"]["items"][0]["id"], tx_a.to_string());

    let own_detail = app
        .client
        .get(app.url(&format!("/api/v1/billing/transactions/{tx_a}")))
        .bearer_auth(&tok_a)
        .send()
        .await
        .unwrap();
    assert_eq!(own_detail.status(), StatusCode::OK);

    let cross_detail = app
        .client
        .get(app.url(&format!("/api/v1/billing/transactions/{tx_b}")))
        .bearer_auth(&tok_a)
        .send()
        .await
        .unwrap();
    assert_eq!(cross_detail.status(), StatusCode::NOT_FOUND);

    // 6. Summary & CSV export.
    let summary: Value = app
        .client
        .get(app.url("/api/v1/billing/transactions/summary"))
        .bearer_auth(&tok_a)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(summary["data"]["totals"][0]["gross_amount"], 100_000);
    assert_eq!(summary["data"]["totals"][0]["transaction_count"], 1);

    let export_res = app
        .client
        .get(app.url("/api/v1/billing/transactions/export"))
        .bearer_auth(&tok_a)
        .send()
        .await
        .unwrap();
    assert_eq!(export_res.status(), StatusCode::OK);
    assert!(
        export_res
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/csv")
    );
    let csv_body = export_res.text().await.unwrap();
    assert!(csv_body.starts_with("order_id,created_at,paid_at,status"));
    assert!(csv_body.contains("100000"));
    assert!(!csv_body.contains("200000"));

    // 7. Missing permission returns 403.
    app.identity
        .allowed_permissions
        .write()
        .unwrap()
        .remove("billing:read");
    let denied = app
        .client
        .get(app.url("/api/v1/billing/wallet"))
        .bearer_auth(&tok_a)
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn operator_platform_and_internal_reads_enforced() {
    let Some(app) = TestApp::start_read_only().await else {
        return;
    };

    let admin_id = Uuid::new_v4();
    app.identity.add_platform_admin(admin_id);
    let admin_tok = platform_token(admin_id);
    let non_admin_tok = tenant_token(Uuid::new_v4(), JWT_SECRET);

    let forbidden = app
        .client
        .get(app.url("/api/v1/platform/withdrawals"))
        .bearer_auth(&non_admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    let ok_platform = app
        .client
        .get(app.url("/api/v1/platform/withdrawals"))
        .bearer_auth(&admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(ok_platform.status(), StatusCode::OK);

    // Internal reads require valid credential (primary or previous).
    for path in [
        "/internal/billing/reconciliations",
        "/internal/billing/subscription-lifecycle",
    ] {
        let missing = app.client.get(app.url(path)).send().await.unwrap();
        assert_eq!(missing.status(), StatusCode::UNAUTHORIZED, "{path}");

        for cred in [INTERNAL_CRED, INTERNAL_CRED_PREV] {
            let ok = app
                .client
                .get(app.url(path))
                .header("x-internal-service-credential", cred)
                .send()
                .await
                .unwrap();
            assert_eq!(ok.status(), StatusCode::OK, "{path}");
        }
    }
}
