mod common;

use common::{
    INTERNAL_CRED, JWT_SECRET, TestApp, platform_token, seed_paid_transaction, seed_wallet,
    tenant_token,
};
use reqwest::StatusCode;
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn bank_accounts_enforce_single_primary_and_mask_numbers() {
    let Some(app) = TestApp::start_full().await else {
        return;
    };

    let tenant_id = Uuid::new_v4();
    let tok = tenant_token(tenant_id, JWT_SECRET);

    // First account automatically becomes primary.
    let res1 = app
        .client
        .post(app.url("/api/v1/billing/bank-accounts"))
        .bearer_auth(&tok)
        .json(&json!({
            "bank_code": "BCA",
            "account_number": "1234567890",
            "account_name": "Bimbel Satu"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res1.status(), StatusCode::CREATED);
    let b1: Value = res1.json().await.unwrap();
    let id1 = b1["data"]["id"].as_str().unwrap().to_string();
    assert_eq!(b1["data"]["is_primary"], true);
    assert_eq!(b1["data"]["account_number"], "******7890");

    // Second account non-primary initially.
    let res2 = app
        .client
        .post(app.url("/api/v1/billing/bank-accounts"))
        .bearer_auth(&tok)
        .json(&json!({
            "bank_code": "MANDIRI",
            "account_number": "9876543210",
            "account_name": "Bimbel Dua"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res2.status(), StatusCode::CREATED);
    let b2: Value = res2.json().await.unwrap();
    let id2 = b2["data"]["id"].as_str().unwrap().to_string();
    assert_eq!(b2["data"]["is_primary"], false);

    // Promoting second clears primary on first atomically.
    let promote = app
        .client
        .post(app.url(&format!("/api/v1/billing/bank-accounts/{id2}/set-primary")))
        .bearer_auth(&tok)
        .send()
        .await
        .unwrap();
    assert_eq!(promote.status(), StatusCode::OK);

    let list: Value = app
        .client
        .get(app.url("/api/v1/billing/bank-accounts"))
        .bearer_auth(&tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let items = list["data"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    let primary_ids: Vec<&str> = items
        .iter()
        .filter(|i| i["is_primary"] == true)
        .map(|i| i["id"].as_str().unwrap())
        .collect();
    assert_eq!(primary_ids, vec![id2.as_str()]);

    // Delete first account succeeds.
    let del = app
        .client
        .delete(app.url(&format!("/api/v1/billing/bank-accounts/{id1}")))
        .bearer_auth(&tok)
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::OK);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn vouchers_crud_and_internal_preview() {
    let Some(app) = TestApp::start_full().await else {
        return;
    };

    let tenant_id = Uuid::new_v4();
    let tok = tenant_token(tenant_id, JWT_SECRET);

    let create = app
        .client
        .post(app.url("/api/v1/billing/vouchers"))
        .bearer_auth(&tok)
        .json(&json!({
            "code": "hemat20",
            "discount_type": "percentage",
            "discount_value": 20,
            "max_discount_amount": 30000,
            "min_transaction_amount": 50000,
            "max_uses": 5,
            "is_active": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::CREATED);
    let voucher: Value = create.json().await.unwrap();
    let vid = voucher["data"]["id"].as_str().unwrap();
    assert_eq!(voucher["data"]["code"], "HEMAT20");

    // Duplicate code (case-insensitive) returns 409.
    let dup = app
        .client
        .post(app.url("/api/v1/billing/vouchers"))
        .bearer_auth(&tok)
        .json(&json!({
            "code": "HEMAT20",
            "discount_type": "fixed_amount",
            "discount_value": 5000
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(dup.status(), StatusCode::CONFLICT);

    // Internal preview without credential -> 401.
    let no_cred = app
        .client
        .post(app.url("/internal/billing/vouchers/preview"))
        .json(&json!({
            "tenant_id": tenant_id,
            "subtotal_amount": 200000,
            "voucher_code": "hemat20"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(no_cred.status(), StatusCode::UNAUTHORIZED);

    // Preview capped by max_discount_amount (20% of 200000 = 40000, capped at 30000).
    let preview_res = app
        .client
        .post(app.url("/internal/billing/vouchers/preview"))
        .header("x-internal-service-credential", INTERNAL_CRED)
        .json(&json!({
            "tenant_id": tenant_id,
            "subtotal_amount": 200000,
            "voucher_code": "hemat20"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(preview_res.status(), StatusCode::OK);
    let preview: Value = preview_res.json().await.unwrap();
    assert_eq!(preview["data"]["discount_amount"], 30000);
    assert_eq!(preview["data"]["gross_amount"], 170000);

    // Below minimum transaction amount -> 422.
    let below_min = app
        .client
        .post(app.url("/internal/billing/vouchers/preview"))
        .header("x-internal-service-credential", INTERNAL_CRED)
        .json(&json!({
            "tenant_id": tenant_id,
            "subtotal_amount": 20000,
            "voucher_code": "HEMAT20"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(below_min.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // Deactivate voucher then preview fails 422.
    let patch = app
        .client
        .patch(app.url(&format!("/api/v1/billing/vouchers/{vid}")))
        .bearer_auth(&tok)
        .json(&json!({"is_active": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(patch.status(), StatusCode::OK);

    let inactive = app
        .client
        .post(app.url("/internal/billing/vouchers/preview"))
        .header("x-internal-service-credential", INTERNAL_CRED)
        .json(&json!({
            "tenant_id": tenant_id,
            "subtotal_amount": 200000,
            "voucher_code": "HEMAT20"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(inactive.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // Unused voucher can be deleted.
    let del = app
        .client
        .delete(app.url(&format!("/api/v1/billing/vouchers/{vid}")))
        .bearer_auth(&tok)
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::OK);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn withdrawal_lifecycle_and_concurrency_guard() {
    let Some(app) = TestApp::start_full().await else {
        return;
    };

    let tenant_id = Uuid::new_v4();
    let admin_id = Uuid::new_v4();
    app.identity.add_platform_admin(admin_id);
    let tok = tenant_token(tenant_id, JWT_SECRET);
    let admin_tok = platform_token(admin_id);

    seed_wallet(&app.db, tenant_id, 200_000, 0).await;
    let bank_res: Value = app
        .client
        .post(app.url("/api/v1/billing/bank-accounts"))
        .bearer_auth(&tok)
        .json(&json!({
            "bank_code": "BCA",
            "account_number": "111122223333",
            "account_name": "Wallet Test"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bank_res["data"]["is_primary"], true);

    // 1. Concurrent withdrawal requests exceeding balance: exactly one succeeds.
    let u1 = app.url("/api/v1/billing/withdrawals");
    let u2 = u1.clone();
    let c1 = app.client.clone();
    let c2 = app.client.clone();
    let t1 = tok.clone();
    let t2 = tok.clone();
    let (r1, r2) = tokio::join!(
        c1.post(u1)
            .bearer_auth(&t1)
            .json(&json!({"amount": 150000, "idempotency_key": format!("wd-a-{}", Uuid::new_v4())}))
            .send(),
        c2.post(u2)
            .bearer_auth(&t2)
            .json(&json!({"amount": 150000, "idempotency_key": format!("wd-b-{}", Uuid::new_v4())}))
            .send()
    );
    let s1 = r1.unwrap().status();
    let s2 = r2.unwrap().status();
    let created_count = [s1, s2]
        .into_iter()
        .filter(|s| *s == StatusCode::CREATED)
        .count();
    assert_eq!(created_count, 1, "statuses: {s1}, {s2}");

    // Balance moved from available to pending.
    let w1: Value = app
        .client
        .get(app.url("/api/v1/billing/wallet"))
        .bearer_auth(&tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(w1["data"]["available_balance"], 50_000);
    assert_eq!(w1["data"]["pending_balance"], 150_000);

    // Fetch open withdrawal ID and reject it as platform admin -> balance restored.
    let list: Value = app
        .client
        .get(app.url("/api/v1/billing/withdrawals"))
        .bearer_auth(&tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let wid1 = list["data"]["items"][0]["id"].as_str().unwrap().to_string();

    let reject = app
        .client
        .post(app.url(&format!("/api/v1/platform/withdrawals/{wid1}/reject")))
        .bearer_auth(&admin_tok)
        .json(&json!({"reason": "Nama rekening tidak sesuai"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reject.status(), StatusCode::OK);
    let rej_body: Value = reject.json().await.unwrap();
    assert_eq!(rej_body["data"]["status"], "rejected");

    let w2: Value = app
        .client
        .get(app.url("/api/v1/billing/wallet"))
        .bearer_auth(&tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(w2["data"]["available_balance"], 200_000);
    assert_eq!(w2["data"]["pending_balance"], 0);

    // 2. Request and cancel restores balance.
    let cancel_req: Value = app
        .client
        .post(app.url("/api/v1/billing/withdrawals"))
        .bearer_auth(&tok)
        .json(&json!({"amount": 60000, "idempotency_key": format!("wd-c-{}", Uuid::new_v4())}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let wid2 = cancel_req["data"]["id"].as_str().unwrap();
    let cancel = app
        .client
        .delete(app.url(&format!("/api/v1/billing/withdrawals/{wid2}")))
        .bearer_auth(&tok)
        .send()
        .await
        .unwrap();
    assert_eq!(cancel.status(), StatusCode::OK);

    // 3. Request and mark paid consumes pending balance.
    let paid_req: Value = app
        .client
        .post(app.url("/api/v1/billing/withdrawals"))
        .bearer_auth(&tok)
        .json(&json!({"amount": 100000, "idempotency_key": format!("wd-p-{}", Uuid::new_v4())}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let wid3 = paid_req["data"]["id"].as_str().unwrap();
    let tf_ref = format!("TF-{}", Uuid::new_v4().simple());
    let paid = app
        .client
        .post(app.url(&format!("/api/v1/platform/withdrawals/{wid3}/paid")))
        .bearer_auth(&admin_tok)
        .json(&json!({"transfer_reference": tf_ref}))
        .send()
        .await
        .unwrap();
    assert_eq!(paid.status(), StatusCode::OK);

    let w3: Value = app
        .client
        .get(app.url("/api/v1/billing/wallet"))
        .bearer_auth(&tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(w3["data"]["available_balance"], 100_000);
    assert_eq!(w3["data"]["pending_balance"], 0);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn manual_refund_is_idempotent_and_rejects_non_paid() {
    let Some(app) = TestApp::start_full().await else {
        return;
    };

    let tenant_id = Uuid::new_v4();
    let tok = tenant_token(tenant_id, JWT_SECRET);

    let paid_tx = seed_paid_transaction(
        &app.db,
        tenant_id,
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        120_000,
    )
    .await;

    let pending_tx: Uuid = sqlx::query_scalar(
        "INSERT INTO transactions(
            merchant_order_id, tenant_id, parent_id, student_id, enrollment_id, billing_email,
            subtotal_amount, discount_amount, gross_amount, platform_fee, payment_gateway_fee, net_amount,
            currency, status, payment_gateway_provider
        ) VALUES ($1,$2,$3,$4,$5,'parent@example.test',120000,0,120000,5000,1000,114000,'IDR','pending','test-provider') RETURNING id",
    )
    .bind(format!("ORD-PEND-{}", Uuid::new_v4().simple()))
    .bind(tenant_id)
    .bind(Uuid::new_v4())
    .bind(Uuid::new_v4())
    .bind(Uuid::new_v4())
    .fetch_one(&app.db)
    .await
    .unwrap();

    // Pending transaction cannot be refunded (409).
    let non_paid = app
        .client
        .post(app.url(&format!("/api/v1/billing/transactions/{pending_tx}/refund")))
        .bearer_auth(&tok)
        .json(&json!({"reason": "Test", "transfer_reference": "REF-PEND"}))
        .send()
        .await
        .unwrap();
    assert_eq!(non_paid.status(), StatusCode::CONFLICT);

    // Paid transaction refund succeeds.
    let tf_ref = format!("REF-{}", Uuid::new_v4().simple());
    let first = app
        .client
        .post(app.url(&format!("/api/v1/billing/transactions/{paid_tx}/refund")))
        .bearer_auth(&tok)
        .json(&json!({"reason": "Siswa batal", "transfer_reference": tf_ref}))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let body1: Value = first.json().await.unwrap();
    assert_eq!(body1["data"]["transaction_id"], paid_tx.to_string());

    // Replaying refund on already-refunded transaction returns idempotent 200.
    let second = app
        .client
        .post(app.url(&format!("/api/v1/billing/transactions/{paid_tx}/refund")))
        .bearer_auth(&tok)
        .json(&json!({"reason": "Siswa batal", "transfer_reference": tf_ref}))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::OK);
    let body2: Value = second.json().await.unwrap();
    assert_eq!(body2["data"]["transfer_reference"], tf_ref);

    // Confirm transaction status is now refunded.
    let status: String = sqlx::query_scalar("SELECT status FROM transactions WHERE id=$1")
        .bind(paid_tx)
        .fetch_one(&app.db)
        .await
        .unwrap();
    assert_eq!(status, "refunded");
}
