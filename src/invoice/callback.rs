use super::*;
use axum::{body::Bytes, http::header};
use sqlx::postgres::PgRow;
use time::{OffsetDateTime, PrimitiveDateTime};

const BAD: Error = Error(StatusCode::BAD_REQUEST, "Invalid webhook payload");
const SIGNATURE: Error = Error(
    StatusCode::UNAUTHORIZED,
    "Invalid Duitku callback signature",
);
const MISSING: Error = Error(StatusCode::NOT_FOUND, "Transaction not found");
const PROCESS: Error = Error(
    StatusCode::INTERNAL_SERVER_ERROR,
    "Failed to process webhook",
);
const REQUEUE: Error = Error(
    StatusCode::INTERNAL_SERVER_ERROR,
    "Failed to requeue reconciliations",
);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Callback {
    merchant_code: String,
    merchant_order_id: String,
    amount: String,
    result_code: String,
    signature: String,
    #[serde(default)]
    reference: String,
    #[serde(default)]
    payment_code: String,
}

impl Callback {
    fn parse(headers: &HeaderMap, body: &[u8], settings: &provider::Settings) -> Result<Self> {
        let kind = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let data: Self = if kind.split(';').next() == Some("application/json") {
            serde_json::from_slice(body).map_err(|_| BAD)?
        } else {
            let fields: std::collections::HashMap<_, _> =
                url::form_urlencoded::parse(body).into_owned().collect();
            serde_json::from_value(json!(fields)).map_err(|_| BAD)?
        };
        if [
            &data.merchant_code,
            &data.merchant_order_id,
            &data.amount,
            &data.result_code,
            &data.signature,
        ]
        .iter()
        .any(|value| value.is_empty())
        {
            return Err(BAD);
        }
        if !settings.valid(
            &data.merchant_code,
            &format!("{}{}", data.amount, data.merchant_order_id),
            &data.signature,
        ) {
            return Err(SIGNATURE);
        }
        Ok(data)
    }

    fn amount_matches(&self, row: &PgRow) -> bool {
        self.amount.parse::<i64>() == Ok(row.get("gross_amount"))
    }
    fn confirmed(&self, row: &PgRow, confirmation: &provider::Confirmation) -> bool {
        let intent: Option<String> = row.get("payment_intent_id");
        confirmation.status_code == "00"
            && confirmation.merchant_order_id == row.get::<String, _>("merchant_order_id")
            && confirmation.amount.parse::<i64>() == Ok(row.get("gross_amount"))
            && !confirmation.reference.is_empty()
            && intent.is_none_or(|v| v.is_empty() || v == confirmation.reference)
            && (self.reference.is_empty() || self.reference == confirmation.reference)
    }
}

pub(super) async fn webhook(
    State(service): State<Service>,
    Extension(settings): Extension<Arc<provider::Settings>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    match process(&service, &settings, &headers, &body).await {
        Ok(()) => json_response(
            StatusCode::OK,
            json!({"status":"success","message":"Webhook processed successfully"}),
        ),
        Err(e) => json_response(e.0, json!({"status":"error","message":e.1})),
    }
}

async fn process(
    service: &Service,
    settings: &provider::Settings,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<()> {
    let callback = Callback::parse(headers, body, settings)?;
    let order = &callback.merchant_order_id;
    let existing=sqlx::query("SELECT id,status,gross_amount,subscription_id FROM transactions
        WHERE deleted_at IS NULL AND (id=$1 OR ($1 IS NULL AND merchant_order_id=$2)) ORDER BY id LIMIT 1")
        .bind(Uuid::parse_str(order).ok()).bind(order).fetch_optional(&service.db).await.map_err(|_|PROCESS)?.ok_or(MISSING)?;
    let id: Uuid = existing.get("id");
    // Provider I/O is outside the lock. The amount and intent are checked again under it.
    let confirmation =
        if callback.result_code == "00" && existing.get::<String, _>("status") != "paid" {
            if !callback.amount_matches(&existing) {
                return Err(PROCESS);
            }
            Some(settings.confirm(order).await.ok_or(PROCESS)?)
        } else {
            None
        };
    let mut tx = service.db.begin().await.map_err(|_| PROCESS)?;
    // Match the subscription -> transaction lock order used by Go refunds.
    let subscription: Option<Uuid> = existing.get("subscription_id");
    if let Some(sub) = subscription {
        sqlx::query("SELECT id FROM subscriptions WHERE id=$1 FOR UPDATE")
            .bind(sub)
            .fetch_one(&mut *tx)
            .await
            .map_err(|_| PROCESS)?;
    }
    let row=sqlx::query("SELECT id,status,merchant_order_id,subscription_id,enrollment_id,tenant_id,parent_id,
        billing_period_start, gross_amount,net_amount,is_sandbox,payment_intent_id,billing_email,class_name,checkout_session_url
        FROM transactions WHERE id=$1 AND deleted_at IS NULL FOR UPDATE")
        .bind(id).fetch_optional(&mut *tx).await.map_err(|_|PROCESS)?.ok_or(MISSING)?;
    if subscription != row.get::<Option<Uuid>, _>("subscription_id") {
        return Err(PROCESS);
    }
    let status: String = row.get("status");
    if status == "refunded" {
        return Ok(());
    }
    let enrollment: Uuid = row.get("enrollment_id");
    let renewal = subscription.is_some()
        && row
            .get::<Option<time::Date>, _>("billing_period_start")
            .is_some()
        && id != enrollment;
    if status != "paid" && !callback.amount_matches(&row) {
        return Err(PROCESS);
    }
    let outcome = match (status.as_str(), callback.result_code.as_str()) {
        ("paid", _) => "paid",
        (_, "00") => {
            if !confirmation.is_some_and(|c| callback.confirmed(&row, &c)) {
                return Err(PROCESS);
            }
            credit(&mut tx, &row, &callback)
                .await
                .map_err(|_| PROCESS)?;
            "paid"
        }
        ("pending" | "creating", "01" | "02") => {
            sqlx::query("UPDATE transactions SET status='failed',updated_at=now() WHERE id=$1")
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(|_| PROCESS)?;
            if !renewal && !enrollment.is_nil() {
                sqlx::query("INSERT INTO payment_reconciliations(transaction_id,enrollment_id,kind,status,next_attempt_at)
                    VALUES($1,$2,'release','pending',now()) ON CONFLICT(transaction_id) DO NOTHING")
                    .bind(id).bind(enrollment).execute(&mut *tx).await.map_err(|_|PROCESS)?;
            }
            "failed"
        }
        ("failed", "01" | "02") => "failed",
        _ => return Ok(()),
    };
    let activate = outcome == "paid" && !renewal;
    if activate {
        sqlx::query("INSERT INTO payment_reconciliations(transaction_id,enrollment_id,kind,status,next_attempt_at)
            VALUES($1,$2,'activation','pending',now()) ON CONFLICT(transaction_id) DO UPDATE
            SET kind='activation',status='pending',next_attempt_at=now(),last_error=NULL
            WHERE payment_reconciliations.kind<>'activation' OR payment_reconciliations.status<>'active'")
            .bind(id).bind(enrollment).execute(&mut *tx).await.map_err(|_|PROCESS)?;
    }
    tx.commit().await.map_err(|_| PROCESS)?;
    notify(service, settings, &row, outcome).await;
    if matches!(outcome, "paid" | "failed") {
        let (kind, msg, key) = if outcome == "paid" {
            (
                "billing_paid",
                "Pembayaran kelas Anda telah berhasil dikonfirmasi.",
                format!("billing:paid:{id}"),
            )
        } else {
            (
                "billing_failed",
                "Pembayaran kelas gagal diproses. Silakan coba kembali.",
                format!("billing:failed:{id}"),
            )
        };
        let _ = settings
            .notify_chat(
                row.get("tenant_id"),
                row.get("parent_id"),
                kind,
                msg,
                &key,
                (!enrollment.is_nil()).then_some(enrollment),
                id,
            )
            .await;
    }
    if activate {
        reconcile(service, settings, Some(id), headers)
            .await
            .map_err(|_| PROCESS)?;
    }
    Ok(())
}

async fn credit(conn: &mut PgConnection, row: &PgRow, callback: &Callback) -> sqlx::Result<()> {
    let id: Uuid = row.get("id");
    let enrollment: Uuid = row.get("enrollment_id");
    sqlx::query(
        "UPDATE transactions SET status='paid',paid_at=now(),updated_at=now(),
        payment_method=coalesce(nullif(payment_method,''),nullif($2,''),payment_method),
        payment_intent_id=coalesce(nullif($3,''),payment_intent_id) WHERE id=$1",
    )
    .bind(id)
    .bind(&callback.payment_code)
    .bind(&callback.reference)
    .execute(&mut *conn)
    .await?;
    if row.get::<Option<Uuid>, _>("subscription_id").is_some() {
        let start: Option<time::Date> = row.get("billing_period_start");
        if start.is_some() {
            sqlx::query("INSERT INTO subscription_lifecycle_reconciliations(subscription_id,enrollment_id,desired_action,status,next_attempt_at)
                SELECT id,enrollment_id,'resume','pending',now() FROM subscriptions WHERE enrollment_id=$1 AND status='suspended'
                ON CONFLICT(subscription_id) DO UPDATE SET desired_action='resume',
                status=CASE WHEN subscription_lifecycle_reconciliations.status='processing' THEN 'processing' ELSE 'pending' END,
                next_attempt_at=now(),attempt_count=0,last_error=NULL")
                .bind(enrollment).execute(&mut *conn).await?;
        }
        sqlx::query("UPDATE subscriptions SET status='active',updated_at=now(),
            next_billing_date=(date_trunc('month',coalesce($2::date,current_date))+
            make_interval(months=>CASE billing_cycle WHEN 'monthly' THEN 1 WHEN 'quarterly' THEN 3 WHEN 'yearly' THEN 12 END)
            +(extract(day from coalesce($2::date,current_date))::int-1)*interval '1 day')::date
            WHERE enrollment_id=$1 AND status<>'cancelled'")
            .bind(enrollment).bind(start).execute(&mut *conn).await?;
    }
    if !row.get::<bool, _>("is_sandbox") {
        let amount: i64 = row.get("net_amount");
        let wallet:Uuid=sqlx::query_scalar("INSERT INTO wallets(tenant_id,available_balance) VALUES($1,$2)
            ON CONFLICT(tenant_id) DO UPDATE SET available_balance=wallets.available_balance+excluded.available_balance,
            updated_at=now() RETURNING id")
            .bind(row.get::<Uuid,_>("tenant_id")).bind(amount).fetch_one(&mut *conn).await?;
        sqlx::query("INSERT INTO ledger_entries(wallet_id,reference_id,reference_type,amount,entry_type,description)
            VALUES($1,$2,'transaction',$3,'payment_received',$4)")
            .bind(wallet).bind(id).bind(amount).bind(format!("Subscription payment received for enrollment {enrollment}"))
            .execute(&mut *conn).await?;
    }
    Ok(())
}

pub(super) async fn reconcile(
    service: &Service,
    settings: &provider::Settings,
    target: Option<Uuid>,
    headers: &HeaderMap,
) -> sqlx::Result<bool> {
    let claim=sqlx::query("UPDATE payment_reconciliations SET status='processing',attempt_count=attempt_count+1,
        last_attempt_at=clock_timestamp(),updated_at=now() WHERE id IN (SELECT id FROM payment_reconciliations
        WHERE ($1::uuid IS NULL OR (transaction_id=$1 AND kind='activation'))
        AND ((status='pending' AND (next_attempt_at IS NULL OR next_attempt_at<=now()))
        OR (status='processing' AND last_attempt_at<now()-interval '5 minutes'))
        ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
        RETURNING transaction_id,enrollment_id,kind,attempt_count,last_attempt_at")
        .bind(target).fetch_optional(&service.db).await?;
    let Some(claim) = claim else { return Ok(false) };
    let id: Uuid = claim.get("transaction_id");
    let enrollment: Uuid = claim.get("enrollment_id");
    let kind: &str = claim.get("kind");
    let attempt: i32 = claim.get("attempt_count");
    let started: PrimitiveDateTime = claim.get("last_attempt_at");
    let mut tx = service.db.begin().await?;
    let subscription = if kind == "activation" {
        sqlx::query_scalar::<_, Option<Uuid>>(
            "SELECT subscription_id FROM transactions WHERE id=$1 AND deleted_at IS NULL",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await?
    } else {
        None
    };
    let cancelled = if let Some(sub) = subscription {
        sqlx::query_scalar::<_, String>("SELECT status FROM subscriptions WHERE id=$1 FOR UPDATE")
            .bind(sub)
            .fetch_one(&mut *tx)
            .await?
            == "cancelled"
    } else {
        false
    };
    let refunded = kind == "activation"
        && sqlx::query_scalar::<_, String>(
            "SELECT status FROM transactions WHERE id=$1 FOR UPDATE",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await?
            == "refunded";
    let current = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM payment_reconciliations
        WHERE transaction_id=$1 AND kind=$2 AND last_attempt_at=$3 AND status='processing')",
    )
    .bind(id)
    .bind(kind)
    .bind(started)
    .fetch_one(&mut *tx)
    .await?;
    if !current {
        return Ok(true);
    }
    let error = if cancelled || refunded {
        None
    } else {
        let action = if kind == "activation" {
            "activate"
        } else {
            "release"
        };
        academic(service, settings, enrollment, action, headers).await
    };
    let terminal =
        i64::from(attempt) >= provider::number("PAYMENT_RECONCILIATION_MAX_ATTEMPTS", 10);
    let delay = if error.is_some() && !terminal {
        Some((5_i32 << ((attempt - 1).clamp(0, 7))).min(360))
    } else {
        None
    };
    let status = if error.is_none() {
        "active"
    } else if terminal {
        "terminal_failed"
    } else {
        "pending"
    };
    sqlx::query(
        "UPDATE payment_reconciliations SET status=$2,last_error=$3,updated_at=now(),
        completed_at=CASE WHEN $3::text IS NULL THEN now() ELSE completed_at END,
        next_attempt_at=now()+make_interval(mins=>$4) WHERE transaction_id=$1 AND kind=$6
        AND last_attempt_at=$5 AND status='processing'",
    )
    .bind(id)
    .bind(status)
    .bind(error)
    .bind(delay)
    .bind(started)
    .bind(kind)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

pub(super) async fn academic(
    service: &Service,
    settings: &provider::Settings,
    enrollment: Uuid,
    action: &str,
    headers: &HeaderMap,
) -> Option<String> {
    let base = provider::value("ACADEMIC_SERVICE_URL", "http://localhost:8081");
    let url = format!(
        "{}/internal/enrollments/{enrollment}/{action}",
        base.trim_end_matches('/')
    );
    let mut request = settings
        .academic
        .put(url)
        .timeout(std::time::Duration::from_secs(10))
        .header("X-Internal-Service-Credential", service.internal.as_ref())
        .json(&json!({}));
    if let Some(id) = headers.get("x-request-id") {
        request = request.header("X-Request-ID", id)
    }
    match request.send().await {
        Ok(r) if r.status().is_success() => None,
        Ok(r) => {
            let mut message = format!(
                "academic service returned status code {}",
                r.status().as_u16()
            );
            if let Ok(body) = r.json::<Value>().await
                && let Some(detail) = body["message"].as_str().filter(|s| !s.is_empty())
            {
                let credential = String::from_utf8_lossy(&service.internal);
                message.push_str(": ");
                message.push_str(&detail.replace(credential.as_ref(), "[redacted]"));
            }
            Some(message)
        }
        Err(_) => Some("failed to send request to academic service".into()),
    }
}

async fn notify(service: &Service, settings: &provider::Settings, row: &PgRow, status: &str) {
    let email: String = row.get("billing_email");
    if email.is_empty() {
        return;
    }
    let id: Uuid = row.get("id");
    let (claim, release) = if status == "paid" {
        (
            "UPDATE transactions SET paid_email_sent_at=clock_timestamp(),updated_at=now() WHERE id=$1 AND status=$2 AND paid_email_sent_at IS NULL RETURNING paid_email_sent_at",
            "UPDATE transactions SET paid_email_sent_at=NULL,updated_at=now() WHERE id=$1 AND status=$2 AND paid_email_sent_at=$3",
        )
    } else {
        (
            "UPDATE transactions SET failed_email_sent_at=clock_timestamp(),updated_at=now() WHERE id=$1 AND status=$2 AND failed_email_sent_at IS NULL RETURNING failed_email_sent_at",
            "UPDATE transactions SET failed_email_sent_at=NULL,updated_at=now() WHERE id=$1 AND status=$2 AND failed_email_sent_at=$3",
        )
    };
    let Ok(Some(sent)) = sqlx::query_scalar::<_, PrimitiveDateTime>(claim)
        .bind(id)
        .bind(status)
        .fetch_optional(&service.db)
        .await
    else {
        return;
    };
    let escape = provider::escape;
    let class: String = row.get("class_name");
    let class = if class.is_empty() {
        "kelas Anda".into()
    } else {
        escape(&class)
    };
    let amount: i64 = row.get("gross_amount");
    let order = escape(&row.get::<String, _>("merchant_order_id"));
    let (subject, content) = if status == "paid" {
        (
            "Pembayaran berhasil",
            format!(
                "<p>Halo, pembayaran untuk kelas <strong>{class}</strong> telah kami terima.</p><p>Jumlah: IDR {amount}</p>"
            ),
        )
    } else {
        let follow=row.get::<Option<String>,_>("checkout_session_url").filter(|s|!s.is_empty())
            .map(|url|format!("Silakan lanjutkan pembayaran melalui tautan berikut: <a href=\"{}\">Lanjutkan pembayaran</a>.",escape(&url)))
            .unwrap_or_else(||"Buka kembali halaman tagihan di KelolaKelas untuk memilih metode pembayaran dan melanjutkan pembayaran.".into());
        (
            "Pembayaran belum berhasil",
            format!(
                "<p>Pembayaran untuk kelas <strong>{class}</strong> sebesar IDR {amount} belum berhasil.</p><p>{follow}</p>"
            ),
        )
    };
    let html = format!("<html><body>{content}<p>ID transaksi: {order}</p></body></html>");
    if !settings.outcome(&email, subject, &html).await {
        let _ = sqlx::query(release)
            .bind(id)
            .bind(status)
            .bind(sent)
            .execute(&service.db)
            .await;
    }
}

pub(super) async fn requeue(
    State(service): State<Service>,
    headers: HeaderMap,
) -> Result<Response> {
    operator::internal(&service, &headers)?;
    let now = OffsetDateTime::now_utc();
    let timestamp = PrimitiveDateTime::new(now.date(), now.time());
    let updated=sqlx::query("UPDATE payment_reconciliations SET status='pending',next_attempt_at=$1,updated_at=$1
        WHERE status='terminal_failed' AND id IN (SELECT id FROM payment_reconciliations WHERE status='terminal_failed'
        ORDER BY created_at,id LIMIT 200 FOR UPDATE SKIP LOCKED)")
        .bind(timestamp).execute(&service.db).await.map_err(|_|REQUEUE)?;
    Ok(success(
        "Reconciliations requeued successfully",
        json!({"requeued":updated.rows_affected(),
        "requeued_at":transactions::timestamp(timestamp)}),
    ))
}
