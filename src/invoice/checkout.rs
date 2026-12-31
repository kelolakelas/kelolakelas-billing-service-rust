use super::*;
use sqlx::{Postgres, Transaction};
use time::{OffsetDateTime, PrimitiveDateTime};

pub(super) struct Claim {
    pub id: Uuid,
    pub order: String,
    pub amount: i64,
    pub method: String,
    pub started: PrimitiveDateTime,
}
enum Outcome {
    Existing(Value),
    Claim(Claim),
}

struct Instructions<'a> {
    payment_method: Option<&'a str>,
    va_number: Option<&'a str>,
    qr_string: Option<&'a str>,
    app_url: Option<&'a str>,
    expires_at: Option<String>,
}

fn reply(
    id: Uuid,
    link: &str,
    intent: &str,
    amount: i64,
    status: &str,
    instructions: Instructions<'_>,
) -> Value {
    let mut body = json!({
        "transaction_id": id,
        "checkout_session_url": link,
        "payment_intent_id": intent,
        "gross_amount": amount,
        "status": status,
    });
    for (key, value) in [
        ("payment_method", instructions.payment_method),
        ("va_number", instructions.va_number),
        ("qr_string", instructions.qr_string),
        ("app_url", instructions.app_url),
        ("expires_at", instructions.expires_at.as_deref()),
    ] {
        if let Some(value) = value.filter(|v| !v.is_empty()) {
            body[key] = json!(value);
        }
    }
    body
}
fn title(input: &Request) -> String {
    if input.title.is_empty() {
        format!("Class Subscription Enrollment {}", input.enrollment_id)
    } else {
        input.title.clone()
    }
}

async fn create(
    tx: &mut Transaction<'_, Postgres>,
    settings: &provider::Settings,
    req: &Request,
    policy: Option<&provider::Policy>,
) -> Result<()> {
    let (voucher, discount) = if req.voucher_code.trim().is_empty() {
        (None, 0)
    } else {
        let (id, amount) = super::discount(
            tx,
            req.tenant_id,
            &req.voucher_code,
            req.subtotal_amount,
            true,
        )
        .await?;
        (Some(id), amount)
    };
    let gross = req.subtotal_amount - discount;
    let fee = provider::apply_fee(policy.ok_or(FEE)?, gross, req.payment_gateway_fee)?;
    let name = title(req);
    let months = match req.billing_cycle.as_str() {
        "monthly" => 1,
        "quarterly" => 3,
        _ => 12,
    };
    let subscription = sqlx::query_scalar::<_, Uuid>(
        "INSERT INTO subscriptions(enrollment_id,tenant_id,parent_id,student_id,billing_cycle,
        next_billing_date,status,billing_email,parent_name,class_name,amount)
        VALUES($1,$2,$3,$4,$5,(date_trunc('month',now())+make_interval(months=>$6)+
        (extract(day from now())::int-1)*interval '1 day')::date,'pending',$7,$8,$9,$10)
        ON CONFLICT(enrollment_id) DO NOTHING RETURNING id",
    )
    .bind(req.enrollment_id)
    .bind(req.tenant_id)
    .bind(req.parent_id)
    .bind(req.student_id)
    .bind(&req.billing_cycle)
    .bind(months)
    .bind(&req.sender_email)
    .bind(&req.sender_name)
    .bind(&name)
    .bind(gross)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|_| FAILED)?;
    let subscription=match subscription{
        Some(id)=>id,
        None=>sqlx::query_scalar("SELECT id FROM subscriptions WHERE enrollment_id=$1 AND tenant_id=$2 AND parent_id=$3 AND student_id=$4")
            .bind(req.enrollment_id).bind(req.tenant_id).bind(req.parent_id).bind(req.student_id).fetch_one(&mut **tx).await.map_err(|_|FAILED)?
    };
    // Go reserves ordinary checkouts before attaching the subscription. Only
    // private invoices carry an initial billing period in this path.
    sqlx::query("INSERT INTO transactions(id,merchant_order_id,tenant_id,parent_id,student_id,enrollment_id,voucher_id,
        subtotal_amount,discount_amount,gross_amount,platform_fee,payment_gateway_fee,net_amount,
        platform_fee_policy_version,platform_fee_percent_bps,platform_fee_fixed,subscription_id,billing_period_start,
        currency,status,is_sandbox,payment_gateway_provider,payment_method,billing_email,private_schedule_request,class_name)
        VALUES($1,$2,$3,$4,$5,$1,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,CASE WHEN $17 THEN current_date END,
        'IDR','pending',$18,'duitku',$19,$20,$17,$21)")
        .bind(req.enrollment_id).bind(req.enrollment_id.to_string()).bind(req.tenant_id).bind(req.parent_id).bind(req.student_id)
        .bind(voucher).bind(req.subtotal_amount).bind(discount).bind(gross).bind(fee.amount).bind(req.payment_gateway_fee)
        .bind(gross-fee.amount-req.payment_gateway_fee).bind(fee.version).bind(fee.bps).bind(fee.fixed).bind(subscription)
        .bind(req.private_schedule_request).bind(settings.base.to_lowercase().contains("sandbox")).bind(&req.payment_method)
        .bind(&req.sender_email).bind(if req.private_schedule_request{&name}else{&req.title})
        .execute(&mut **tx).await.map_err(|_|FAILED)?;
    Ok(())
}

async fn acquire(
    service: &Service,
    settings: &provider::Settings,
    req: &Request,
) -> Result<Outcome> {
    // Fetch fee policy before opening the transaction so we never hold
    // advisory/voucher locks across the Identity gRPC call. Existing invoices
    // do not need the policy, so tolerate an unavailable Identity here.
    let policy = provider::fee_policy(service).await.ok();
    let mut tx = service.db.begin().await.map_err(|_| FAILED)?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,162))")
        .bind(req.enrollment_id.to_string())
        .execute(&mut *tx)
        .await
        .map_err(|_| FAILED)?;
    let row=sqlx::query("SELECT id,tenant_id,parent_id,student_id,merchant_order_id,gross_amount,status,payment_intent_id,
        checkout_session_url,invoice_expires_at,payment_method,va_number,qr_string,app_url FROM transactions WHERE enrollment_id=$1 AND deleted_at IS NULL
        ORDER BY created_at DESC,id LIMIT 1 FOR UPDATE")
        .bind(req.enrollment_id).fetch_optional(&mut *tx).await.map_err(|_|FAILED)?;
    let (id, order, method) = if let Some(row) = row {
        if row.get::<Uuid, _>("tenant_id") != req.tenant_id
            || row.get::<Uuid, _>("parent_id") != req.parent_id
            || row.get::<Uuid, _>("student_id") != req.student_id
        {
            return Err(FAILED);
        }
        let id = row.get::<Uuid, _>("id");
        let status = row.get::<String, _>("status");
        let amount = row.get::<i64, _>("gross_amount");
        let expiry = row.get::<Option<PrimitiveDateTime>, _>("invoice_expires_at");
        if matches!(status.as_str(), "pending" | "creating")
            && expiry.is_none_or(|e| e.assume_utc() > OffsetDateTime::now_utc())
            && let Some(url) = row
                .get::<Option<String>, _>("checkout_session_url")
                .filter(|s| !s.is_empty())
        {
            let intent = row
                .get::<Option<String>, _>("payment_intent_id")
                .unwrap_or_default();
            let payment_method = row.get::<Option<String>, _>("payment_method");
            let va_number = row.get::<Option<String>, _>("va_number");
            let qr_string = row.get::<Option<String>, _>("qr_string");
            let app_url = row.get::<Option<String>, _>("app_url");
            return Ok(Outcome::Existing(reply(
                id,
                &url,
                &intent,
                amount,
                &status,
                Instructions {
                    payment_method: payment_method.as_deref(),
                    va_number: va_number.as_deref(),
                    qr_string: qr_string.as_deref(),
                    app_url: app_url.as_deref(),
                    expires_at: expiry.map(transactions::timestamp),
                },
            )));
        }
        (
            id,
            row.get("merchant_order_id"),
            row.get::<Option<String>, _>("payment_method")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "VC".into()),
        )
    } else {
        create(&mut tx, settings, req, policy.as_ref()).await?;
        (
            req.enrollment_id,
            req.enrollment_id.to_string(),
            req.payment_method.clone(),
        )
    };
    let row=sqlx::query("UPDATE transactions SET status='creating',checkout_session_url=NULL,payment_intent_id=NULL,
        va_number=NULL,qr_string=NULL,app_url=NULL,invoice_claimed_at=clock_timestamp(),invoice_failure_reason=NULL,updated_at=now()
        WHERE id=$1 AND deleted_at IS NULL AND (status='expired' OR
        (status IN ('pending','failed') AND (checkout_session_url IS NULL OR invoice_expires_at<=now())) OR
        (status='creating' AND checkout_session_url IS NULL AND (invoice_claimed_at IS NULL OR invoice_claimed_at<=now()-$2*interval '1 minute')))
        RETURNING invoice_claimed_at,gross_amount")
        .bind(id).bind(settings.lease).fetch_optional(&mut *tx).await
        .map_err(|e|if e.to_string().contains("voucher_rejected"){VOUCHER}else{FAILED})?.ok_or(FAILED)?;
    let claim = Claim {
        id,
        order,
        amount: row.get("gross_amount"),
        method,
        started: row.get("invoice_claimed_at"),
    };
    tx.commit().await.map_err(|_| FAILED)?;
    Ok(Outcome::Claim(claim))
}

pub(super) async fn issue(
    service: &Service,
    settings: &provider::Settings,
    req: &Request,
) -> Result<Value> {
    let claim = match acquire(service, settings, req).await? {
        Outcome::Existing(result) => {
            if let Some(id) = result["transaction_id"]
                .as_str()
                .and_then(|s| Uuid::parse_str(s).ok())
            {
                provider::email(service, settings, id).await;
            }
            return Ok(result);
        }
        Outcome::Claim(claim) => claim,
    };
    let invoice = match provider::inquiry(
        settings,
        (&req.sender_email, &req.sender_name, &req.sender_phone),
        &claim.order,
        &claim.method,
        claim.amount,
        &title(req),
    )
    .await
    {
        Ok(invoice) => invoice,
        Err(error) => {
            let _=sqlx::query("UPDATE transactions SET status='failed',invoice_failure_reason=$3,updated_at=now()
                WHERE id=$1 AND invoice_claimed_at=$2 AND status='creating' AND checkout_session_url IS NULL")
                .bind(claim.id).bind(claim.started).bind(error).execute(&service.db).await;
            return Err(FAILED);
        }
    };
    let mut tx = service.db.begin().await.map_err(|_| FAILED)?;
    let expires_at = store_invoice(&mut tx, &claim, &invoice, settings.days).await?;
    sqlx::query("DELETE FROM payment_reconciliations WHERE transaction_id=$1 AND kind='release' AND status='pending'")
        .bind(claim.id).execute(&mut *tx).await.map_err(|_|FAILED)?;
    tx.commit().await.map_err(|_| FAILED)?;
    provider::email(service, settings, claim.id).await;
    Ok(reply(
        claim.id,
        &invoice.payment_url,
        &invoice.reference,
        claim.amount,
        "pending",
        Instructions {
            payment_method: Some(&claim.method),
            va_number: invoice.va_number.as_deref(),
            qr_string: invoice.qr_string.as_deref(),
            app_url: invoice.app_url.as_deref(),
            expires_at: Some(transactions::timestamp(expires_at)),
        },
    ))
}

pub(super) async fn store_invoice(
    tx: &mut PgConnection,
    claim: &Claim,
    invoice: &provider::Invoice,
    days: i64,
) -> Result<PrimitiveDateTime> {
    let expires_at = sqlx::query_scalar::<_, PrimitiveDateTime>(
        "UPDATE transactions SET status='pending',expired_at=NULL,invoice_expires_at=$2::timestamp+($8*interval '1 day'),
        checkout_session_url=$3,payment_intent_id=$4,va_number=nullif($5,''),qr_string=nullif($6,''),app_url=nullif($7,''),
        invoice_claimed_at=NULL,invoice_failure_reason=NULL,private_payment_email_sent_at=NULL,
        private_payment_email_claimed_at=NULL,private_payment_email_failure_reason=NULL,updated_at=now()
        WHERE id=$1 AND status='creating' AND invoice_claimed_at=$2 AND deleted_at IS NULL
        RETURNING invoice_expires_at",
    )
    .bind(claim.id)
    .bind(claim.started)
    .bind(&invoice.payment_url)
    .bind(&invoice.reference)
    .bind(&invoice.va_number)
    .bind(&invoice.qr_string)
    .bind(&invoice.app_url)
    .bind(days)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| FAILED)?
    .ok_or(FAILED)?;
    Ok(expires_at)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkout_reply_includes_additive_instructions_and_omits_empty_fields() {
        let id = Uuid::nil();
        let va = reply(
            id,
            "https://pay.example.test/va",
            "REF-VA",
            150_000,
            "pending",
            Instructions {
                payment_method: Some("BR"),
                va_number: Some("1234567890"),
                qr_string: Some(""),
                app_url: None,
                expires_at: Some("2026-12-31T00:00:00Z".into()),
            },
        );
        assert_eq!(va["transaction_id"], id.to_string());
        assert_eq!(va["checkout_session_url"], "https://pay.example.test/va");
        assert_eq!(va["payment_intent_id"], "REF-VA");
        assert_eq!(va["gross_amount"], 150_000);
        assert_eq!(va["status"], "pending");
        assert_eq!(va["payment_method"], "BR");
        assert_eq!(va["va_number"], "1234567890");
        assert!(va.get("qr_string").is_none());
        assert!(va.get("app_url").is_none());
        assert_eq!(va["expires_at"], "2026-12-31T00:00:00Z");

        let qris = reply(
            id,
            "https://pay.example.test/qr",
            "REF-QR",
            200_000,
            "pending",
            Instructions {
                payment_method: Some("SP"),
                va_number: None,
                qr_string: Some("000201010212"),
                app_url: Some("https://app.example.test/pay"),
                expires_at: Some("2026-12-31T00:00:00Z".into()),
            },
        );
        assert_eq!(qris["qr_string"], "000201010212");
        assert_eq!(qris["app_url"], "https://app.example.test/pay");
        assert!(qris.get("va_number").is_none());

        let vc = reply(
            id,
            "https://pay.example.test/vc",
            "REF-VC",
            100_000,
            "pending",
            Instructions {
                payment_method: Some("VC"),
                va_number: Some(""),
                qr_string: Some(""),
                app_url: Some(""),
                expires_at: Some("2026-12-31T00:00:00Z".into()),
            },
        );
        assert_eq!(vc["payment_method"], "VC");
        assert!(vc.get("va_number").is_none());
        assert!(vc.get("qr_string").is_none());
        assert!(vc.get("app_url").is_none());
        assert_eq!(vc["expires_at"], "2026-12-31T00:00:00Z");
    }
}
