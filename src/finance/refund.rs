use super::*;
const BAD: Error = Error(StatusCode::BAD_REQUEST, "Invalid refund request");
const MISSING: Error = Error(StatusCode::NOT_FOUND, "Transaction not found");
const FAILED: Error = Error(StatusCode::INTERNAL_SERVER_ERROR, "Failed to record refund");
#[derive(Deserialize)]
struct Refund {
    reason: String,
    transfer_reference: String,
}

pub(super) async fn record(
    State(s): State<Service>,
    h: HeaderMap,
    Path(raw): Path<String>,
    b: Bytes,
) -> Result<Response> {
    let tenant = tenant(&s, &h, "billing:refund").await?;
    let actor = Uuid::parse_str(&auth::authenticated(&s, &h)?.user_id)
        .ok()
        .filter(|u| !u.is_nil());
    let Some(actor) = actor else {
        return Ok(json_response(
            StatusCode::FORBIDDEN,
            json!({"status":"error","message":"Invalid tenant context"}),
        ));
    };
    let input: Refund = match parse(&b, BAD) {
        Ok(v) => v,
        Err(_) => return Ok(invalid()),
    };
    let Ok(id) = Uuid::parse_str(&raw) else {
        return Ok(invalid());
    };
    if input.reason.is_empty() || input.transfer_reference.is_empty() {
        return Ok(invalid());
    }
    let reason = input.reason.trim();
    let reference = input.transfer_reference.trim();
    if reason.is_empty() || reference.is_empty() || reason.len() > 2000 || reference.len() > 255 {
        return Err(Error(
            StatusCode::BAD_REQUEST,
            "reason and transfer_reference are required (maximum 2000 and 255 characters)",
        ));
    }
    let mut tx = s.db.begin().await.map_err(|_| FAILED)?;
    // Take the subscription lock before the transaction, as in activation.
    let sub: Option<Uuid> =
        sqlx::query_scalar("SELECT subscription_id FROM transactions WHERE id=$1 AND tenant_id=$2 AND deleted_at IS NULL")
            .bind(id)
            .bind(tenant)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| FAILED)?
            .ok_or(MISSING)?;
    if let Some(sub) = sub {
        sqlx::query("SELECT id FROM subscriptions WHERE id=$1 AND tenant_id=$2 FOR UPDATE")
            .bind(sub)
            .bind(tenant)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| FAILED)?
            .ok_or(MISSING)?;
    }
    let status: String = sqlx::query_scalar(
        "SELECT status FROM transactions WHERE id=$1 AND tenant_id=$2 AND deleted_at IS NULL FOR UPDATE",
    )
    .bind(id)
    .bind(tenant)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| FAILED)?
    .ok_or(MISSING)?;
    if status == "paid" {
        if let Some(sub) = sub {
            sqlx::query("UPDATE subscriptions SET status='cancelled',updated_at=now() WHERE id=$1 AND tenant_id=$2").bind(sub).bind(tenant).execute(&mut *tx).await.map_err(|_|FAILED)?;
            sqlx::query("UPDATE subscription_lifecycle_reconciliations SET status='active',next_attempt_at=NULL,last_error=NULL,updated_at=now() WHERE subscription_id=$1").bind(sub).execute(&mut *tx).await.map_err(|_|FAILED)?;
            sqlx::query("UPDATE transactions SET status='cancelled',updated_at=now() WHERE subscription_id=$1 AND deleted_at IS NULL AND status IN ('pending','creating','failed','expired')").bind(sub).execute(&mut *tx).await.map_err(|_|FAILED)?;
        }
        sqlx::query("DELETE FROM payment_reconciliations WHERE transaction_id=$1 AND kind='activation' AND status='pending'").bind(id).execute(&mut *tx).await.map_err(|_|FAILED)?;
        sqlx::query("UPDATE transactions SET status='refunded',updated_at=now() WHERE id=$1 AND tenant_id=$2").bind(id).bind(tenant).execute(&mut *tx).await.map_err(|_|FAILED)?;
        sqlx::query("INSERT INTO transaction_refunds(transaction_id,tenant_id,actor_id,reason,transfer_reference,next_attempt_at) VALUES($1,$2,$3,$4,$5,now())").bind(id).bind(tenant).bind(actor).bind(reason).bind(reference).execute(&mut *tx).await.map_err(|_|FAILED)?;
    } else if status != "refunded" {
        return Err(Error(
            StatusCode::CONFLICT,
            "Only paid transactions can be refunded",
        ));
    }
    let data:Value=sqlx::query_scalar("SELECT jsonb_strip_nulls(to_jsonb(r)) FROM transaction_refunds r WHERE transaction_id=$1 AND tenant_id=$2").bind(id).bind(tenant).fetch_optional(&mut *tx).await.map_err(|_|FAILED)?.ok_or(MISSING)?;
    tx.commit().await.map_err(|_| FAILED)?;
    Ok(success("Refund recorded", data))
}
fn invalid() -> Response {
    json_response(
        StatusCode::BAD_REQUEST,
        json!({"status":"error","message":BAD.1}),
    )
}
