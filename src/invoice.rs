mod callback;
mod checkout;
mod provider;
mod workers;
use crate::{Error, Result, Service, json_response, operator, success, transactions};
use axum::{
    Json, Router,
    extract::{Extension, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{PgConnection, QueryBuilder, Row};
use std::sync::Arc;
use uuid::Uuid;
pub use workers::Workers;

const FAILED: Error = Error(
    StatusCode::INTERNAL_SERVER_ERROR,
    "Failed to generate subscription payment",
);
const INVALID: Error = Error(StatusCode::BAD_REQUEST, "Invalid request payload");
const VOUCHER: Error = Error(
    StatusCode::UNPROCESSABLE_ENTITY,
    "Voucher tidak dapat digunakan. Silakan checkout ulang tanpa voucher.",
);
const FEE: Error = Error(
    StatusCode::SERVICE_UNAVAILABLE,
    "Platform fee policy is unavailable",
);
const EXCEEDS: Error = Error(
    StatusCode::UNPROCESSABLE_ENTITY,
    "Biaya platform melebihi jumlah pembayaran",
);

fn failure(error: Error) -> Response {
    let mut body = json!({"status":"error","message":error.1,"data":null});
    let code = match error.1 {
        "Voucher tidak dapat digunakan. Silakan checkout ulang tanpa voucher." => {
            Some("voucher_rejected")
        }
        "Platform fee policy is unavailable" => Some("platform_fee_policy_unavailable"),
        "Biaya platform melebihi jumlah pembayaran" => Some("platform_fee_exceeds_gross"),
        _ => None,
    };
    if let Some(code) = code {
        body["code"] = json!(code);
    }
    json_response(error.0, body)
}

pub(super) fn application(
    service: Service,
) -> std::result::Result<(Router, Workers), &'static str> {
    let provider = Arc::new(provider::Settings::load()?);
    let workers = Workers::new(service.clone(), provider.clone());
    let app = Router::new()
        .route("/api/v1/billing/webhooks/duitku", post(callback::webhook))
        .nest(
            "/internal/billing",
            Router::new()
                .route("/reconciliations/requeue", post(callback::requeue))
                .route("/transactions", post(generate))
                .route("/transactions/cancel", post(cancel))
                .route("/transactions/instructions", post(instructions))
                .route("/vouchers/preview", post(preview))
                .route("/private-request-invoice", post(proof)),
        )
        .layer(Extension(provider))
        .merge(crate::read_routes())
        .merge(crate::finance::routes())
        .with_state(service);
    Ok((app, workers))
}

#[derive(Deserialize)]
struct Preview {
    tenant_id: Uuid,
    subtotal_amount: i64,
    voucher_code: String,
}

async fn discount(
    conn: &mut PgConnection,
    tenant: Uuid,
    code: &str,
    subtotal: i64,
    reserve: bool,
) -> Result<(Uuid, i64)> {
    let code = code.trim().to_uppercase();
    if code.is_empty() || code.chars().count() > 255 {
        return Err(VOUCHER);
    }
    let mut query = QueryBuilder::new(
        "SELECT id,discount_type,(discount_value*100)::bigint AS units,max_discount_amount
        FROM vouchers WHERE deleted_at IS NULL AND is_active AND tenant_id=",
    );
    query.push_bind(tenant).push(" AND lower(code)=lower(").push_bind(code)
        .push(") AND min_transaction_amount BETWEEN 0 AND ").push_bind(subtotal)
        .push(" AND (max_uses IS NULL OR current_uses<max_uses) AND (valid_from IS NULL OR valid_from<=now())
        AND (valid_until IS NULL OR valid_until>=now()) ORDER BY id LIMIT 1");
    if reserve {
        query.push(" FOR UPDATE");
    }
    let row = query
        .build()
        .fetch_optional(&mut *conn)
        .await
        .map_err(|_| FAILED)?
        .ok_or(VOUCHER)?;
    let id = row.get::<Uuid, _>("id");
    let units = row.get::<i64, _>("units");
    let discount = match row.get::<String, _>("discount_type").as_str() {
        "percentage" if (100..=10000).contains(&units) => {
            (i128::from(subtotal) * i128::from(units) / 10000) as i64
        }
        "fixed_amount" if units > 0 => units / 100,
        _ => return Err(VOUCHER),
    };
    let cap = row
        .get::<Option<i64>, _>("max_discount_amount")
        .unwrap_or(subtotal);
    if cap <= 0 {
        return Err(VOUCHER);
    }
    if reserve {
        sqlx::query("UPDATE vouchers SET current_uses=current_uses+1,updated_at=now() WHERE id=$1")
            .bind(id)
            .execute(conn)
            .await
            .map_err(|_| FAILED)?;
    }
    Ok((id, discount.min(cap).min(subtotal)))
}

async fn preview(
    State(service): State<Service>,
    headers: HeaderMap,
    payload: std::result::Result<Json<Preview>, JsonRejection>,
) -> Result<Response> {
    operator::internal(&service, &headers)?;
    let input = payload
        .ok()
        .map(|p| p.0)
        .filter(|p| !p.tenant_id.is_nil() && p.subtotal_amount > 0 && !p.voucher_code.is_empty())
        .ok_or(Error(
            StatusCode::BAD_REQUEST,
            "Invalid voucher preview request",
        ))?;
    let error = Error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Failed to preview voucher",
    );
    let mut connection = service.db.acquire().await.map_err(|_| error)?;
    Ok(
        match discount(
            &mut connection,
            input.tenant_id,
            &input.voucher_code,
            input.subtotal_amount,
            false,
        )
        .await
        {
            Ok((_, amount)) => json_response(
                StatusCode::OK,
                json!({"status":"success","data":{"discount_amount":amount,"gross_amount":input.subtotal_amount-amount}}),
            ),
            Err(e) if e.0 == StatusCode::UNPROCESSABLE_ENTITY => failure(e),
            Err(_) => return Err(error),
        },
    )
}

#[derive(Deserialize)]
struct Proof {
    transaction_id: Uuid,
    enrollment_id: Uuid,
    tenant_id: Uuid,
    parent_id: Uuid,
    student_id: Uuid,
}

async fn proof(
    State(service): State<Service>,
    headers: HeaderMap,
    payload: std::result::Result<Json<Proof>, JsonRejection>,
) -> Result<Response> {
    operator::internal(&service, &headers)?;
    let input = payload.ok().map(|p| p.0).filter(|p| {
        ![
            p.transaction_id,
            p.enrollment_id,
            p.tenant_id,
            p.parent_id,
            p.student_id,
        ]
        .iter()
        .any(Uuid::is_nil)
    });
    let reply = match input {
        None => json_response(
            StatusCode::BAD_REQUEST,
            json!({"status":"error","message":"Complete private request invoice scope required"}),
        ),
        Some(p) => {
            let row = sqlx::query(
                "SELECT status,checkout_session_url,invoice_expires_at FROM transactions
                WHERE id=$1 AND enrollment_id=$2 AND tenant_id=$3 AND parent_id=$4 AND student_id=$5
                AND private_schedule_request AND id=enrollment_id AND deleted_at IS NULL",
            )
            .bind(p.transaction_id)
            .bind(p.enrollment_id)
            .bind(p.tenant_id)
            .bind(p.parent_id)
            .bind(p.student_id)
            .fetch_optional(&service.db)
            .await;
            match row {
                Ok(Some(row)) => json_response(
                    StatusCode::OK,
                    json!({"status":"success","data":{
                        "id":p.transaction_id,"enrollment_id":p.enrollment_id,"tenant_id":p.tenant_id,"parent_id":p.parent_id,"student_id":p.student_id,
                        "status":row.get::<String,_>("status"),"checkout_session_url":row.get::<Option<String>,_>("checkout_session_url"),
                        "invoice_expires_at":row.get::<Option<time::PrimitiveDateTime>,_>("invoice_expires_at").map(transactions::timestamp)
                    }}),
                ),
                Ok(None) => json_response(
                    StatusCode::NOT_FOUND,
                    json!({"status":"error","message":"Private invoice not found"}),
                ),
                Err(_) => json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"status":"error","message":"Invoice unavailable"}),
                ),
            }
        }
    };
    Ok(([("cache-control", "no-store")], reply).into_response())
}

async fn instructions(
    State(service): State<Service>,
    headers: HeaderMap,
    payload: std::result::Result<Json<Proof>, JsonRejection>,
) -> Result<Response> {
    operator::internal(&service, &headers)?;
    let input = payload.ok().map(|p| p.0).filter(|p| {
        ![
            p.transaction_id,
            p.enrollment_id,
            p.tenant_id,
            p.parent_id,
            p.student_id,
        ]
        .iter()
        .any(Uuid::is_nil)
    });
    let reply = match input {
        None => json_response(
            StatusCode::BAD_REQUEST,
            json!({"status":"error","message":"Complete transaction instruction scope required"}),
        ),
        Some(p) => {
            let row = sqlx::query(
                "SELECT status,payment_method,va_number,qr_string,app_url,invoice_expires_at
                FROM transactions
                WHERE id=$1 AND enrollment_id=$2 AND tenant_id=$3 AND parent_id=$4 AND student_id=$5
                AND deleted_at IS NULL",
            )
            .bind(p.transaction_id)
            .bind(p.enrollment_id)
            .bind(p.tenant_id)
            .bind(p.parent_id)
            .bind(p.student_id)
            .fetch_optional(&service.db)
            .await;
            match row {
                Ok(Some(row)) => {
                    let status = row.get::<String, _>("status");
                    let expires =
                        row.get::<Option<time::PrimitiveDateTime>, _>("invoice_expires_at");
                    let payable = status == "pending"
                        && expires.is_none_or(|e| e.assume_utc() > time::OffsetDateTime::now_utc());
                    let mut data = json!({});
                    if payable {
                        for key in ["payment_method", "va_number", "qr_string", "app_url"] {
                            if let Some(value) =
                                row.get::<Option<String>, _>(key).filter(|s| !s.is_empty())
                            {
                                data[key] = json!(value);
                            }
                        }
                        if let Some(expires_at) = expires {
                            data["expires_at"] = json!(transactions::timestamp(expires_at));
                        }
                    }
                    json_response(StatusCode::OK, json!({"status":"success","data":data}))
                }
                Ok(None) => json_response(
                    StatusCode::NOT_FOUND,
                    json!({"status":"error","message":"Transaction not found"}),
                ),
                Err(_) => json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"status":"error","message":"Invoice unavailable"}),
                ),
            }
        }
    };
    Ok(([("cache-control", "no-store")], reply).into_response())
}

#[derive(Deserialize)]
struct Cancellation {
    enrollment_id: Uuid,
}
async fn cancel(
    State(service): State<Service>,
    headers: HeaderMap,
    payload: std::result::Result<Json<Cancellation>, JsonRejection>,
) -> Result<Response> {
    operator::internal(&service, &headers)?;
    let id = payload
        .ok()
        .map(|p| p.enrollment_id)
        .filter(|id| !id.is_nil())
        .ok_or(Error(
            StatusCode::BAD_REQUEST,
            "Invalid cancellation request",
        ))?;
    let error = Error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Failed to cancel transaction",
    );
    let mut tx = service.db.begin().await.map_err(|_| error)?;
    let row=sqlx::query("SELECT id,status FROM transactions WHERE enrollment_id=$1 AND deleted_at IS NULL ORDER BY created_at DESC,id LIMIT 1 FOR UPDATE")
        .bind(id).fetch_optional(&mut *tx).await.map_err(|_|error)?.ok_or(Error(StatusCode::NOT_FOUND,"Transaction not found"))?;
    let id = row.get::<Uuid, _>("id");
    let status = row.get::<String, _>("status");
    match status.as_str() {
        "cancelled" => (),
        "creating" | "pending" | "expired" | "failed" => {
            sqlx::query("UPDATE transactions SET status='cancelled',updated_at=now() WHERE id=$1")
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(|_| error)?;
            sqlx::query("INSERT INTO payment_reconciliations(transaction_id,enrollment_id,kind,status,next_attempt_at)
                SELECT id,enrollment_id,'release','pending',now() FROM transactions WHERE id=$1 ON CONFLICT(transaction_id) DO NOTHING")
                .bind(id).execute(&mut *tx).await.map_err(|_|error)?;
        }
        _ => {
            return Err(Error(
                StatusCode::CONFLICT,
                "Transaction can no longer be cancelled",
            ));
        }
    }
    let mut query = QueryBuilder::new(transactions::SELECT);
    query.push(" WHERE t.id=").push_bind(id);
    let row = query.build().fetch_one(&mut *tx).await.map_err(|_| error)?;
    let mut result = transactions::response(row).map_err(|_| error)?;
    // Go's already-cancelled branch returns the enrollment lookup without
    // the reconciliation join used by the first cancellation.
    if status == "cancelled" {
        let object = result.as_object_mut().expect("transaction response object");
        object.retain(|key, _| !key.starts_with("reconciliation_"));
    }
    tx.commit().await.map_err(|_| error)?;
    Ok(success("Transaction cancelled successfully", result))
}

#[derive(Deserialize)]
struct Request {
    tenant_id: Uuid,
    student_id: Uuid,
    class_id: Uuid,
    enrollment_id: Uuid,
    parent_id: Uuid,
    billing_cycle: String,
    subtotal_amount: i64,
    #[serde(default)]
    voucher_code: String,
    #[serde(default)]
    payment_gateway_fee: i64,
    #[serde(default)]
    voucher_id: Option<Uuid>,
    #[serde(default)]
    discount_amount: i64,
    #[serde(default)]
    platform_fee: i64,
    #[serde(default)]
    payment_method: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    sender_name: String,
    #[serde(default)]
    sender_email: String,
    #[serde(default)]
    sender_phone: String,
    #[serde(default)]
    private_schedule_request: bool,
}

async fn generate(
    State(service): State<Service>,
    Extension(settings): Extension<Arc<provider::Settings>>,
    headers: HeaderMap,
    payload: std::result::Result<Json<Request>, JsonRejection>,
) -> Result<Response> {
    operator::internal(&service, &headers)?;
    let mut req = payload.map_err(|_| INVALID)?.0;
    // Never trust the caller to select an accounting snapshot.
    req.voucher_id = None;
    if [
        req.tenant_id,
        req.class_id,
        req.enrollment_id,
        req.parent_id,
        req.student_id,
    ]
    .iter()
    .any(Uuid::is_nil)
        || req.subtotal_amount <= 0
        || req.discount_amount < 0
        || req.platform_fee < 0
        || req.payment_gateway_fee < 0
        || !matches!(
            req.billing_cycle.as_str(),
            "monthly" | "quarterly" | "yearly"
        )
        || (!req.sender_email.is_empty()
            && (!req.sender_email.contains('@')
                || req.sender_email.chars().any(char::is_whitespace)))
    {
        return Err(INVALID);
    }
    if req.payment_method.is_empty() {
        req.payment_method = "VC".into()
    }
    if !matches!(
        req.payment_method.as_str(),
        "VC" | "VA" | "BC" | "SP" | "NQ"
    ) {
        return Err(INVALID);
    }
    if req.private_schedule_request && !req.voucher_code.trim().is_empty() {
        return Ok(failure(VOUCHER));
    }
    let task = tokio::spawn(async move { checkout::issue(&service, &settings, &req).await });
    Ok(match task.await.map_err(|_| FAILED)? {
        Ok(result) => json_response(
            StatusCode::CREATED,
            json!({"status":"success","message":"Subscription payment generated successfully","data":result}),
        ),
        Err(error) => failure(error),
    })
}
