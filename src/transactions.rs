use crate::{
    Error, Result,
    auth::Scope,
    query::{self, Filters, Params},
};
use axum::{
    body::Body,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use sqlx::{PgPool, QueryBuilder, Row, postgres::PgRow};
use time::{OffsetDateTime, PrimitiveDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

// Explicit projection keeps internal billing fields out of the API.
pub(crate) const SELECT:&str="SELECT t.id, t.merchant_order_id, t.tenant_id, t.parent_id, t.student_id,
    t.enrollment_id, t.voucher_id, t.subtotal_amount, t.discount_amount, t.gross_amount,
    t.platform_fee, t.payment_gateway_fee, t.net_amount, t.platform_fee_policy_version,
    t.platform_fee_percent_bps, t.platform_fee_fixed, t.currency, t.status, t.payment_gateway_provider,
    t.payment_intent_id, t.checkout_session_url, t.payment_method, t.va_number, t.qr_string, t.app_url,
    t.invoice_expires_at, t.expired_at, t.paid_at, t.created_at, t.updated_at,
    r.status AS reconciliation_status, r.kind AS reconciliation_kind,
    r.attempt_count AS reconciliation_attempts, r.last_error AS reconciliation_last_error,
    r.next_attempt_at AS reconciliation_next_attempt_at
    FROM transactions t LEFT JOIN payment_reconciliations r ON r.transaction_id=t.id";

pub fn timestamp(value: PrimitiveDateTime) -> String {
    value
        .assume_utc()
        .format(&Rfc3339)
        .expect("UTC database timestamp")
}

pub(crate) fn response(row: PgRow) -> std::result::Result<Value, sqlx::Error> {
    let status: String = row.try_get("status")?;
    let expires: Option<PrimitiveDateTime> = row.try_get("invoice_expires_at")?;
    let payable =
        status == "pending" && expires.is_none_or(|v| v.assume_utc() > OffsetDateTime::now_utc());
    let mut data = json!({"status":status});
    for key in [
        "id",
        "merchant_order_id",
        "tenant_id",
        "parent_id",
        "student_id",
        "enrollment_id",
        "voucher_id",
        "subtotal_amount",
        "discount_amount",
        "gross_amount",
        "platform_fee",
        "payment_gateway_fee",
        "net_amount",
        "platform_fee_policy_version",
        "platform_fee_percent_bps",
        "platform_fee_fixed",
        "currency",
        "payment_gateway_provider",
        "invoice_expires_at",
        "expired_at",
        "paid_at",
        "created_at",
        "updated_at",
        "reconciliation_status",
        "reconciliation_kind",
        "reconciliation_attempts",
        "reconciliation_last_error",
        "reconciliation_next_attempt_at",
    ] {
        let value = match key {
            "id" | "tenant_id" | "parent_id" | "student_id" | "enrollment_id" | "voucher_id" => {
                json!(row.try_get::<Option<Uuid>, _>(key)?)
            }
            "subtotal_amount"
            | "discount_amount"
            | "gross_amount"
            | "platform_fee"
            | "payment_gateway_fee"
            | "net_amount"
            | "platform_fee_policy_version"
            | "platform_fee_percent_bps"
            | "platform_fee_fixed" => json!(row.try_get::<Option<i64>, _>(key)?),
            "reconciliation_attempts" => {
                json!(row.try_get::<Option<i32>, _>(key)?.filter(|n| *n != 0))
            }
            "created_at"
            | "updated_at"
            | "paid_at"
            | "invoice_expires_at"
            | "expired_at"
            | "reconciliation_next_attempt_at" => json!(
                row.try_get::<Option<PrimitiveDateTime>, _>(key)?
                    .map(timestamp)
            ),
            "reconciliation_status" => json!(row.try_get::<Option<String>, _>(key)?.map(|s| {
                if matches!(s.as_str(), "pending" | "processing") {
                    "reconciling".into()
                } else {
                    s
                }
            })),
            _ => json!(
                row.try_get::<Option<String>, _>(key)?
                    .filter(|s| !s.is_empty())
            ),
        };
        if !value.is_null() {
            data[key] = value;
        }
    }
    if payable {
        for key in [
            "payment_intent_id",
            "checkout_session_url",
            "payment_method",
            "va_number",
            "qr_string",
            "app_url",
        ] {
            if !matches!(key, "payment_intent_id" | "checkout_session_url")
                && data["checkout_session_url"].is_null()
            {
                break;
            }
            if let Some(value) = row
                .try_get::<Option<String>, _>(key)?
                .filter(|s| !s.is_empty())
            {
                data[key] = json!(value);
            }
        }
    }
    Ok(data)
}

pub async fn detail(db: &PgPool, scope: &Scope, id: &str) -> Result<Value> {
    let id = Uuid::parse_str(id)
        .map_err(|_| Error(StatusCode::BAD_REQUEST, "Invalid transaction ID"))?;
    let mut query = QueryBuilder::new(SELECT);
    query::scoped(&mut query, scope);
    query.push(" AND t.id = ").push_bind(id);
    let row = query
        .build()
        .fetch_optional(db)
        .await
        .map_err(|_| FETCH)?
        .ok_or(Error(StatusCode::NOT_FOUND, "Transaction not found"))?;
    response(row).map_err(|_| FETCH)
}
const FETCH: Error = Error(
    StatusCode::INTERNAL_SERVER_ERROR,
    "Failed to fetch transactions",
);

pub async fn list(db: &PgPool, scope: &Scope, params: &Params) -> Result<Value> {
    let filters = params.filters(false)?;
    let page = params.page()?;
    let mut count = QueryBuilder::new("SELECT count(*) FROM transactions t");
    filters.apply(&mut count, scope);
    let total = count
        .build_query_scalar()
        .fetch_one(db)
        .await
        .map_err(|_| FETCH)?;
    let mut query = QueryBuilder::new(SELECT);
    filters.apply(&mut query, scope);
    query
        .push(" ORDER BY t.created_at DESC LIMIT ")
        .push_bind(page.size)
        .push(" OFFSET ")
        .push_bind(page.offset());
    let rows = query.build().fetch_all(db).await.map_err(|_| FETCH)?;
    let items = rows
        .into_iter()
        .map(response)
        .collect::<std::result::Result<_, _>>()
        .map_err(|_| FETCH)?;
    Ok(page.response(items, total))
}

pub async fn summary(db: &PgPool, tenant: Uuid, params: &Params) -> Result<Value> {
    let (from, to) = params.range("from", "to", "Invalid sales summary range")?;
    let totals = sqlx::query_scalar::<_, Value>(
        "SELECT jsonb_build_object('currency',currency,'transaction_count',count(*),
        'gross_amount',sum(gross_amount)::bigint,'net_amount',sum(net_amount)::bigint)
        FROM transactions WHERE tenant_id=$1 AND deleted_at IS NULL AND status='paid'
        AND paid_at >= $2 AND paid_at < $3::date + 1 GROUP BY currency ORDER BY currency",
    )
    .bind(tenant)
    .bind(from)
    .bind(to)
    .fetch_all(db)
    .await
    .map_err(|_| {
        Error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to fetch sales summary",
        )
    })?;
    Ok(json!({"from":from.to_string(),"to":to.to_string(),"totals":totals}))
}

const HEADER: &str = "order_id,created_at,paid_at,status,student_id,enrollment_id,currency,subtotal,discount,gross,platform_fee,gateway_fee,net\n";
fn cell(value: &str) -> String {
    let safe = if value.starts_with(['=', '+', '-', '@']) {
        format!("'{value}")
    } else {
        value.to_owned()
    };
    if safe.contains([',', '"', '\n', '\r'])
        || safe.starts_with(char::is_whitespace)
        || safe == "\\."
    {
        format!("\"{}\"", safe.replace('"', "\"\""))
    } else {
        safe
    }
}

fn csv(row: PgRow) -> std::result::Result<String, sqlx::Error> {
    let date = |key| -> std::result::Result<String, sqlx::Error> {
        Ok(row
            .try_get::<Option<PrimitiveDateTime>, _>(key)?
            .map(|v| {
                timestamp(v)
                    .split('.')
                    .next()
                    .unwrap()
                    .trim_end_matches('Z')
                    .to_owned()
                    + "Z"
            })
            .unwrap_or_default())
    };
    let mut fields = vec![
        row.try_get::<String, _>("merchant_order_id")?,
        date("created_at")?,
        date("paid_at")?,
        row.try_get("status")?,
        row.try_get::<Uuid, _>("student_id")?.to_string(),
        row.try_get::<Uuid, _>("enrollment_id")?.to_string(),
        row.try_get("currency")?,
    ];
    for key in [
        "subtotal_amount",
        "discount_amount",
        "gross_amount",
        "platform_fee",
        "payment_gateway_fee",
        "net_amount",
    ] {
        fields.push(row.try_get::<i64, _>(key)?.to_string());
    }
    Ok(fields.iter().map(|s| cell(s)).collect::<Vec<_>>().join(",") + "\n")
}

const BATCH: i64 = 500;
async fn batch(
    db: &PgPool,
    scope: &Scope,
    filters: &Filters,
    offset: i64,
) -> std::result::Result<(String, bool), sqlx::Error> {
    let mut query=QueryBuilder::new("SELECT merchant_order_id,created_at,paid_at,status,student_id,enrollment_id,currency,
        subtotal_amount,discount_amount,gross_amount,platform_fee,payment_gateway_fee,net_amount FROM transactions t");
    filters.apply(&mut query, scope);
    query
        .push(" ORDER BY t.")
        .push(filters.column)
        .push(" ASC NULLS LAST, t.id ASC LIMIT ")
        .push_bind(BATCH)
        .push(" OFFSET ")
        .push_bind(offset);
    let rows = query.build().fetch_all(db).await?;
    let more = rows.len() == BATCH as usize;
    let mut body = String::new();
    for row in rows {
        body.push_str(&csv(row)?);
    }
    Ok((body, more))
}

pub async fn export(db: PgPool, scope: Scope, params: &Params) -> Result<Response> {
    let filters = params.filters(true)?;
    let filename = format!(
        "attachment; filename=\"transactions-{}_to_{}.csv\"",
        filters.from.unwrap(),
        filters.to.unwrap()
    );
    let (first, more) = batch(&db, &scope, &filters, 0).await.map_err(|_| {
        Error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to export transactions",
        )
    })?;
    let stream = futures_util::stream::unfold(
        (
            db,
            scope,
            filters,
            0,
            Some((HEADER.to_owned() + &first, more)),
        ),
        |(db, scope, filters, offset, initial)| async move {
            let result = match initial {
                Some(item) => Ok(item),
                None if offset > 0 => batch(&db, &scope, &filters, offset).await,
                None => return None,
            };
            match result {
                Ok((text, more)) if !text.is_empty() => Some((
                    Ok(text),
                    (
                        db,
                        scope,
                        filters,
                        if more { offset + BATCH } else { 0 },
                        None,
                    ),
                )),
                Ok(_) => None,
                Err(e) => Some((Err(e), (db, scope, filters, 0, None))),
            }
        },
    );
    Ok((
        [
            (header::CONTENT_TYPE, "text/csv; charset=utf-8".to_owned()),
            (header::CONTENT_DISPOSITION, filename),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn csv_escaping() {
        assert_eq!(cell("=a,\"b\""), "\"'=a,\"\"b\"\"\"");
        assert_eq!(cell("-42"), "'-42");
        assert_eq!(cell("+cmd"), "'+cmd");
        assert_eq!(cell("@SUM(1)"), "'@SUM(1)");
        assert_eq!(cell(" a"), "\" a\"");
        assert_eq!(cell("\\."), "\"\\.\"");
        assert_eq!(cell("line1\nline2"), "\"line1\nline2\"");
        assert_eq!(cell("normal"), "normal");
        assert_eq!(cell(""), "");
    }

    #[test]
    fn timestamp_formats_utc_rfc3339() {
        let dt = time::macros::datetime!(2026-05-01 08:30:45);
        assert_eq!(timestamp(dt), "2026-05-01T08:30:45Z");
    }
}
