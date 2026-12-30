use crate::{operator::*, *};
use axum::{body::Bytes, routing::post};
use serde::{Deserialize, de::DeserializeOwned};
use sqlx::{PgConnection, postgres::PgRow};
use time::{OffsetDateTime, PrimitiveDateTime, format_description::well_known::Rfc3339};
mod refund;
mod withdrawal;

pub fn routes() -> Router<Service> {
    Router::new()
        .nest(
            "/api/v1/billing",
            Router::new()
                .route("/bank-accounts", post(create_account))
                .route(
                    "/bank-accounts/{id}",
                    axum::routing::patch(update_account).delete(delete_account),
                )
                .route("/bank-accounts/{id}/set-primary", post(promote))
                .route("/vouchers", post(create_voucher))
                .route(
                    "/vouchers/{id}",
                    axum::routing::patch(update_voucher).delete(delete_voucher),
                )
                .route("/withdrawals", post(withdrawal::request))
                .route(
                    "/withdrawals/{id}",
                    axum::routing::delete(withdrawal::cancel),
                )
                .route("/transactions/{id}/refund", post(refund::record)),
        )
        .route(
            "/api/v1/platform/withdrawals/{id}/paid",
            post(withdrawal::paid),
        )
        .route(
            "/api/v1/platform/withdrawals/{id}/reject",
            post(withdrawal::reject),
        )
}
fn parse<T: DeserializeOwned>(body: &Bytes, invalid: Error) -> Result<T> {
    serde_json::from_slice(body).map_err(|_| invalid)
}
fn created(message: &str, data: Value) -> Response {
    json_response(
        StatusCode::CREATED,
        json!({"status":"success","message":message,"data":data}),
    )
}
const ACCOUNT: Error = Error(
    StatusCode::INTERNAL_SERVER_ERROR,
    "Failed to manage bank account",
);
const BAD_ACCOUNT: Error = Error(StatusCode::BAD_REQUEST, "Invalid bank account request");
const MISSING: Error = Error(StatusCode::NOT_FOUND, "Bank account not found");
const BAD_VOUCHER: Error = Error(StatusCode::BAD_REQUEST, "Invalid voucher request");
const USED: Error = Error(
    StatusCode::CONFLICT,
    "Voucher has been used and can only be deactivated",
);
const DUPLICATE: Error = Error(StatusCode::CONFLICT, "Voucher code already exists");
fn write_error(err: sqlx::Error, conflict: Error, other: Error) -> Error {
    if err
        .as_database_error()
        .is_some_and(|e| e.is_unique_violation())
    {
        conflict
    } else {
        other
    }
}

#[derive(Deserialize, Default)]
struct Bank {
    bank_code: Option<String>,
    account_number: Option<String>,
    account_name: Option<String>,
    is_primary: Option<bool>,
}
fn field(input: Option<String>, row: Option<&PgRow>, key: &str) -> Result<String> {
    match input {
        Some(s) if !s.trim().is_empty() && s.chars().count() <= 255 => Ok(s.trim().into()),
        None => row.map(|r| r.get(key)).ok_or(BAD_ACCOUNT),
        _ => Err(BAD_ACCOUNT),
    }
}
async fn bank(
    service: &Service,
    tenant: Uuid,
    target: Option<Uuid>,
    input: Bank,
) -> Result<Response> {
    let mut tx = service.db.begin().await.map_err(|_| ACCOUNT)?;
    // Serialize first-account creation and promotions even when the tenant has no rows.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,1))")
        .bind(tenant.to_string())
        .execute(&mut *tx)
        .await
        .map_err(|_| ACCOUNT)?;
    let row = if let Some(id) = target {
        Some(sqlx::query("SELECT * FROM bank_accounts WHERE tenant_id=$1 AND id=$2 AND deleted_at IS NULL FOR UPDATE")
 .bind(tenant).bind(id).fetch_optional(&mut *tx).await.map_err(|_|ACCOUNT)?.ok_or(MISSING)?)
    } else {
        None
    };
    let code = field(input.bank_code, row.as_ref(), "bank_code")?;
    let number = field(input.account_number, row.as_ref(), "account_number")?;
    let name = field(input.account_name, row.as_ref(), "account_name")?;
    let primary = if let Some(r) = &row {
        input.is_primary.unwrap_or_else(|| r.get("is_primary"))
    } else {
        input.is_primary.unwrap_or(false)||!sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM bank_accounts WHERE tenant_id=$1 AND is_primary AND deleted_at IS NULL)").bind(tenant).fetch_one(&mut *tx).await.map_err(|_|ACCOUNT)?
    };
    if primary {
        sqlx::query("UPDATE bank_accounts SET is_primary=false WHERE tenant_id=$1 AND deleted_at IS NULL AND is_primary").bind(tenant).execute(&mut *tx).await.map_err(|_|ACCOUNT)?;
    }
    let query = if target.is_some() {
        "UPDATE bank_accounts SET bank_code=$1,account_number=$2,account_name=$3,is_primary=$4 WHERE tenant_id=$5 AND id=$6 RETURNING *"
    } else {
        "INSERT INTO bank_accounts(bank_code,account_number,account_name,is_primary,tenant_id,id) VALUES($1,$2,$3,$4,$5,$6) RETURNING *"
    };
    let row = sqlx::query(query)
        .bind(code)
        .bind(number)
        .bind(name)
        .bind(primary)
        .bind(tenant)
        .bind(target.unwrap_or_else(Uuid::new_v4))
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| {
            write_error(
                e,
                Error(
                    StatusCode::CONFLICT,
                    "Primary account conflict, please retry",
                ),
                ACCOUNT,
            )
        })?;
    tx.commit().await.map_err(|_| ACCOUNT)?;
    let data = account(row);
    Ok(if target.is_none() {
        created("Bank account created successfully", data)
    } else if input.is_primary == Some(true) {
        success("Primary bank account updated successfully", data)
    } else {
        success("Bank account updated successfully", data)
    })
}
async fn create_account(State(s): State<Service>, h: HeaderMap, b: Bytes) -> Result<Response> {
    let tenant = tenant(&s, &h, "billing:withdraw").await?;
    bank(&s, tenant, None, parse(&b, BAD_ACCOUNT)?).await
}
async fn update_account(
    State(s): State<Service>,
    h: HeaderMap,
    Path(raw): Path<String>,
    b: Bytes,
) -> Result<Response> {
    let tenant = tenant(&s, &h, "billing:withdraw").await?;
    let id = id(&raw, "Invalid bank account ID")?;
    let mut input: Bank = parse(&b, BAD_ACCOUNT)?;
    if input.bank_code.is_none() && input.account_number.is_none() && input.account_name.is_none() {
        return Err(BAD_ACCOUNT);
    }
    input.is_primary = None;
    bank(&s, tenant, Some(id), input).await
}
async fn promote(
    State(s): State<Service>,
    h: HeaderMap,
    Path(raw): Path<String>,
) -> Result<Response> {
    let tenant = tenant(&s, &h, "billing:withdraw").await?;
    bank(
        &s,
        tenant,
        Some(id(&raw, "Invalid bank account ID")?),
        Bank {
            is_primary: Some(true),
            ..Default::default()
        },
    )
    .await
}
async fn delete_account(
    State(s): State<Service>,
    h: HeaderMap,
    Path(raw): Path<String>,
) -> Result<Response> {
    let tenant = tenant(&s, &h, "billing:withdraw").await?;
    let id = id(&raw, "Invalid bank account ID")?;
    let mut tx = s.db.begin().await.map_err(|_| ACCOUNT)?;
    sqlx::query("SELECT id FROM bank_accounts WHERE tenant_id=$1 AND id=$2 AND deleted_at IS NULL FOR UPDATE").bind(tenant).bind(id).fetch_optional(&mut *tx).await.map_err(|_|ACCOUNT)?.ok_or(MISSING)?;
    if sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM withdrawals WHERE bank_account_id=$1 AND status IN ('requested','processing'))").bind(id).fetch_one(&mut *tx).await.map_err(|_|ACCOUNT)?{
 return Err(Error(StatusCode::CONFLICT,"Bank account is referenced by an active withdrawal"))
 }
    sqlx::query("UPDATE bank_accounts SET deleted_at=now() WHERE tenant_id=$1 AND id=$2")
        .bind(tenant)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ACCOUNT)?;
    tx.commit().await.map_err(|_| ACCOUNT)?;
    Ok(success("Bank account deleted successfully", Value::Null))
}

#[derive(Deserialize)]
struct Voucher {
    code: Option<String>,
    discount_type: Option<String>,
    discount_value: Option<f64>,
    max_discount_amount: Option<i64>,
    min_transaction_amount: Option<i64>,
    max_uses: Option<i32>,
    valid_from: Option<String>,
    valid_until: Option<String>,
    is_active: Option<bool>,
}
fn date(
    input: Option<String>,
    old: Option<PrimitiveDateTime>,
) -> Result<Option<PrimitiveDateTime>> {
    let Some(raw) = input else { return Ok(old) };
    let t = OffsetDateTime::parse(&raw, &Rfc3339)
        .map_err(|_| BAD_VOUCHER)?
        .to_utc();
    Ok(Some(PrimitiveDateTime::new(t.date(), t.time())))
}
async fn save_voucher(
    conn: &mut PgConnection,
    tenant: Uuid,
    target: Option<Uuid>,
    input: Voucher,
) -> Result<PgRow> {
    if input.code.is_some() {
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))")
            .bind(tenant.to_string())
            .execute(&mut *conn)
            .await
            .map_err(|_| VOUCHER_ERROR)?;
    }
    let row = if let Some(id) = target {
        Some(
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "{VOUCHER}$1 AND id=$2 FOR UPDATE"
            )))
            .bind(tenant)
            .bind(id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|_| VOUCHER_ERROR)?
            .ok_or(Error(StatusCode::NOT_FOUND, "Voucher not found"))?,
        )
    } else {
        None
    };
    let old = row.as_ref();
    let code = input
        .code
        .as_ref()
        .map(|s| s.trim().to_uppercase())
        .or_else(|| old.map(|r| r.get("code")))
        .ok_or(BAD_VOUCHER)?;
    let kind = input
        .discount_type
        .or_else(|| old.map(|r| r.get("discount_type")))
        .ok_or(BAD_VOUCHER)?;
    let value = input
        .discount_value
        .or_else(|| old.map(|r| r.get("discount_value")))
        .ok_or(BAD_VOUCHER)?;
    let max = input
        .max_discount_amount
        .or_else(|| old.and_then(|r| r.get("max_discount_amount")));
    let min = input
        .min_transaction_amount
        .or_else(|| old.map(|r| r.get("min_transaction_amount")))
        .unwrap_or_default();
    let uses = input
        .max_uses
        .or_else(|| old.and_then(|r| r.get("max_uses")));
    let current: i32 = old.map(|r| r.get("current_uses")).unwrap_or_default();
    let from = date(input.valid_from, old.and_then(|r| r.get("valid_from")))?;
    let until = date(input.valid_until, old.and_then(|r| r.get("valid_until")))?;
    let active = input
        .is_active
        .or_else(|| old.map(|r| r.get("is_active")))
        .unwrap_or(true);
    if code.trim().is_empty()
        || code.chars().count() > 255
        || min < 0
        || current < 0
        || max.is_some_and(|v| v <= 0)
        || uses.is_some_and(|u| u <= 0 || u < current)
        || from.zip(until).is_some_and(|(a, b)| a > b)
        || !match kind.as_str() {
            "percentage" => (1.0..=100.0).contains(&value),
            "fixed_amount" => value > 0.0,
            _ => false,
        }
    {
        return Err(BAD_VOUCHER);
    }
    let id = target.unwrap_or_else(Uuid::new_v4);
    if input.code.is_some() && sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM vouchers WHERE tenant_id=$1 AND id<>$2 AND lower(code)=lower($3) AND deleted_at IS NULL)").bind(tenant).bind(id).bind(&code).fetch_one(&mut *conn).await.map_err(|_|VOUCHER_ERROR)?{return Err(DUPLICATE)}
    let query = if target.is_some() {
        "UPDATE vouchers SET code=$1,discount_type=$2,discount_value=$3,max_discount_amount=$4,min_transaction_amount=$5,max_uses=$6,valid_from=$7,valid_until=$8,is_active=$9,updated_at=now() WHERE tenant_id=$10 AND id=$11"
    } else {
        "INSERT INTO vouchers(code,discount_type,discount_value,max_discount_amount,min_transaction_amount,max_uses,valid_from,valid_until,is_active,tenant_id,id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)"
    };
    sqlx::query(query)
        .bind(code)
        .bind(kind)
        .bind(value)
        .bind(max)
        .bind(min)
        .bind(uses)
        .bind(from)
        .bind(until)
        .bind(active)
        .bind(tenant)
        .bind(id)
        .execute(&mut *conn)
        .await
        .map_err(|e| write_error(e, DUPLICATE, VOUCHER_ERROR))?;
    sqlx::query(sqlx::AssertSqlSafe(format!("{VOUCHER}$1 AND id=$2")))
        .bind(tenant)
        .bind(id)
        .fetch_one(conn)
        .await
        .map_err(|_| VOUCHER_ERROR)
}
async fn create_voucher(State(s): State<Service>, h: HeaderMap, b: Bytes) -> Result<Response> {
    let tenant = tenant(&s, &h, "voucher:create").await?;
    let mut tx = s.db.begin().await.map_err(|_| VOUCHER_ERROR)?;
    let row = save_voucher(&mut tx, tenant, None, parse(&b, BAD_VOUCHER)?).await?;
    tx.commit().await.map_err(|_| VOUCHER_ERROR)?;
    Ok(created("Voucher created successfully", voucher_row(row)))
}
async fn update_voucher(
    State(s): State<Service>,
    h: HeaderMap,
    Path(raw): Path<String>,
    b: Bytes,
) -> Result<Response> {
    let tenant = tenant(&s, &h, "voucher:update").await?;
    let id = id(&raw, "Invalid voucher ID")?;
    let input: Voucher = parse(&b, BAD_VOUCHER)?;
    if input.code.is_none()
        && input.discount_type.is_none()
        && input.discount_value.is_none()
        && input.min_transaction_amount.is_none()
        && input.max_discount_amount.is_none()
        && input.max_uses.is_none()
        && input.valid_from.is_none()
        && input.valid_until.is_none()
        && input.is_active.is_none()
    {
        return Err(BAD_VOUCHER);
    }
    let mut tx = s.db.begin().await.map_err(|_| VOUCHER_ERROR)?;
    let row = save_voucher(&mut tx, tenant, Some(id), input).await?;
    tx.commit().await.map_err(|_| VOUCHER_ERROR)?;
    Ok(success("Voucher updated successfully", voucher_row(row)))
}
async fn delete_voucher(
    State(s): State<Service>,
    h: HeaderMap,
    Path(raw): Path<String>,
) -> Result<Response> {
    let tenant = tenant(&s, &h, "voucher:delete").await?;
    let id = id(&raw, "Invalid voucher ID")?;
    let mut tx = s.db.begin().await.map_err(|_| VOUCHER_ERROR)?;
    let uses=sqlx::query_scalar::<_,i32>("SELECT current_uses FROM vouchers WHERE tenant_id=$1 AND id=$2 AND deleted_at IS NULL FOR UPDATE").bind(tenant).bind(id).fetch_optional(&mut *tx).await.map_err(|_|VOUCHER_ERROR)?.ok_or(Error(StatusCode::NOT_FOUND,"Voucher not found"))?;
    if uses > 0 {
        return Err(USED);
    }
    sqlx::query("UPDATE vouchers SET deleted_at=now() WHERE tenant_id=$1 AND id=$2")
        .bind(tenant)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(|_| VOUCHER_ERROR)?;
    tx.commit().await.map_err(|_| VOUCHER_ERROR)?;
    Ok(success("Voucher deleted successfully", Value::Null))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_trims_and_rejects_empty_or_oversized() {
        assert_eq!(
            field(Some(" BCA ".into()), None, "bank_code")
                .ok()
                .as_deref(),
            Some("BCA")
        );
        assert!(field(Some("   ".into()), None, "bank_code").is_err());
        assert!(field(Some("a".repeat(256)), None, "bank_code").is_err());
        assert!(field(None, None, "bank_code").is_err());
    }

    #[test]
    fn date_parses_rfc3339_utc_and_rejects_invalid() {
        let parsed = date(Some("2026-06-15T10:30:00+07:00".into()), None)
            .unwrap()
            .unwrap();
        assert_eq!(parsed, time::macros::datetime!(2026-06-15 03:30:00));
        assert!(date(None, None).unwrap().is_none());
        assert!(date(Some("2026-06-15".into()), None).is_err());
    }

    #[test]
    fn parse_deserializes_valid_and_rejects_malformed_json() {
        let ok: Bank = parse(&Bytes::from_static(br#"{"bank_code":"BCA"}"#), BAD_ACCOUNT).unwrap();
        assert_eq!(ok.bank_code.as_deref(), Some("BCA"));
        assert!(parse::<Bank>(&Bytes::from_static(b"{"), BAD_ACCOUNT).is_err());
    }
}
