use crate::{
    Error, Result, Service, auth, json_response,
    query::{Page, Params},
    success, tenant,
    transactions::timestamp,
};
use axum::{
    Router,
    extract::{Path, RawQuery, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::get,
};
use serde_json::{Value, json};
use sqlx::{PgPool, QueryBuilder, Row, postgres::PgRow};
use time::PrimitiveDateTime;
use uuid::Uuid;

pub fn tenant_routes() -> Router<Service> {
    Router::new()
        .route("/bank-accounts", get(accounts))
        .route("/vouchers", get(vouchers))
        .route("/vouchers/{id}", get(voucher))
        .route("/withdrawals", get(withdrawals))
        .route("/withdrawals/{id}", get(withdrawal))
}

pub fn other_routes() -> Router<Service> {
    Router::new()
        .route("/api/v1/platform/withdrawals", get(platform))
        .route("/internal/billing/reconciliations", get(reconciliations))
        .route("/internal/billing/subscription-lifecycle", get(lifecycle))
}

fn mask(number: &str) -> String {
    let length = number.chars().count();
    if length <= 4 {
        return "****".into();
    }
    let mut value = "*".repeat(length - 4);
    value.extend(number.chars().skip(length - 4));
    value
}

pub(crate) fn account(r: PgRow) -> Value {
    json!({
        "id":r.get::<Uuid,_>("id"),"bank_code":r.get::<String,_>("bank_code"),
        "account_number":mask(r.get("account_number")),"account_name":r.get::<String,_>("account_name"),
        "is_primary":r.get::<bool,_>("is_primary"),"created_at":timestamp(r.get("created_at"))
    })
}
async fn accounts(State(service): State<Service>, headers: HeaderMap) -> Result<Response> {
    let id = tenant(&service, &headers, "billing:withdraw").await?;
    let error = Error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Failed to manage bank account",
    );
    let rows=sqlx::query("SELECT id,bank_code,account_number,account_name,is_primary,created_at
        FROM bank_accounts WHERE tenant_id=$1 AND deleted_at IS NULL ORDER BY is_primary DESC,created_at ASC")
        .bind(id).fetch_all(&service.db).await.map_err(|_|error)?;
    let items: Vec<_> = rows.into_iter().map(account).collect();
    Ok(success(
        "Bank accounts fetched successfully",
        json!({"items":items}),
    ))
}

pub(crate) const VOUCHER_ERROR: Error = Error(
    StatusCode::INTERNAL_SERVER_ERROR,
    "Failed to manage voucher",
);
pub(crate) const WITHDRAWAL_ERROR: Error = Error(
    StatusCode::INTERNAL_SERVER_ERROR,
    "Failed to process withdrawal",
);

pub(crate) const VOUCHER:&str="SELECT id,code,discount_type,discount_value::float8 AS discount_value,
    max_discount_amount,min_transaction_amount,max_uses,current_uses,valid_from,valid_until,is_active,
    created_at,updated_at FROM vouchers WHERE deleted_at IS NULL AND tenant_id=";
pub(crate) const WITHDRAWAL: &str =
    "SELECT id,tenant_id,amount,admin_fee,net_amount,status,bank_code_snapshot,
    account_number_snapshot,account_name_snapshot,requested_at,processed_at,cancelled_at,
    decided_by,decided_at,transfer_reference,reject_reason FROM withdrawals WHERE ";

fn dates(row: &PgRow, data: &mut Value, keys: &[&str]) {
    for &key in keys {
        if let Some(time) = row.get::<Option<PrimitiveDateTime>, _>(key) {
            data[key] = json!(timestamp(time));
        }
    }
}

pub(crate) fn voucher_row(row: PgRow) -> Value {
    let mut data = json!({
        "id":row.get::<Uuid,_>("id"),"code":row.get::<String,_>("code"),
        "discount_type":row.get::<String,_>("discount_type"),"discount_value":row.get::<f64,_>("discount_value"),
        "min_transaction_amount":row.get::<i64,_>("min_transaction_amount"),
        "current_uses":row.get::<i32,_>("current_uses"),"is_active":row.get::<bool,_>("is_active"),
        "created_at":timestamp(row.get("created_at")),"updated_at":timestamp(row.get("updated_at"))
    });
    if let Some(value) = row.get::<Option<i64>, _>("max_discount_amount") {
        data["max_discount_amount"] = json!(value);
    }
    if let Some(value) = row.get::<Option<i32>, _>("max_uses") {
        data["max_uses"] = json!(value);
    }
    dates(&row, &mut data, &["valid_from", "valid_until"]);
    data
}

pub(crate) fn withdrawal_row(row: PgRow, platform: bool) -> Value {
    let number = row.get::<String, _>("account_number_snapshot");
    let mut data = json!({
        "id":row.get::<Uuid,_>("id"),"amount":row.get::<i64,_>("amount"),
        "admin_fee":row.get::<i64,_>("admin_fee"),"net_amount":row.get::<i64,_>("net_amount"),
        "status":row.get::<String,_>("status"),"bank_code":row.get::<String,_>("bank_code_snapshot"),
        "account_name":row.get::<String,_>("account_name_snapshot"),
        "account_number":if platform{number}else{mask(&number)},
        "requested_at":timestamp(row.get("requested_at"))
    });
    if platform {
        data["tenant_id"] = json!(row.get::<Uuid, _>("tenant_id"));
    }
    if let Some(value) = row.get::<Option<Uuid>, _>("decided_by") {
        data["decided_by"] = json!(value);
    }
    for key in ["transfer_reference", "reject_reason"] {
        if let Some(value) = row.get::<Option<String>, _>(key) {
            data[key] = json!(value);
        }
    }
    dates(
        &row,
        &mut data,
        &["processed_at", "cancelled_at", "decided_at"],
    );
    data
}

pub(crate) fn id(raw: &str, message: &'static str) -> Result<Uuid> {
    Uuid::parse_str(raw)
        .ok()
        .filter(|id| !id.is_nil())
        .ok_or(Error(StatusCode::BAD_REQUEST, message))
}

async fn voucher(
    State(service): State<Service>,
    headers: HeaderMap,
    Path(raw): Path<String>,
) -> Result<Response> {
    let tenant = tenant(&service, &headers, "voucher:read").await?;
    let id = id(&raw, "Invalid voucher ID")?;
    let mut query = QueryBuilder::new(VOUCHER);
    query.push_bind(tenant).push(" AND id=").push_bind(id);
    let row = query
        .build()
        .fetch_optional(&service.db)
        .await
        .map_err(|_| VOUCHER_ERROR)?
        .ok_or(Error(StatusCode::NOT_FOUND, "Voucher not found"))?;
    Ok(success("Voucher fetched successfully", voucher_row(row)))
}

async fn withdrawal(
    State(service): State<Service>,
    headers: HeaderMap,
    Path(raw): Path<String>,
) -> Result<Response> {
    let tenant = tenant(&service, &headers, "billing:withdraw").await?;
    let id = id(&raw, "Invalid withdrawal ID")?;
    let mut query = QueryBuilder::new(WITHDRAWAL);
    query
        .push("tenant_id=")
        .push_bind(tenant)
        .push(" AND id=")
        .push_bind(id);
    let row = query
        .build()
        .fetch_optional(&service.db)
        .await
        .map_err(|_| WITHDRAWAL_ERROR)?
        .ok_or(Error(StatusCode::NOT_FOUND, "Withdrawal not found"))?;
    Ok(success(
        "Withdrawal fetched successfully",
        withdrawal_row(row, false),
    ))
}

async fn page_rows(
    db: &PgPool,
    select: &str,
    scope: (&str, Option<Uuid>),
    page: Page,
    order: &'static str,
    error: Error,
    project: impl Fn(PgRow) -> Value,
) -> Result<Value> {
    let (condition, tenant) = scope;
    let mut query = QueryBuilder::new(select);
    query.push(condition);
    if let Some(id) = tenant {
        query.push_bind(id);
    }
    let mut count = QueryBuilder::new("SELECT count(*) FROM ");
    count
        .push(select.split_once(" FROM ").expect("static projection").1)
        .push(condition);
    if let Some(id) = tenant {
        count.push_bind(id);
    }
    let total = count
        .build_query_scalar()
        .fetch_one(db)
        .await
        .map_err(|_| error)?;
    query
        .push(" ORDER BY ")
        .push(order)
        .push(" LIMIT ")
        .push_bind(page.size)
        .push(" OFFSET ")
        .push_bind(page.offset());
    let rows = query.build().fetch_all(db).await.map_err(|_| error)?;

    Ok(page.response(rows.into_iter().map(project).collect(), total))
}

async fn vouchers(
    State(service): State<Service>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Result<Response> {
    let tenant = tenant(&service, &headers, "voucher:read").await?;
    let page = Params::new(raw).page()?;
    let data = page_rows(
        &service.db,
        VOUCHER,
        ("", Some(tenant)),
        page,
        "created_at DESC,id DESC",
        VOUCHER_ERROR,
        voucher_row,
    )
    .await?;
    Ok(success("Vouchers fetched successfully", data))
}

async fn withdrawals(
    State(service): State<Service>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Result<Response> {
    let tenant = tenant(&service, &headers, "billing:withdraw").await?;
    let page = Params::new(raw).page()?;
    let data = page_rows(
        &service.db,
        WITHDRAWAL,
        ("tenant_id=", Some(tenant)),
        page,
        "requested_at DESC,id DESC",
        WITHDRAWAL_ERROR,
        |r| withdrawal_row(r, false),
    )
    .await?;
    Ok(success("Withdrawals fetched successfully", data))
}

async fn platform(
    State(service): State<Service>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Result<Response> {
    auth::platform(&service, &headers).await?;
    let params = Params::new(raw);
    let page = params.page()?;
    let (condition, order) = match params.get("status") {
        "" if !params.has("status") => ("status='requested'", "requested_at ASC,id ASC"),
        "decided" => ("status IN ('paid','rejected')", "decided_at DESC,id DESC"),
        _ => return Err(Error(StatusCode::BAD_REQUEST, "Invalid status")),
    };
    let data = page_rows(
        &service.db,
        WITHDRAWAL,
        (condition, None),
        page,
        order,
        WITHDRAWAL_ERROR,
        |r| withdrawal_row(r, true),
    )
    .await?;
    Ok(json_response(
        StatusCode::OK,
        json!({"status":"success","data":data}),
    ))
}

fn credential_matches(expected: &[u8], provided: &[u8]) -> bool {
    if expected.is_empty() {
        return false;
    }
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, expected);
    let tag = ring::hmac::sign(&key, expected);
    ring::hmac::verify(&key, provided, tag.as_ref()).is_ok()
}

pub(crate) fn internal(service: &Service, headers: &HeaderMap) -> Result<()> {
    let credential = headers
        .get("x-internal-service-credential")
        .map(|v| v.as_bytes())
        .unwrap_or_default();
    let ok = credential_matches(&service.internal, credential)
        || service
            .internal_previous
            .as_deref()
            .is_some_and(|prev| credential_matches(prev, credential));
    if !ok {
        return Err(Error(
            StatusCode::UNAUTHORIZED,
            "Invalid internal service credential",
        ));
    }
    Ok(())
}

async fn jobs(service: &Service, params: &Params, lifecycle: bool) -> Result<Vec<Value>> {
    let status = params.get("status");
    if !matches!(
        status,
        "" | "pending" | "processing" | "active" | "terminal_failed"
    ) {
        return Err(Error(
            StatusCode::BAD_REQUEST,
            "Invalid reconciliation status",
        ));
    }
    let sql = if lifecycle {
        "SELECT subscription_id,enrollment_id,desired_action,status,attempt_count,next_attempt_at,last_attempt_at,
        last_error,completed_at,updated_at FROM subscription_lifecycle_reconciliations
        WHERE $1='' OR status=$1 ORDER BY updated_at DESC LIMIT 200"
    } else {
        "SELECT id,transaction_id,enrollment_id,kind,status,attempt_count,next_attempt_at,last_attempt_at,
        last_error,completed_at,created_at,updated_at FROM payment_reconciliations
        WHERE $1='' OR status=$1 ORDER BY created_at DESC LIMIT 200"
    };
    let rows = sqlx::query(sql)
        .bind(status)
        .fetch_all(&service.db)
        .await
        .map_err(|_| {
            Error(
                StatusCode::INTERNAL_SERVER_ERROR,
                if lifecycle {
                    "Failed to list subscription lifecycle"
                } else {
                    "Failed to list reconciliations"
                },
            )
        })?;
    Ok(rows.into_iter().map(|row|{
        let mut data=json!({"enrollment_id":row.get::<Uuid,_>("enrollment_id"),
            "status":row.get::<String,_>("status"),"attempt_count":row.get::<i32,_>("attempt_count"),
            "updated_at":timestamp(row.get("updated_at"))});
        if lifecycle{
            data["subscription_id"]=json!(row.get::<Uuid,_>("subscription_id"));
            data["desired_action"]=json!(row.get::<String,_>("desired_action"));
        }else{
            data["id"]=json!(row.get::<Uuid,_>("id"));
            data["transaction_id"]=json!(row.get::<Uuid,_>("transaction_id"));
            data["kind"]=json!(row.get::<String,_>("kind"));
            data["created_at"]=json!(timestamp(row.get("created_at")));
        }
        if let Some(error)=row.get::<Option<String>,_>("last_error"){data["last_error"]=json!(error);}
        dates(&row,&mut data,&["next_attempt_at","last_attempt_at","completed_at"]);
        data
    }).collect())
}

async fn reconciliations(
    State(service): State<Service>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Result<Response> {
    internal(&service, &headers)?;
    let items = jobs(&service, &Params::new(raw), false).await?;
    Ok(success(
        "Reconciliations fetched successfully",
        json!({"items":items}),
    ))
}

async fn lifecycle(
    State(service): State<Service>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Result<Response> {
    internal(&service, &headers)?;
    Ok(match jobs(&service, &Params::new(raw), true).await {
        Ok(items) => json_response(StatusCode::OK, json!({"status":"success","data":items})),
        Err(error) => json_response(error.0, json!({"status":"error","message":error.1})),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn short_accounts_are_fully_masked() {
        assert_eq!(mask(""), "****");
        assert_eq!(mask("1234"), "****");
        assert_eq!(mask("12"), "****");
        assert_eq!(mask("12345"), "*2345");
        assert_eq!(mask("12345678"), "****5678");
        assert_eq!(mask("1234567890123456"), "************3456");
    }

    #[test]
    fn id_rejects_invalid_and_nil_uuids() {
        let valid = Uuid::new_v4();
        assert_eq!(id(&valid.to_string(), "bad").ok(), Some(valid));
        assert!(id(&Uuid::nil().to_string(), "bad").is_err());
        assert!(id("not-a-uuid", "bad").is_err());
    }

    #[tokio::test]
    async fn internal_credential_supports_rotation_and_fails_closed() {
        let db = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://keltest@127.0.0.1:55493/kel_billing_test")
            .unwrap();
        let service = Service {
            db,
            internal: std::sync::Arc::from(b"new-cred".as_slice()),
            internal_previous: Some(std::sync::Arc::from(b"old-cred".as_slice())),
            secret: std::sync::Arc::from(b"jwt".as_slice()),
            secret_previous: None,
            identity: tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy(),
            timeout: std::time::Duration::from_secs(1),
        };

        assert!(!credential_matches(b"", b""));
        assert!(internal(&service, &HeaderMap::new()).is_err());

        let mut h = HeaderMap::new();
        h.insert(
            "x-internal-service-credential",
            HeaderValue::from_static("new-cred"),
        );
        assert!(internal(&service, &h).is_ok());

        h.insert(
            "x-internal-service-credential",
            HeaderValue::from_static("old-cred"),
        );
        assert!(internal(&service, &h).is_ok());

        h.insert(
            "x-internal-service-credential",
            HeaderValue::from_static("wrong-cred"),
        );
        assert!(internal(&service, &h).is_err());
    }
}
