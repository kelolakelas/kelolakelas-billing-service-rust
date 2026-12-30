//! Billing API for the Go-owned PostgreSQL schema.
mod auth;
mod finance;
mod invoice;
pub use invoice::Workers;
mod operator;
mod query;
mod transactions;
use auth::Scope;
use axum::{
    Json, Router,
    extract::{Path, RawQuery, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use query::Params;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use std::{sync::Arc, time::Duration};
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;

#[derive(Clone, Copy, Debug)]
struct Error(StatusCode, &'static str);
type Result<T> = std::result::Result<T, Error>;
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        json_response(
            self.0,
            json!({"status":"error","message":self.1,"data":null}),
        )
    }
}
fn json_response(status: StatusCode, body: Value) -> Response {
    (
        status,
        [("content-type", "application/json; charset=utf-8")],
        Json(body),
    )
        .into_response()
}
fn success(message: &str, data: Value) -> Response {
    json_response(
        StatusCode::OK,
        json!({"status":"success","message":message,"data":data}),
    )
}

#[derive(Clone)]
struct Service {
    db: PgPool,
    internal: Arc<[u8]>,
    internal_previous: Option<Arc<[u8]>>,
    secret: Arc<[u8]>,
    secret_previous: Option<Arc<[u8]>>,
    identity: Channel,
    timeout: Duration,
}
pub fn router(db: PgPool, secret: String, identity: Endpoint, timeout: Duration) -> Router {
    router_with_credential(db, secret, identity, timeout, String::new())
}

pub fn router_with_credential(
    db: PgPool,
    secret: String,
    identity: Endpoint,
    timeout: Duration,
    credential: String,
) -> Router {
    router_with_previous(db, secret, None, identity, timeout, credential, None)
}

pub fn router_with_previous(
    db: PgPool,
    secret: String,
    secret_previous: Option<String>,
    identity: Endpoint,
    timeout: Duration,
    credential: String,
    credential_previous: Option<String>,
) -> Router {
    let service = Service {
        internal: Arc::from(credential.into_bytes()),
        internal_previous: credential_previous
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .map(|s| Arc::from(s.into_bytes())),
        db,
        secret: Arc::from(secret.into_bytes()),
        secret_previous: secret_previous
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .map(|s| Arc::from(s.into_bytes())),
        identity: identity.connect_lazy(),
        timeout,
    };
    read_routes().with_state(service)
}

pub fn invoice_router(
    db: PgPool,
    secret: String,
    identity: Endpoint,
    timeout: Duration,
    credential: String,
) -> std::result::Result<Router, &'static str> {
    invoice_application(db, secret, identity, timeout, credential).map(|(app, _)| app)
}

/// The server owns the worker lifetime. Library routers never spawn tasks.
pub fn invoice_application(
    db: PgPool,
    secret: String,
    identity: Endpoint,
    timeout: Duration,
    credential: String,
) -> std::result::Result<(Router, Workers), &'static str> {
    invoice_application_with_previous(db, secret, None, identity, timeout, credential, None)
}

/// The server owns the worker lifetime. Library routers never spawn tasks.
pub fn invoice_application_with_previous(
    db: PgPool,
    secret: String,
    secret_previous: Option<String>,
    identity: Endpoint,
    timeout: Duration,
    credential: String,
    credential_previous: Option<String>,
) -> std::result::Result<(Router, Workers), &'static str> {
    if credential.is_empty() {
        return Err("INTERNAL_SERVICE_CREDENTIAL is required");
    }
    invoice::application(Service {
        db,
        secret: secret.into_bytes().into(),
        secret_previous: secret_previous
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .map(|s| Arc::from(s.into_bytes())),
        internal: credential.into_bytes().into(),
        internal_previous: credential_previous
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .map(|s| Arc::from(s.into_bytes())),
        identity: identity.connect_lazy(),
        timeout,
    })
}

async fn health() -> Json<Value> {
    Json(json!({"status": "healthy", "service": "billing-service"}))
}

async fn ready(State(service): State<Service>) -> (StatusCode, Json<Value>) {
    let available = tokio::time::timeout(
        Duration::from_secs(1),
        sqlx::query("SELECT 1").execute(&service.db),
    )
    .await
    .is_ok_and(|result| result.is_ok());
    let (code, status) = if available {
        (StatusCode::OK, "healthy")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "unavailable")
    };
    (
        code,
        Json(json!({
            "status": status,
            "service": "billing-service",
            "components": {"database": status}
        })),
    )
}

fn read_routes() -> Router<Service> {
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .nest(
            "/api/v1/billing",
            Router::new()
                .route("/transactions", get(list))
                .route("/transactions/{id}", get(detail))
                .route("/transactions/summary", get(summary))
                .route("/transactions/export", get(export))
                .route("/wallet", get(wallet))
                .route("/ledger", get(ledger))
                .merge(operator::tenant_routes()),
        )
        .merge(operator::other_routes())
}

async fn list(
    State(service): State<Service>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Result<Response> {
    let scope = auth::authorize(&service, &headers, true, "billing:read").await?;
    let data = transactions::list(&service.db, &scope, &Params::new(raw)).await?;
    Ok(success("Transactions fetched successfully", data))
}

async fn detail(
    State(service): State<Service>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response> {
    let scope = auth::authorize(&service, &headers, true, "billing:read").await?;
    let data = transactions::detail(&service.db, &scope, &id).await?;
    Ok(success("Transaction fetched successfully", data))
}
async fn tenant(service: &Service, headers: &HeaderMap, permission: &str) -> Result<Uuid> {
    match auth::authorize(service, headers, false, permission).await? {
        Scope::Tenant(id) => Ok(id),
        Scope::Parent(_) => Err(Error(StatusCode::FORBIDDEN, "Permission denied")),
    }
}
async fn summary(
    State(service): State<Service>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Result<Response> {
    let id = tenant(&service, &headers, "billing:read").await?;
    let data = transactions::summary(&service.db, id, &Params::new(raw)).await?;
    Ok(success("Sales summary fetched successfully", data))
}
async fn export(
    State(service): State<Service>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Result<Response> {
    let id = tenant(&service, &headers, "billing:read").await?;
    transactions::export(service.db, Scope::Tenant(id), &Params::new(raw)).await
}

async fn wallet(State(service): State<Service>, headers: HeaderMap) -> Result<Response> {
    let id = tenant(&service, &headers, "billing:read").await?;
    let (available, pending) = sqlx::query_as::<_, (i64, i64)>(
        "SELECT available_balance,pending_balance FROM wallets WHERE tenant_id=$1",
    )
    .bind(id)
    .fetch_optional(&service.db)
    .await
    .map_err(|_| {
        Error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to fetch wallet balance",
        )
    })?
    .unwrap_or_default();
    Ok(success(
        "Wallet balance fetched successfully",
        json!({"available_balance":available,"pending_balance":pending}),
    ))
}

async fn ledger(
    State(service): State<Service>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Result<Response> {
    let id = tenant(&service, &headers, "billing:read").await?;
    let page = Params::new(raw).page()?;
    let error = Error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Failed to fetch ledger entries",
    );
    let total=sqlx::query_scalar("SELECT count(*) FROM ledger_entries e JOIN wallets w ON e.wallet_id=w.id WHERE w.tenant_id=$1")
        .bind(id).fetch_one(&service.db).await.map_err(|_|error)?;
    let rows=sqlx::query("SELECT e.id,e.reference_id,e.reference_type,e.amount,e.entry_type,e.description,e.created_at
        FROM ledger_entries e JOIN wallets w ON e.wallet_id=w.id WHERE w.tenant_id=$1 ORDER BY e.created_at DESC,e.id DESC LIMIT $2 OFFSET $3")
        .bind(id).bind(page.size).bind(page.offset()).fetch_all(&service.db).await.map_err(|_|error)?;
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        let mut item = json!({
            "id":row.try_get::<Uuid,_>("id").map_err(|_|error)?,
            "reference_id":row.try_get::<Uuid,_>("reference_id").map_err(|_|error)?,
            "reference_type":row.try_get::<String,_>("reference_type").map_err(|_|error)?,
            "amount":row.try_get::<i64,_>("amount").map_err(|_|error)?,
            "entry_type":row.try_get::<String,_>("entry_type").map_err(|_|error)?,
            "created_at":transactions::timestamp(row.try_get("created_at").map_err(|_|error)?)
        });
        if let Some(description) = row
            .try_get::<Option<String>, _>("description")
            .map_err(|_| error)?
        {
            item["description"] = json!(description);
        }
        items.push(item);
    }
    Ok(success(
        "Ledger entries fetched successfully",
        page.response(items, total),
    ))
}
