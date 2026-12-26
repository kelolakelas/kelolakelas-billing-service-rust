use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use std::{env, time::Duration};
use tonic::transport::Endpoint;
fn value(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default.into())
}

#[tokio::main]
async fn main() -> Result<(), &'static str> {
    let secret = value("JWT_SECRET", "");
    if secret.is_empty() {
        return Err("JWT_SECRET is required");
    }
    let raw = value("DATABASE_URL", "");
    let options = if raw.is_empty() {
        PgConnectOptions::new()
            .host(&value("DB_HOST", "localhost"))
            .port(
                value("DB_PORT", "5432")
                    .parse()
                    .map_err(|_| "invalid DB_PORT")?,
            )
            .username(&value("DB_USER", "postgres"))
            .password(&value("DB_PASSWORD", "postgres"))
            .database(&value("DB_NAME", "kelolakelas_billing"))
            .ssl_mode(
                value("DB_SSLMODE", "disable")
                    .parse()
                    .map_err(|_| "invalid DB_SSLMODE")?,
            )
    } else {
        raw.parse().map_err(|_| "invalid DATABASE_URL")?
    };
    let invoices = match value("BILLING_INVOICE_ENABLED", "false").as_str() {
        "true" => true,
        "false" => false,
        _ => return Err("invalid BILLING_INVOICE_ENABLED"),
    };
    let db = PgPoolOptions::new()
        .max_connections(100)
        .connect_with(options.options([
            ("timezone", "UTC"),
            (
                "default_transaction_read_only",
                if invoices { "off" } else { "on" },
            ),
        ]))
        .await
        .map_err(|_| "database unavailable")?;
    let identity = Endpoint::from_shared(format!(
        "http://{}",
        value("IDENTITY_GRPC_HOST", "localhost:50051").trim()
    ))
    .map_err(|_| "invalid IDENTITY_GRPC_HOST")?;
    let timeout = value("IDENTITY_PERMISSION_TIMEOUT_MS", "3000")
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0)
        .unwrap_or(3000);
    let credential = value("INTERNAL_SERVICE_CREDENTIAL", "");
    let timeout = Duration::from_millis(timeout);
    let app = if invoices {
        kelolakelas_billing_service_rust::invoice_router(db, secret, identity, timeout, credential)?
    } else {
        kelolakelas_billing_service_rust::router_with_credential(
            db, secret, identity, timeout, credential,
        )
    };
    let port = value("PORT", "8082")
        .parse::<u16>()
        .map_err(|_| "invalid PORT")?;
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port))
        .await
        .map_err(|_| "bind failed")?;
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| "signal setup failed")?;
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
        })
        .await
        .map_err(|_| "HTTP server failed")
}
