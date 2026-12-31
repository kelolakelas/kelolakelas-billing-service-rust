use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use std::{env, time::Duration};
use tonic::transport::Endpoint;
fn value(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default.into())
}

fn parse_max_connections(raw: Option<&str>, default: u32) -> Result<u32, &'static str> {
    match raw.map(str::trim) {
        None | Some("") => Ok(default),
        Some(value) => value
            .parse::<u32>()
            .ok()
            .filter(|n| *n >= 1)
            .ok_or("invalid DB_MAX_CONNECTIONS"),
    }
}

#[tokio::main]
async fn main() -> Result<(), &'static str> {
    let secret = value("JWT_SECRET", "");
    if secret.is_empty() {
        return Err("JWT_SECRET is required");
    }
    let secret_previous = {
        let prev = value("JWT_SECRET_PREVIOUS", "");
        (!prev.trim().is_empty()).then(|| prev.trim().to_owned())
    };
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
    let db_max_connections =
        parse_max_connections(env::var("DB_MAX_CONNECTIONS").ok().as_deref(), 100)?;
    let db = PgPoolOptions::new()
        .max_connections(db_max_connections)
        .acquire_timeout(Duration::from_secs(5))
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
    let credential_previous = {
        let prev = value("INTERNAL_SERVICE_CREDENTIAL_PREVIOUS", "");
        (!prev.trim().is_empty()).then(|| prev.trim().to_owned())
    };
    let timeout = Duration::from_millis(timeout);
    let enabled = match value("BILLING_WORKERS_ENABLED", "false").as_str() {
        "true" if invoices => true,
        "false" => false,
        _ => return Err("BILLING_WORKERS_ENABLED requires writable invoice profile"),
    };
    let (app, workers) = if invoices {
        let (app, workers) = kelolakelas_billing_service_rust::invoice_application_with_previous(
            db,
            secret,
            secret_previous,
            identity,
            timeout,
            credential,
            credential_previous,
        )?;
        (app, enabled.then_some(workers))
    } else {
        (
            kelolakelas_billing_service_rust::router_with_previous(
                db,
                secret,
                secret_previous,
                identity,
                timeout,
                credential,
                credential_previous,
            ),
            None,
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
    let (stop, signal) = tokio::sync::watch::channel(false);
    let tasks = workers.map(|workers| workers.start(signal)).transpose()?;
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
            let _ = stop.send(true);
        })
        .await
        .map_err(|_| "HTTP server failed");
    if let Some(mut tasks) = tasks {
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(job) = tasks.join_next().await {
                job.map_err(|_| "worker failed")?;
            }
            Ok::<(), &'static str>(())
        })
        .await
        .map_err(|_| "worker drain timed out")??;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::parse_max_connections;

    #[test]
    fn max_connections_parsing() {
        assert_eq!(parse_max_connections(None, 100), Ok(100));
        assert_eq!(parse_max_connections(Some(""), 100), Ok(100));
        assert_eq!(parse_max_connections(Some("10"), 100), Ok(10));
        assert!(parse_max_connections(Some("0"), 100).is_err());
        assert!(parse_max_connections(Some("-1"), 100).is_err());
        assert!(parse_max_connections(Some("abc"), 100).is_err());
    }
}
