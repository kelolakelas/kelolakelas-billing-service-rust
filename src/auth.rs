use crate::{Error, Result, Service};
use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use prost_types::{Struct, Value, value::Kind};
use serde::Deserialize;
use tonic::{Request, codegen::http::uri::PathAndQuery};
use uuid::Uuid;

#[derive(Deserialize)]
struct Header {
    alg: String,
}
#[derive(Deserialize, Default)]
#[serde(default)]
pub(super) struct Claims {
    pub(super) user_id: String,
    tenant_id: String,
    role_id: String,
    member_id: String,
    is_parent: bool,
    is_platform_admin: bool,
    platform_factor_version: i64,
    exp: Option<f64>,
    nbf: Option<f64>,
}

fn parse(token: &str, secret: &[u8]) -> Option<Claims> {
    if secret.is_empty() {
        return None;
    }
    let (signed, signature) = token.rsplit_once('.')?;
    let (header, payload) = signed.split_once('.')?;
    let header: Header = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(header).ok()?).ok()?;
    let alg = match header.alg.as_str() {
        "HS256" => ring::hmac::HMAC_SHA256,
        "HS384" => ring::hmac::HMAC_SHA384,
        "HS512" => ring::hmac::HMAC_SHA512,
        _ => return None,
    };
    ring::hmac::verify(
        &ring::hmac::Key::new(alg, secret),
        signed.as_bytes(),
        &URL_SAFE_NO_PAD.decode(signature).ok()?,
    )
    .ok()?;
    let claims: Claims = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()?;
    let now = time::OffsetDateTime::now_utc().unix_timestamp() as f64;
    if claims.exp.is_some_and(|exp| now >= exp.trunc())
        || claims.nbf.is_some_and(|nbf| now < nbf.trunc())
    {
        return None;
    }
    Some(claims)
}

pub enum Scope {
    Tenant(Uuid),
    Parent(Uuid),
}

pub(super) fn authenticated(service: &Service, headers: &HeaderMap) -> Result<Claims> {
    let token = headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .ok_or(Error(StatusCode::UNAUTHORIZED, "Authorization required"))?
        .1;
    parse(token, &service.secret)
        .or_else(|| {
            service
                .secret_previous
                .as_deref()
                .filter(|prev| !prev.is_empty() && *prev != service.secret.as_ref())
                .and_then(|prev| parse(token, prev))
        })
        .ok_or(Error(StatusCode::UNAUTHORIZED, "Invalid or expired token"))
}

pub async fn authorize(
    service: &Service,
    headers: &HeaderMap,
    allow_parent: bool,
    permission: &str,
) -> Result<Scope> {
    let claims = authenticated(service, headers)?;
    let denied = Error(StatusCode::FORBIDDEN, "Permission denied");
    if claims.is_parent {
        if !allow_parent {
            return Err(denied);
        }
        return Uuid::parse_str(&claims.user_id)
            .map(Scope::Parent)
            .map_err(|_| Error(StatusCode::UNAUTHORIZED, "Invalid parent context"));
    }
    let required = |raw: &str| {
        Uuid::parse_str(raw)
            .ok()
            .filter(|id| !id.is_nil())
            .ok_or(denied)
    };
    let tenant = required(&claims.tenant_id)?;
    let role = required(&claims.role_id)?;
    let member = required(&claims.member_id)?;
    let request = Request::new(Struct {
        fields: [
            ("role_id", role.to_string()),
            ("member_id", member.to_string()),
            ("tenant_id", tenant.to_string()),
            ("permission", permission.into()),
        ]
        .into_iter()
        .map(|(key, value)| {
            (
                key.into(),
                Value {
                    kind: Some(Kind::StringValue(value)),
                },
            )
        })
        .collect(),
    });
    if check(
        service,
        headers,
        request,
        "/tenant.PermissionService/CheckPermission",
    )
    .await?
    {
        Ok(Scope::Tenant(tenant))
    } else {
        Err(denied)
    }
}

pub async fn platform(service: &Service, headers: &HeaderMap) -> Result<Uuid> {
    let claims = authenticated(service, headers)?;
    let denied = Error(StatusCode::FORBIDDEN, "Platform access required");
    let user = Uuid::parse_str(&claims.user_id)
        .ok()
        .filter(|id| !id.is_nil())
        .ok_or(denied)?;
    if !claims.is_platform_admin || claims.platform_factor_version <= 0 {
        return Err(denied);
    }
    let request = Request::new(Struct {
        fields: [
            (
                "user_id".into(),
                Value {
                    kind: Some(Kind::StringValue(user.to_string())),
                },
            ),
            (
                "platform_factor_version".into(),
                Value {
                    kind: Some(Kind::NumberValue(claims.platform_factor_version as f64)),
                },
            ),
        ]
        .into_iter()
        .collect(),
    });
    if check(
        service,
        headers,
        request,
        "/tenant.PlatformAdminService/CheckActive",
    )
    .await?
    {
        Ok(user)
    } else {
        Err(denied)
    }
}

async fn check(
    service: &Service,
    headers: &HeaderMap,
    mut request: Request<Struct>,
    path: &'static str,
) -> Result<bool> {
    if let Some(id) = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .filter(|s| {
            s.len() <= 64
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
    {
        request
            .metadata_mut()
            .insert("x-request-id", id.parse().unwrap());
    }
    let unavailable = Error(
        StatusCode::SERVICE_UNAVAILABLE,
        "Authorization service unavailable",
    );
    let mut client = tonic::client::Grpc::new(service.identity.clone());
    let response = tokio::time::timeout(service.timeout, async {
        client.ready().await.map_err(|_| unavailable)?;
        client
            .unary::<Struct, Struct, _>(
                request,
                PathAndQuery::from_static(path),
                tonic_prost::ProstCodec::default(),
            )
            .await
            .map_err(|_| unavailable)
    })
    .await
    .map_err(|_| unavailable)??;
    match response
        .get_ref()
        .fields
        .get("allowed")
        .and_then(|v| v.kind.as_ref())
    {
        Some(Kind::BoolValue(true)) => Ok(true),
        _ => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use std::sync::Arc;
    use tonic::transport::Endpoint;

    fn mint_hs256(secret: &[u8], payload: &serde_json::Value) -> String {
        mint_hmac("HS256", ring::hmac::HMAC_SHA256, secret, payload)
    }

    fn mint_hmac(
        alg_name: &str,
        alg: ring::hmac::Algorithm,
        secret: &[u8],
        payload: &serde_json::Value,
    ) -> String {
        let header = URL_SAFE_NO_PAD.encode(format!(r#"{{"alg":"{alg_name}","typ":"JWT"}}"#));
        let body = URL_SAFE_NO_PAD.encode(serde_json::to_vec(payload).unwrap());
        let signing = format!("{header}.{body}");
        let sig = ring::hmac::sign(&ring::hmac::Key::new(alg, secret), signing.as_bytes());
        format!("{signing}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
    }

    fn test_service(secret: &str, previous: Option<&str>) -> Service {
        let db = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://keltest@127.0.0.1:55493/kel_billing_test")
            .unwrap();
        Service {
            db,
            internal: Arc::from(b"internal-primary".as_slice()),
            internal_previous: Some(Arc::from(b"internal-previous".as_slice())),
            secret: Arc::from(secret.as_bytes()),
            secret_previous: previous.map(|s| Arc::from(s.as_bytes())),
            identity: Endpoint::from_static("http://127.0.0.1:1").connect_lazy(),
            timeout: std::time::Duration::from_secs(1),
        }
    }

    #[test]
    fn parse_validates_signature_algorithms_and_time_claims() {
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        let uid = Uuid::new_v4().to_string();
        let tid = Uuid::new_v4().to_string();
        let tok256 = mint_hs256(
            b"secret-a",
            &serde_json::json!({"user_id": uid, "tenant_id": tid, "exp": now + 60, "nbf": now - 10}),
        );
        let parsed = parse(&tok256, b"secret-a").expect("valid HS256 token");
        assert_eq!(parsed.user_id, uid);
        assert_eq!(parsed.tenant_id, tid);

        let tok384 = mint_hmac(
            "HS384",
            ring::hmac::HMAC_SHA384,
            b"secret-a",
            &serde_json::json!({"user_id": uid, "exp": now + 60}),
        );
        assert!(parse(&tok384, b"secret-a").is_some());

        let tok512 = mint_hmac(
            "HS512",
            ring::hmac::HMAC_SHA512,
            b"secret-a",
            &serde_json::json!({"user_id": uid, "exp": now + 60}),
        );
        assert!(parse(&tok512, b"secret-a").is_some());

        // Unsupported alg, empty secret, tampered secret, expired, and not-yet-valid.
        let tok_none = mint_hmac(
            "none",
            ring::hmac::HMAC_SHA256,
            b"secret-a",
            &serde_json::json!({"user_id": uid, "exp": now + 60}),
        );
        assert!(parse(&tok_none, b"secret-a").is_none());
        assert!(parse(&tok256, b"").is_none());
        assert!(parse(&tok256, b"wrong-secret").is_none());

        let expired = mint_hs256(
            b"secret-a",
            &serde_json::json!({"user_id": uid, "exp": now}),
        );
        assert!(parse(&expired, b"secret-a").is_none());

        let future = mint_hs256(
            b"secret-a",
            &serde_json::json!({"user_id": uid, "nbf": now + 30}),
        );
        assert!(parse(&future, b"secret-a").is_none());
    }

    #[tokio::test]
    async fn authenticated_supports_dual_key_rotation_and_rejects_bad_headers() {
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        let service = test_service("primary-secret", Some("previous-secret"));

        let missing = HeaderMap::new();
        assert!(authenticated(&service, &missing).is_err());

        let mut basic = HeaderMap::new();
        basic.insert(AUTHORIZATION, HeaderValue::from_static("Basic abc"));
        assert!(authenticated(&service, &basic).is_err());

        let primary_tok = mint_hs256(
            b"primary-secret",
            &serde_json::json!({"user_id": Uuid::new_v4().to_string(), "exp": now + 60}),
        );
        let mut h = HeaderMap::new();
        h.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("bearer {primary_tok}")).unwrap(),
        );
        assert!(authenticated(&service, &h).is_ok());

        let prev_tok = mint_hs256(
            b"previous-secret",
            &serde_json::json!({"user_id": Uuid::new_v4().to_string(), "exp": now + 60}),
        );
        h.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {prev_tok}")).unwrap(),
        );
        assert!(authenticated(&service, &h).is_ok());

        let other_tok = mint_hs256(
            b"unknown-secret",
            &serde_json::json!({"user_id": Uuid::new_v4().to_string(), "exp": now + 60}),
        );
        h.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {other_tok}")).unwrap(),
        );
        assert!(authenticated(&service, &h).is_err());
    }
}
