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
struct Claims {
    user_id: String,
    tenant_id: String,
    role_id: String,
    member_id: String,
    is_parent: bool,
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

pub async fn authorize(
    service: &Service,
    headers: &HeaderMap,
    allow_parent: bool,
) -> Result<Scope> {
    let token = headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .ok_or(Error(StatusCode::UNAUTHORIZED, "Authorization required"))?
        .1;
    let claims = parse(token, &service.secret)
        .ok_or(Error(StatusCode::UNAUTHORIZED, "Invalid or expired token"))?;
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
    let mut request = Request::new(Struct {
        fields: [
            ("role_id", role.to_string()),
            ("member_id", member.to_string()),
            ("tenant_id", tenant.to_string()),
            ("permission", "billing:read".into()),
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
                PathAndQuery::from_static("/tenant.PermissionService/CheckPermission"),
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
        Some(Kind::BoolValue(true)) => Ok(Scope::Tenant(tenant)),
        _ => Err(denied),
    }
}
