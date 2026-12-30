#![allow(dead_code)]

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use prost_types::{Struct, Value, value::Kind};
use serde_json::{Value as Json, json};
use sqlx::PgPool;
use std::{
    collections::HashSet,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, RwLock},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{net::TcpListener, sync::oneshot};
use tonic::{
    Request, Response, Status,
    body::Body as TonicBody,
    codegen::http::{Request as HttpRequest, Response as HttpResponse},
    server::{Grpc, NamedService, UnaryService},
    transport::{Endpoint, Server},
};
use tonic_prost::ProstCodec;
use uuid::Uuid;

pub const JWT_SECRET: &str = "billing-test-jwt-secret-primary";
pub const JWT_SECRET_PREV: &str = "billing-test-jwt-secret-previous";
pub const INTERNAL_CRED: &str = "billing-test-internal-credential";
pub const INTERNAL_CRED_PREV: &str = "billing-test-internal-credential-prev";

#[derive(Default, Clone)]
pub struct MockIdentityState {
    pub allowed_permissions: Arc<RwLock<HashSet<String>>>,
    pub platform_admins: Arc<RwLock<HashSet<Uuid>>>,
}

impl MockIdentityState {
    pub fn allow_all_billing(&self) {
        let mut perms = self.allowed_permissions.write().unwrap();
        for p in [
            "billing:read",
            "billing:withdraw",
            "billing:refund",
            "voucher:read",
            "voucher:create",
            "voucher:update",
            "voucher:delete",
        ] {
            perms.insert(p.to_string());
        }
    }

    pub fn add_platform_admin(&self, user_id: Uuid) {
        self.platform_admins.write().unwrap().insert(user_id);
    }
}

#[derive(Clone)]
struct PermissionMock(MockIdentityState);

impl NamedService for PermissionMock {
    const NAME: &'static str = "tenant.PermissionService";
}

struct CheckPermissionSvc(MockIdentityState);

impl UnaryService<Struct> for CheckPermissionSvc {
    type Response = Struct;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Struct>, Status>> + Send>>;

    fn call(&mut self, req: Request<Struct>) -> Self::Future {
        let perm = req
            .get_ref()
            .fields
            .get("permission")
            .and_then(|v| match &v.kind {
                Some(Kind::StringValue(s)) => Some(s.clone()),
                _ => None,
            })
            .unwrap_or_default();
        let allowed = self.0.allowed_permissions.read().unwrap().contains(&perm);
        let reply = bool_struct("allowed", allowed);
        Box::pin(async move { Ok(Response::new(reply)) })
    }
}

impl tonic::codegen::Service<HttpRequest<TonicBody>> for PermissionMock {
    type Response = HttpResponse<TonicBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: HttpRequest<TonicBody>) -> Self::Future {
        let state = self.0.clone();
        Box::pin(async move {
            let mut grpc = Grpc::new(ProstCodec::default());
            Ok(grpc.unary(CheckPermissionSvc(state), req).await)
        })
    }
}

#[derive(Clone)]
struct PlatformMock(MockIdentityState);

impl NamedService for PlatformMock {
    const NAME: &'static str = "tenant.PlatformAdminService";
}

struct CheckActiveSvc(MockIdentityState);

impl UnaryService<Struct> for CheckActiveSvc {
    type Response = Struct;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Struct>, Status>> + Send>>;

    fn call(&mut self, req: Request<Struct>) -> Self::Future {
        let uid = req
            .get_ref()
            .fields
            .get("user_id")
            .and_then(|v| match &v.kind {
                Some(Kind::StringValue(s)) => Uuid::parse_str(s).ok(),
                _ => None,
            });
        let allowed = uid.is_some_and(|id| self.0.platform_admins.read().unwrap().contains(&id));
        let reply = bool_struct("allowed", allowed);
        Box::pin(async move { Ok(Response::new(reply)) })
    }
}

impl tonic::codegen::Service<HttpRequest<TonicBody>> for PlatformMock {
    type Response = HttpResponse<TonicBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: HttpRequest<TonicBody>) -> Self::Future {
        let state = self.0.clone();
        Box::pin(async move {
            let mut grpc = Grpc::new(ProstCodec::default());
            Ok(grpc.unary(CheckActiveSvc(state), req).await)
        })
    }
}

fn bool_struct(key: &str, value: bool) -> Struct {
    Struct {
        fields: [(
            key.to_string(),
            Value {
                kind: Some(Kind::BoolValue(value)),
            },
        )]
        .into_iter()
        .collect(),
    }
}

pub fn database_url() -> Option<String> {
    if let Ok(url) = std::env::var("TEST_DATABASE_URL")
        && !url.trim().is_empty()
    {
        return Some(url);
    }
    if std::env::var("CI_REQUIRE_DB_TESTS").as_deref() == Ok("1") {
        panic!("CI_REQUIRE_DB_TESTS=1 but TEST_DATABASE_URL is not set");
    }
    None
}

pub struct TestApp {
    pub base_url: String,
    pub db: PgPool,
    pub client: reqwest::Client,
    pub identity: MockIdentityState,
    stop: Vec<oneshot::Sender<()>>,
}

impl TestApp {
    pub async fn start_read_only() -> Option<Self> {
        Self::start(false).await
    }

    pub async fn start_full() -> Option<Self> {
        Self::start(true).await
    }

    async fn start(writable: bool) -> Option<Self> {
        let url = database_url()?;
        let db = PgPool::connect(&url).await.expect("connect test postgres");
        let identity = MockIdentityState::default();
        identity.allow_all_billing();

        let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc_addr: SocketAddr = grpc_listener.local_addr().unwrap();
        let (grpc_stop, grpc_rx) = oneshot::channel::<()>();
        let incoming = tokio_stream_listener(grpc_listener);
        let id_clone = identity.clone();
        tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(PermissionMock(id_clone.clone()))
                .add_service(PlatformMock(id_clone))
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = grpc_rx.await;
                })
                .await;
        });

        let endpoint = Endpoint::from_shared(format!("http://{grpc_addr}")).unwrap();
        let app = if writable {
            kelolakelas_billing_service_rust::invoice_application_with_previous(
                db.clone(),
                JWT_SECRET.into(),
                Some(JWT_SECRET_PREV.into()),
                endpoint,
                Duration::from_secs(2),
                INTERNAL_CRED.into(),
                Some(INTERNAL_CRED_PREV.into()),
            )
            .expect("invoice router")
            .0
        } else {
            kelolakelas_billing_service_rust::router_with_previous(
                db.clone(),
                JWT_SECRET.into(),
                Some(JWT_SECRET_PREV.into()),
                endpoint,
                Duration::from_secs(2),
                INTERNAL_CRED.into(),
                Some(INTERNAL_CRED_PREV.into()),
            )
        };

        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let (http_stop, http_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = axum::serve(http_listener, app)
                .with_graceful_shutdown(async {
                    let _ = http_rx.await;
                })
                .await;
        });

        Some(Self {
            base_url: format!("http://{http_addr}"),
            db,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            identity,
            stop: vec![http_stop, grpc_stop],
        })
    }

    pub fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base_url)
    }
}

impl Drop for TestApp {
    fn drop(&mut self) {
        for tx in self.stop.drain(..) {
            let _ = tx.send(());
        }
    }
}

fn tokio_stream_listener(
    listener: TcpListener,
) -> impl futures_util::Stream<Item = std::io::Result<tokio::net::TcpStream>> {
    futures_util::stream::unfold(listener, |l| async move {
        let item = l.accept().await.map(|(s, _)| s);
        Some((item, l))
    })
}

pub fn mint_jwt(secret: &str, payload: &Json) -> String {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let body = URL_SAFE_NO_PAD.encode(serde_json::to_vec(payload).unwrap());
    let signing = format!("{header}.{body}");
    let sig = ring::hmac::sign(
        &ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret.as_bytes()),
        signing.as_bytes(),
    );
    format!("{signing}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
}

pub fn tenant_token(tenant_id: Uuid, secret: &str) -> String {
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    mint_jwt(
        secret,
        &json!({
            "user_id": Uuid::new_v4().to_string(),
            "tenant_id": tenant_id.to_string(),
            "role_id": Uuid::new_v4().to_string(),
            "member_id": Uuid::new_v4().to_string(),
            "is_parent": false,
            "exp": now + 300
        }),
    )
}

pub fn parent_token(parent_id: Uuid) -> String {
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    mint_jwt(
        JWT_SECRET,
        &json!({
            "user_id": parent_id.to_string(),
            "is_parent": true,
            "exp": now + 300
        }),
    )
}

pub fn platform_token(user_id: Uuid) -> String {
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    mint_jwt(
        JWT_SECRET,
        &json!({
            "user_id": user_id.to_string(),
            "is_platform_admin": true,
            "platform_factor_version": 1,
            "exp": now + 300
        }),
    )
}

pub async fn seed_wallet(db: &PgPool, tenant_id: Uuid, available: i64, pending: i64) -> Uuid {
    sqlx::query_scalar(
        "INSERT INTO wallets(tenant_id, available_balance, pending_balance) VALUES ($1, $2, $3) RETURNING id",
    )
    .bind(tenant_id)
    .bind(available)
    .bind(pending)
    .fetch_one(db)
    .await
    .unwrap()
}

pub async fn seed_paid_transaction(
    db: &PgPool,
    tenant_id: Uuid,
    parent_id: Uuid,
    student_id: Uuid,
    enrollment_id: Uuid,
    amount: i64,
) -> Uuid {
    let order = format!("ORD-TEST-{}", Uuid::new_v4().simple());
    sqlx::query_scalar(
        "INSERT INTO transactions(
            merchant_order_id, tenant_id, parent_id, student_id, enrollment_id, billing_email,
            subtotal_amount, discount_amount, gross_amount, platform_fee, payment_gateway_fee, net_amount,
            currency, status, payment_gateway_provider, paid_at
        ) VALUES ($1,$2,$3,$4,$5,'parent@example.test',$6,0,$6,5000,1000,$7,'IDR','paid','test-provider',now()) RETURNING id",
    )
    .bind(order)
    .bind(tenant_id)
    .bind(parent_id)
    .bind(student_id)
    .bind(enrollment_id)
    .bind(amount)
    .bind(amount - 6000)
    .fetch_one(db)
    .await
    .unwrap()
}
