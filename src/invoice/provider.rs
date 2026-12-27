use super::*;
use prost_types::{Struct, value::Kind};
use ring::{
    digest::{SHA256, digest},
    hmac,
};
use std::{env, time::Duration};
use time::{PrimitiveDateTime, macros::format_description};
use tonic::codegen::http::uri::PathAndQuery;

pub(super) fn value(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.into())
}
pub(super) fn number(key: &str, default: i64) -> i64 {
    value(key, "")
        .parse()
        .ok()
        .filter(|n| *n > 0)
        .unwrap_or(default)
}

pub(super) struct Settings {
    pub base: String,
    merchant: String,
    key: String,
    callback: String,
    return_url: String,
    pub days: i64,
    pub lease: i64,
    http: reqwest::Client,
    pub(super) academic: reqwest::Client,
    resend: String,
    from: String,
    resend_key: String,
    email: reqwest::Client,
}
impl Settings {
    fn sign(&self, fields: &str) -> String {
        let key = hmac::Key::new(hmac::HMAC_SHA256, self.key.as_bytes());
        hex(hmac::sign(&key, format!("{}{fields}", self.merchant).as_bytes()).as_ref())
    }
    pub(super) fn valid(&self, merchant: &str, fields: &str, signature: &str) -> bool {
        if self.key.is_empty() || merchant != self.merchant {
            return false;
        }
        let key = hmac::Key::new(hmac::HMAC_SHA256, self.key.as_bytes());
        let expected = hmac::sign(&key, self.sign(fields).as_bytes());
        hmac::verify(&key, signature.as_bytes(), expected.as_ref()).is_ok()
    }
    pub(super) async fn confirm(&self, order: &str) -> Option<Confirmation> {
        let response=self.http.post(format!("{}/transactionStatus",self.base))
        .header("Accept","application/json")
        .json(&json!({"merchantCode":self.merchant,"merchantOrderId":order,"signature":self.sign(order)}))
        .send().await.ok()?.error_for_status().ok()?;
        if !response.status().is_success() {
            return None;
        }
        let mut body = Vec::new();
        let mut response = response;
        while let Some(chunk) = response.chunk().await.ok()? {
            if body.len() + chunk.len() > 1 << 20 {
                return None;
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body).ok()
    }
    pub(super) async fn outcome(&self, to: &str, subject: &str, html: &str) -> bool {
        if self.from.is_empty() || self.resend_key.is_empty() {
            return false;
        }
        self.email
            .post(format!("{}/emails", self.resend))
            .bearer_auth(&self.resend_key)
            .json(&json!({"from":self.from,"to":[to],"subject":subject,"html":html}))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
    }

    pub fn load() -> std::result::Result<Self, &'static str> {
        let callback = value(
            "DUITKU_CALLBACK_URL",
            &format!(
                "http://localhost:{}/api/v1/billing/webhooks/duitku",
                value("PORT", "8082")
            ),
        );
        let base = value(
            "DUITKU_API_BASE_URL",
            "https://sandbox.duitku.com/webapi/api/merchant",
        );
        let resend = value("RESEND_BASE_URL", "https://api.resend.com");
        let email_url = url::Url::parse(&resend).map_err(|_| "invalid email endpoint")?;
        if !email_url.username().is_empty()
            || email_url.password().is_some()
            || email_url.path() != "/"
            || email_url.query().is_some()
            || email_url.fragment().is_some()
            || !(email_url.scheme() == "https"
                || email_url.scheme() == "http"
                    && matches!(email_url.host(),Some(url::Host::Ipv4(ip)) if ip.is_loopback())
                || email_url.scheme() == "http"
                    && matches!(email_url.host(),Some(url::Host::Ipv6(ip)) if ip.is_loopback()))
        {
            return Err("invalid email endpoint");
        }
        let client = |timeout: &str| {
            reqwest::Client::builder()
                .timeout(Duration::from_secs(number(timeout, 10) as u64))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|_| "HTTP client unavailable")
        };
        Ok(Self {
            base: base.trim_end_matches('/').into(),
            merchant: value("DUITKU_MERCHANT_CODE", ""),
            key: value("DUITKU_API_KEY", ""),
            return_url: value("DUITKU_RETURN_URL", &callback),
            callback,
            days: number("SUBSCRIPTION_PAYMENT_EXPIRY_PERIOD_DAYS", 14),
            lease: number("TRANSACTION_CLAIM_TIMEOUT_MINUTES", 10),
            http: client("DUITKU_HTTP_TIMEOUT_SECONDS")?,
            academic: client("ACADEMIC_HTTP_TIMEOUT_SECONDS")?,
            resend: resend.trim_end_matches('/').into(),
            from: value("RESEND_FROM_EMAIL", ""),
            resend_key: value("RESEND_API_KEY", ""),
            email: client("RESEND_HTTP_TIMEOUT_SECONDS")?,
        })
    }
}

pub(super) struct Fee {
    pub version: i64,
    pub bps: i64,
    pub fixed: i64,
    pub amount: i64,
}
pub(super) async fn fee(service: &Service, gross: i64, gateway: i64) -> Result<Fee> {
    let mut client = tonic::client::Grpc::new(service.identity.clone());
    let reply = tokio::time::timeout(service.timeout, async {
        client.ready().await.map_err(|_| FEE)?;
        client
            .unary::<Struct, Struct, _>(
                tonic::Request::new(Struct::default()),
                PathAndQuery::from_static("/tenant.FeePolicyService/GetPlatformFeePolicy"),
                tonic_prost::ProstCodec::default(),
            )
            .await
            .map_err(|_| FEE)
    })
    .await
    .map_err(|_| FEE)??;
    let field = |name: &str| match reply
        .get_ref()
        .fields
        .get(name)
        .and_then(|v| v.kind.as_ref())
    {
        Some(Kind::NumberValue(v))
            if v.is_finite() && *v >= 0.0 && v.fract() == 0.0 && *v < i64::MAX as f64 =>
        {
            Ok(*v as i64)
        }
        _ => Err(FEE),
    };
    let (version, bps, fixed) = (
        field("applied_version")?,
        field("percent_bps")?,
        field("fixed_fee")?,
    );
    if bps > 2000 || fixed > 50000 || gross <= 0 {
        return Err(FEE);
    }
    let scaled = gross
        .checked_mul(bps)
        .filter(|v| *v <= i64::MAX - fixed)
        .ok_or(FEE)?;
    let amount = scaled / 10000 + fixed;
    if amount > gross || gateway > gross - amount {
        return Err(EXCEEDS);
    }
    Ok(Fee {
        version,
        bps,
        fixed,
        amount,
    })
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|x| format!("{x:02x}")).collect()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Invoice {
    pub reference: String,
    pub payment_url: String,
    status_code: String,
    pub va_number: Option<String>,
    pub qr_string: Option<String>,
    pub app_url: Option<String>,
}
pub(super) async fn inquiry(
    settings: &Settings,
    contact: (&str, &str, &str),
    order: &str,
    method: &str,
    amount: i64,
    title: &str,
) -> std::result::Result<Invoice, String> {
    let (email, name, phone) = contact;
    let signature = settings.sign(&format!("{order}{amount}"));
    let mut body = json!({"merchantCode":settings.merchant,"paymentAmount":amount,"paymentMethod":method,
        "merchantOrderId":order,"productDetails":title,"email":email,"customerVaName":name,
        "callbackUrl":settings.callback,"returnUrl":settings.return_url,"signature":signature,"expiryPeriod":settings.days*1440});
    if !phone.is_empty() {
        body["phoneNumber"] = json!(phone)
    }
    let reply = settings
        .http
        .post(format!("{}/v2/inquiry", settings.base))
        .header("accept", "application/json")
        .json(&body)
        .send()
        .await
        .map_err(|_| "send Duitku inquiry request".to_owned())?;
    if !reply.status().is_success() {
        return Err(format!(
            "Duitku inquiry failed with status {}",
            reply.status().as_u16()
        ));
    }
    let invoice: Invoice = reply
        .json()
        .await
        .map_err(|_| "decode Duitku inquiry response".to_owned())?;
    if invoice.status_code != "00" || invoice.payment_url.is_empty() || invoice.reference.is_empty()
    {
        return Err("Duitku inquiry rejected".into());
    }
    Ok(invoice)
}

pub(super) async fn email(service: &Service, settings: &Settings, id: Uuid) {
    if !settings.configured_email() {
        return;
    }
    let valid = sqlx::query("SELECT gross_amount,billing_email,checkout_session_url,payment_intent_id,invoice_expires_at
        FROM transactions WHERE id=$1 AND status='pending' AND private_schedule_request AND deleted_at IS NULL
        AND invoice_expires_at>now() AND private_payment_email_sent_at IS NULL")
        .bind(id).fetch_optional(&service.db).await;
    if !matches!(valid, Ok(Some(ref row)) if payable(row)) {
        return;
    }
    let claim=sqlx::query("UPDATE transactions SET private_payment_email_claimed_at=clock_timestamp(),private_payment_email_failure_reason=NULL,updated_at=now()
        WHERE id=$1 AND private_schedule_request AND status='pending' AND deleted_at IS NULL AND invoice_expires_at>now()
        AND checkout_session_url LIKE 'https://%' AND payment_intent_id<>'' AND billing_email<>'' AND private_payment_email_sent_at IS NULL
        AND (private_payment_email_claimed_at IS NULL OR private_payment_email_claimed_at<now()-interval '10 minutes')
        RETURNING private_payment_email_claimed_at")
        .bind(id).fetch_optional(&service.db).await;
    let Ok(Some(claim)) = claim else { return };
    let claimed = claim.get::<PrimitiveDateTime, _>("private_payment_email_claimed_at");
    let row=sqlx::query("SELECT gross_amount,billing_email,checkout_session_url,payment_intent_id,invoice_expires_at
        FROM transactions WHERE id=$1 AND status='pending' AND private_payment_email_claimed_at=$2 AND invoice_expires_at>now()")
        .bind(id).bind(claimed).fetch_optional(&service.db).await;
    let error = if let Ok(Some(row)) = row
        && payable(&row)
    {
        send(settings, id, row).await.err()
    } else {
        Some("invoice no longer payable".into())
    };
    let _=sqlx::query("UPDATE transactions SET private_payment_email_claimed_at=NULL,private_payment_email_failure_reason=$3,
        private_payment_email_sent_at=CASE WHEN $3::text IS NULL THEN $2 ELSE private_payment_email_sent_at END,updated_at=now()
        WHERE id=$1 AND private_payment_email_claimed_at=$2 AND status='pending'")
        .bind(id).bind(claimed).bind(error).execute(&service.db).await;
}

impl Settings {
    pub(super) fn configured_email(&self) -> bool {
        !self.from.is_empty() && !self.resend_key.is_empty()
    }
}

fn payable(row: &sqlx::postgres::PgRow) -> bool {
    let address: &str = row.get("billing_email");
    let Some((local, domain)) = address.split_once('@') else {
        return false;
    };
    let Some(link) = row.get::<Option<&str>, _>("checkout_session_url") else {
        return false;
    };
    let Some(intent) = row.get::<Option<&str>, _>("payment_intent_id") else {
        return false;
    };
    !intent.is_empty()
        && !local.is_empty()
        && !domain.is_empty()
        && !domain.contains('@')
        && !address.contains(['<', '>', ',', ';'])
        && !address.chars().any(char::is_whitespace)
        && url::Url::parse(link).is_ok_and(|url| {
            url.scheme() == "https"
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none()
        })
}

async fn send(
    settings: &Settings,
    id: Uuid,
    row: sqlx::postgres::PgRow,
) -> std::result::Result<(), String> {
    let address = row.get::<String, _>("billing_email");
    let link = row.get::<String, _>("checkout_session_url");
    let key = hex(digest(
        &SHA256,
        row.get::<String, _>("payment_intent_id").as_bytes(),
    )
    .as_ref());
    let expiry = row
        .get::<PrimitiveDateTime, _>("invoice_expires_at")
        .format(format_description!("[year]-[month]-[day] [hour]:[minute]"))
        .map_err(|_| "invalid expiry")?;
    let escaped = escape(&link);
    let html = format!(
        "Tagihan kelas private sebesar IDR {} berlaku hingga {expiry} UTC.<br><a href=\"{escaped}\">Bayar sekarang</a>",
        row.get::<i64, _>("gross_amount")
    );
    let response=settings.email.post(format!("{}/emails",settings.resend)).bearer_auth(&settings.resend_key)
        .header("Idempotency-Key",format!("private-payment/{id}/{key}"))
        .json(&json!({"from":settings.from,"to":[address],"subject":"Link pembayaran kelas private","html":html}))
        .send().await.map_err(|_|"email delivery failed")?;
    if !response.status().is_success() {
        return Err(format!(
            "email provider returned status {}",
            response.status().as_u16()
        ));
    }
    Ok(())
}

pub(super) fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&#34;")
        .replace('\'', "&#39;")
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Confirmation {
    pub merchant_order_id: String,
    pub reference: String,
    pub amount: String,
    pub status_code: String,
}
