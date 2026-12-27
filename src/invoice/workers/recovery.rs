use super::{Workers, provider};
use crate::invoice::callback;
use axum::http::HeaderMap;
use sqlx::Row;
use time::PrimitiveDateTime;
use tokio::sync::watch;
use uuid::Uuid;

impl Workers {
    pub(super) async fn recovery(&self, stop: &watch::Receiver<bool>) -> sqlx::Result<u64> {
        let mut count = 0;
        while !*stop.borrow() && self.refund().await? {
            count += 1;
        }
        while !*stop.borrow() && self.lifecycle().await? {
            count += 1;
        }
        while !*stop.borrow()
            && callback::reconcile(&self.service, &self.settings, None, &HeaderMap::new()).await?
        {
            count += 1;
        }
        Ok(count)
    }

    async fn lifecycle(&self) -> sqlx::Result<bool> {
        let db = &self.service.db;
        let claim = sqlx::query("UPDATE subscription_lifecycle_reconciliations
            SET status='processing',attempt_count=attempt_count+1,last_attempt_at=clock_timestamp()
            WHERE subscription_id IN (SELECT subscription_id FROM subscription_lifecycle_reconciliations
            WHERE (status='pending' AND (next_attempt_at IS NULL OR next_attempt_at<=now()))
            OR (status='processing' AND last_attempt_at<now()-interval '5 minutes')
            ORDER BY updated_at,subscription_id LIMIT 1 FOR UPDATE SKIP LOCKED)
            RETURNING subscription_id,enrollment_id,desired_action,last_attempt_at")
            .fetch_optional(db).await?;
        let Some(job) = claim else { return Ok(false) };
        let id: Uuid = job.get("subscription_id");
        let action: &str = job.get("desired_action");
        let started: PrimitiveDateTime = job.get("last_attempt_at");
        // Serialize the side effect with refund and late payment. An old
        // suspend can never acknowledge a resume that replaced it.
        let mut tx = db.begin().await?;
        let status = sqlx::query_scalar::<_, String>(
            "SELECT status FROM subscriptions
            WHERE id=$1 FOR UPDATE",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let current = sqlx::query_scalar::<_, String>(
            "SELECT desired_action FROM subscription_lifecycle_reconciliations
            WHERE subscription_id=$1 AND status='processing' AND last_attempt_at=$2 FOR UPDATE",
        )
        .bind(id)
        .bind(started)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(desired) = current else {
            return Ok(true);
        };
        if desired != action {
            sqlx::query(
                "UPDATE subscription_lifecycle_reconciliations SET status='pending',
                next_attempt_at=now(),attempt_count=0,last_error=NULL WHERE subscription_id=$1",
            )
            .bind(id)
            .execute(&mut *tx)
            .await?;
        } else {
            let error = match status.as_deref() {
                Some("cancelled") => None,
                None => Some("subscription unavailable".to_owned()),
                _ => {
                    callback::academic(
                        &self.service,
                        &self.settings,
                        job.get("enrollment_id"),
                        action,
                        &HeaderMap::new(),
                    )
                    .await
                }
            };
            let max = provider::number("PAYMENT_RECONCILIATION_MAX_ATTEMPTS", 10);
            sqlx::query("UPDATE subscription_lifecycle_reconciliations SET
                status=CASE WHEN $2::text IS NULL THEN 'active' WHEN attempt_count>=$3 THEN 'terminal_failed' ELSE 'pending' END,
                last_error=$2, next_attempt_at=CASE WHEN $2 IS NOT NULL AND attempt_count<$3
                    THEN clock_timestamp()+attempt_count*interval '5 minutes' END,
                completed_at=CASE WHEN $2 IS NULL THEN clock_timestamp() ELSE completed_at END
                WHERE subscription_id=$1")
                .bind(id).bind(error).bind(max).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(true)
    }

    async fn refund(&self) -> sqlx::Result<bool> {
        let mut tx = self.service.db.begin().await?;
        let job = sqlx::query(
            "SELECT r.transaction_id,t.enrollment_id FROM transaction_refunds r
            JOIN transactions t ON t.id=r.transaction_id AND t.deleted_at IS NULL
            WHERE r.status='pending' AND (r.next_attempt_at IS NULL OR r.next_attempt_at<=now())
            ORDER BY r.created_at,r.transaction_id LIMIT 1 FOR UPDATE OF r SKIP LOCKED",
        )
        .fetch_optional(&mut *tx)
        .await?;
        let Some(job) = job else { return Ok(false) };
        let error = self.end_refunded(job.get("enrollment_id")).await.err();
        sqlx::query("UPDATE transaction_refunds SET attempt_count=attempt_count+1,last_error=$2,
            status=CASE WHEN $2::text IS NULL THEN 'completed' ELSE 'pending' END,
            next_attempt_at=CASE WHEN $2 IS NOT NULL THEN now()+least(attempt_count+1,72)*interval '5 minutes' END,
            completed_at=CASE WHEN $2 IS NULL THEN now() ELSE completed_at END
            WHERE transaction_id=$1")
            .bind(job.get::<Uuid,_>("transaction_id")).bind(error).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn end_refunded(&self, enrollment: Uuid) -> Result<(), String> {
        let mut action = "end";
        for _ in 0..3 {
            let base = provider::value("ACADEMIC_SERVICE_URL", "http://localhost:8081");
            let url = format!(
                "{}/internal/enrollments/{enrollment}/{action}",
                base.trim_end_matches('/')
            );
            let reply = self
                .settings
                .academic
                .put(url)
                .header(
                    "X-Internal-Service-Credential",
                    self.service.internal.as_ref(),
                )
                .json(&serde_json::json!({}))
                .send()
                .await
                .map_err(|_| "academic refund request failed")?;
            let code = reply.status();
            if code.as_u16() == 409 {
                if action == "release" {
                    return Ok(());
                }
                if action == "end" {
                    action = "release";
                    continue;
                }
            }
            if !code.is_success() {
                return Err(format!(
                    "academic service returned status code {}",
                    code.as_u16()
                ));
            }
            let data: serde_json::Value = reply
                .json()
                .await
                .map_err(|_| "invalid academic refund response")?;
            let status = data["data"]["status"].as_str().unwrap_or_default();
            if status == "dropped" {
                return Ok(());
            }
            if action == "release" && matches!(status, "active" | "suspended") {
                action = "end";
                continue;
            }
            let status = status.replace(
                &*String::from_utf8_lossy(&self.service.internal),
                "[redacted]",
            );
            return Err(format!(
                "academic refund transition not complete (status {}, enrollment {status})",
                code.as_u16()
            ));
        }
        Err("academic refund transition not complete (status 409, enrollment )".into())
    }
}
