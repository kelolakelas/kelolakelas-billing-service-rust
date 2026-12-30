mod recovery;
mod renewal;

use super::{
    Service,
    provider::{self, Settings},
};
use std::{sync::Arc, time::Duration};
use tokio::{sync::watch, task::JoinSet};
use uuid::Uuid;

#[derive(Clone)]
pub struct Workers {
    service: Service,
    settings: Arc<Settings>,
}

#[derive(Clone, Copy, Debug)]
enum Job {
    PrivateEmail,
    Expiry,
    Recovery,
    Renewal,
}

impl Workers {
    pub(super) fn new(service: Service, settings: Arc<Settings>) -> Self {
        Self { service, settings }
    }

    pub fn start(self, stop: watch::Receiver<bool>) -> Result<JoinSet<()>, &'static str> {
        let mut schedule = vec![(Job::PrivateEmail, 1)];
        for (job, flag, interval, default) in [
            (
                Job::Expiry,
                "TRANSACTION_EXPIRY_WORKER_ENABLED",
                "TRANSACTION_EXPIRY_WORKER_INTERVAL_MINUTES",
                5,
            ),
            (
                Job::Recovery,
                "PAYMENT_RECONCILIATION_WORKER_ENABLED",
                "PAYMENT_RECONCILIATION_WORKER_INTERVAL_MINUTES",
                1,
            ),
            (
                Job::Renewal,
                "SUBSCRIPTION_WORKER_ENABLED",
                "SUBSCRIPTION_WORKER_INTERVAL_MINUTES",
                1440,
            ),
        ] {
            let fallback = if matches!(job, Job::Renewal) {
                "false"
            } else {
                "true"
            };
            match provider::value(flag, fallback).as_str() {
                "true" => schedule.push((job, provider::number(interval, default))),
                "false" => (),
                _ => return Err("invalid worker flag"),
            }
        }
        let mut tasks = JoinSet::new();
        for (job, minutes) in schedule {
            let worker = self.clone();
            let mut signal = stop.clone();
            tasks.spawn(async move {
                let mut ticks =
                    tokio::time::interval(Duration::from_secs((minutes as u64).saturating_mul(60)));
                ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                while !*signal.borrow() {
                    tokio::select! {
                        biased;
                        _ = signal.changed() => break,
                        _ = ticks.tick() => {
                            let result = match job {
                                Job::PrivateEmail => worker.private_email(&signal).await,
                                Job::Expiry => worker.expiry(&signal).await,
                                Job::Recovery => worker.recovery(&signal).await,
                                Job::Renewal => worker.renewals(&signal).await,
                            };
                            match result {
                                Ok(count) => eprintln!("billing worker={job:?} processed={count}"),
                                Err(_) => eprintln!("billing worker={job:?} sweep_failed"),
                            }
                        }
                    }
                }
                eprintln!("billing worker={job:?} stopped");
            });
        }
        Ok(tasks)
    }

    async fn private_email(&self, stop: &watch::Receiver<bool>) -> sqlx::Result<u64> {
        if !self.settings.configured_email() {
            return Ok(0);
        }
        let ids = sqlx::query_scalar::<_, Uuid>("SELECT id FROM transactions
            WHERE deleted_at IS NULL AND private_schedule_request AND status='pending'
            AND invoice_expires_at>now() AND checkout_session_url<>'' AND billing_email<>''
            AND private_payment_email_sent_at IS NULL
            AND (private_payment_email_claimed_at IS NULL OR private_payment_email_claimed_at<now()-interval '10 minutes')
            ORDER BY created_at,id LIMIT 100").fetch_all(&self.service.db).await?;
        let mut count = 0;
        for id in ids {
            if *stop.borrow() {
                break;
            }
            provider::email(&self.service, &self.settings, id).await;
            count += 1;
        }
        Ok(count)
    }

    async fn expiry(&self, stop: &watch::Receiver<bool>) -> sqlx::Result<u64> {
        use sqlx::Row;
        let mut total = 0;
        while !*stop.borrow() {
            // The Go schema trigger releases the voucher in this same statement.
            let rows = sqlx::query(
                "WITH due AS (
                SELECT id FROM transactions WHERE deleted_at IS NULL AND status='pending'
                AND invoice_expires_at<=now() ORDER BY invoice_expires_at,id LIMIT 200 FOR UPDATE SKIP LOCKED
            ), expired AS (
                UPDATE transactions SET status='expired',expired_at=now(),updated_at=now()
                FROM due WHERE transactions.id=due.id
                RETURNING transactions.id,transactions.tenant_id,transactions.parent_id,
                    transactions.enrollment_id,transactions.subscription_id,transactions.billing_period_start
            ), released AS (
                INSERT INTO payment_reconciliations(transaction_id,enrollment_id,kind,status,next_attempt_at)
                SELECT id,enrollment_id,'release','pending',now() FROM expired
                WHERE enrollment_id<>'00000000-0000-0000-0000-000000000000'
                AND (id=enrollment_id OR subscription_id IS NULL OR billing_period_start IS NULL)
                ON CONFLICT(transaction_id) DO NOTHING
            ) SELECT id,tenant_id,parent_id,enrollment_id FROM expired",
            )
            .fetch_all(&self.service.db)
            .await?;
            let count = rows.len() as u64;
            for row in rows {
                let id: Uuid = row.get("id");
                let tenant_id: Uuid = row.get("tenant_id");
                let parent_id: Uuid = row.get("parent_id");
                let enrollment_id: Uuid = row.get("enrollment_id");
                let key = format!("billing:expired:{id}");
                let _ = self
                    .settings
                    .notify_chat(
                        tenant_id,
                        parent_id,
                        "billing_expired",
                        "Tagihan pembayaran kelas telah kedaluwarsa.",
                        &key,
                        (!enrollment_id.is_nil()).then_some(enrollment_id),
                        id,
                    )
                    .await;
            }
            total += count;
            if count == 0 {
                break;
            }
        }
        Ok(total)
    }
}
