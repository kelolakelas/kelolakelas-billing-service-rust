use super::{Workers, provider};
use crate::invoice::checkout::{Claim, store_invoice};
use sqlx::{PgConnection, Row, postgres::PgRow};
use time::Date;
use tokio::sync::watch;
use uuid::Uuid;

impl Workers {
    pub(super) async fn renewals(&self, stop: &watch::Receiver<bool>) -> sqlx::Result<u64> {
        let grace = provider::number("SUBSCRIPTION_GRACE_PERIOD_DAYS", 7);
        let due = sqlx::query_scalar::<_, Uuid>(
            "SELECT id FROM subscriptions
            WHERE status='active' AND next_billing_date<=current_date+$1::int
            ORDER BY next_billing_date,id",
        )
        .bind(grace)
        .fetch_all(&self.service.db)
        .await?;
        let mut count = 0;
        for id in due {
            if *stop.borrow() {
                break;
            }
            match self.renew(id, grace).await {
                Ok(()) => count += 1,
                Err(_) => eprintln!("billing worker=Renewal renewal_failed"),
            }
        }
        Ok(count)
    }

    async fn renew(&self, id: Uuid, grace: i64) -> sqlx::Result<()> {
        let mut tx = self.service.db.begin().await?;
        let sub = sqlx::query(
            "SELECT enrollment_id,tenant_id,parent_id,next_billing_date,billing_email,class_name,parent_name,
            now()>next_billing_date+$2::int AS overdue FROM subscriptions
            WHERE id=$1 AND status='active' AND next_billing_date<=current_date+$2::int FOR UPDATE",
        )
        .bind(id)
        .bind(grace)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(sub) = sub else { return Ok(()) };
        let period: Date = sub.get("next_billing_date");
        let invoice = sqlx::query(
            "SELECT id,status,merchant_order_id,checkout_session_url,gross_amount,billing_email,
            payment_link_sent_at IS NULL AS first_link FROM transactions
            WHERE subscription_id=$1 AND billing_period_start=$2 AND deleted_at IS NULL FOR UPDATE",
        )
        .bind(id)
        .bind(period)
        .fetch_optional(&mut *tx)
        .await?;
        if invoice
            .as_ref()
            .is_some_and(|r| r.get::<&str, _>("status") == "paid")
        {
            return Ok(());
        }
        if sub.get::<bool, _>("overdue") {
            sqlx::query("UPDATE subscriptions SET status='suspended',updated_at=now() WHERE id=$1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            sqlx::query("INSERT INTO subscription_lifecycle_reconciliations(subscription_id,enrollment_id,desired_action,status,next_attempt_at)
                VALUES($1,$2,'suspend','pending',now()) ON CONFLICT(subscription_id) DO UPDATE
                SET desired_action='suspend',status='pending',next_attempt_at=now(),attempt_count=0,last_error=NULL")
                .bind(id).bind(sub.get::<Uuid,_>("enrollment_id")).execute(&mut *tx).await?;
            return tx.commit().await;
        }
        let invoice = match invoice {
            Some(row) => row,
            None => self.create_period(&mut tx, id, period, &sub).await?,
        };
        let invoice_id: Uuid = invoice.get("id");
        let email: &str = invoice.get("billing_email");
        let class: &str = sub.get("class_name");
        let amount: i64 = invoice.get("gross_amount");
        let order: &str = invoice.get("merchant_order_id");
        let link = match invoice.get::<Option<String>, _>("checkout_session_url") {
            Some(link) if !link.is_empty() => link,
            _ => {
                let started = sqlx::query_scalar("UPDATE transactions SET status='creating',
                    invoice_claimed_at=clock_timestamp(),invoice_failure_reason=NULL,updated_at=now()
                    WHERE id=$1 AND checkout_session_url IS NULL AND (status IN ('pending','failed')
                    OR (status='creating' AND (invoice_claimed_at IS NULL OR invoice_claimed_at<=now()-$2*interval '1 minute')))
                    RETURNING invoice_claimed_at").bind(invoice_id).bind(self.settings.lease)
                    .fetch_optional(&mut *tx).await?;
                let Some(started) = started else {
                    return Ok(());
                };
                let claim = Claim {
                    id: invoice_id,
                    order: order.into(),
                    amount,
                    method: "VC".into(),
                    started,
                };
                let issued =
                    provider::inquiry(&self.settings, (email, "", ""), order, "VC", amount, class)
                        .await
                        .map_err(sqlx::Error::Protocol)?;
                store_invoice(&mut tx, &claim, &issued, self.settings.days)
                    .await
                    .map_err(|_| sqlx::Error::Protocol("renewal claim lost".into()))?;
                issued.payment_url
            }
        };
        let is_first = invoice.get::<bool, _>("first_link");
        let tenant_id: Uuid = sub.get("tenant_id");
        let parent_id: Uuid = sub.get("parent_id");
        let enrollment_id: Uuid = sub.get("enrollment_id");
        if !email.is_empty() && self.settings.configured_email() {
            let first = is_first;
            let claimed = if first {
                sqlx::query(
                    "UPDATE transactions SET payment_link_sent_at=now(),updated_at=now()
                    WHERE id=$1 AND status='pending' AND payment_link_sent_at IS NULL",
                )
                .bind(invoice_id)
                .execute(&mut *tx)
                .await?
            } else {
                sqlx::query("UPDATE transactions SET last_reminder_sent_at=now(),reminder_count=reminder_count+1,updated_at=now()
                    WHERE id=$1 AND status='pending' AND (last_reminder_sent_at IS NULL OR last_reminder_sent_at<=now()-$2*interval '1 day')")
                    .bind(invoice_id).bind(provider::number("SUBSCRIPTION_PAYMENT_REMINDER_INTERVAL_DAYS",3))
                    .execute(&mut *tx).await?
            };
            if claimed.rows_affected() == 1 {
                let parent = provider::escape(sub.get("parent_name"));
                let class = provider::escape(class);
                let link = provider::escape(&link);
                let order = provider::escape(order);
                let html = format!(
                    "Hello {parent},<br>Tagihan {class} untuk periode {period} sebesar IDR {amount} jatuh tempo {period}.<br><a href=\"{link}\">Bayar sekarang</a><br>Reference: {order}<br>Email reminder ini dapat diabaikan jika pembayaran sudah dilakukan."
                );
                let subject = if first {
                    "Payment link subscription"
                } else {
                    "Payment reminder subscription"
                };
                if !self.settings.outcome(email, subject, &html).await {
                    return Err(sqlx::Error::Protocol("renewal mail failed".into()));
                }
            }
        }
        tx.commit().await?;
        if is_first {
            let key = format!("billing:renewal:{invoice_id}");
            let _ = self
                .settings
                .notify_chat(
                    tenant_id,
                    parent_id,
                    "billing_renewal",
                    "Tagihan perpanjangan kelas Anda sudah tersedia.",
                    &key,
                    (!enrollment_id.is_nil()).then_some(enrollment_id),
                    invoice_id,
                )
                .await;
        }
        Ok(())
    }

    async fn create_period(
        &self,
        conn: &mut PgConnection,
        id: Uuid,
        period: Date,
        sub: &PgRow,
    ) -> sqlx::Result<PgRow> {
        let base = sqlx::query("SELECT id,payment_gateway_fee,CASE WHEN voucher_id IS NULL THEN gross_amount
            ELSE subtotal_amount END AS gross FROM transactions WHERE enrollment_id=$1 AND deleted_at IS NULL
            ORDER BY created_at DESC,id LIMIT 1")
            .bind(sub.get::<Uuid,_>("enrollment_id")).fetch_one(&mut *conn).await?;
        let gross: i64 = base.get("gross");
        let gateway: i64 = base.get("payment_gateway_fee");
        let fee = provider::fee(&self.service, gross, gateway)
            .await
            .map_err(|_| sqlx::Error::Protocol("renewal fee unavailable".into()))?;
        sqlx::query("INSERT INTO transactions(merchant_order_id,tenant_id,parent_id,student_id,enrollment_id,
            subtotal_amount,discount_amount,gross_amount,platform_fee,payment_gateway_fee,net_amount,
            platform_fee_policy_version,platform_fee_percent_bps,platform_fee_fixed,subscription_id,billing_period_start,
            billing_email,class_name,currency,status,is_sandbox,payment_gateway_provider)
            SELECT $1,tenant_id,parent_id,student_id,enrollment_id,subtotal_amount,
            CASE WHEN voucher_id IS NULL THEN discount_amount ELSE 0 END,$2,$3,payment_gateway_fee,$4,$5,$6,$7,$8,$9,
            $10,$11,currency,'pending',is_sandbox,payment_gateway_provider FROM transactions WHERE id=$12
            RETURNING id,status,merchant_order_id,checkout_session_url,gross_amount,billing_email,true AS first_link")
            .bind(format!("renewal-{}",Uuid::new_v4())).bind(gross).bind(fee.amount).bind(gross-fee.amount-gateway)
            .bind(fee.version).bind(fee.bps).bind(fee.fixed).bind(id).bind(period)
            .bind(sub.get::<&str,_>("billing_email")).bind(sub.get::<&str,_>("class_name"))
            .bind(base.get::<Uuid,_>("id")).fetch_one(conn).await
    }
}
