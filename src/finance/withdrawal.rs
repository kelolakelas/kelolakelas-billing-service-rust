use super::*;
const BAD: Error = Error(StatusCode::BAD_REQUEST, "Invalid withdrawal request");
const MISSING: Error = Error(StatusCode::NOT_FOUND, "Withdrawal not found");
const BALANCE: Error = Error(
    StatusCode::UNPROCESSABLE_ENTITY,
    "Insufficient available balance",
);
const NO_PRIMARY: Error = Error(
    StatusCode::UNPROCESSABLE_ENTITY,
    "Tenant has no primary bank account",
);
const STATE: Error = Error(
    StatusCode::CONFLICT,
    "Withdrawal cannot be cancelled in its current status",
);
const FAILED: Error = WITHDRAWAL_ERROR;

#[derive(Deserialize)]
struct Request {
    amount: i64,
    idempotency_key: String,
    bank_account_id: Option<String>,
}

async fn wallet(conn: &mut PgConnection, tenant: Uuid, missing: Error) -> Result<(Uuid, i64, i64)> {
    sqlx::query_as(
        "SELECT id,available_balance,pending_balance FROM wallets WHERE tenant_id=$1 FOR UPDATE",
    )
    .bind(tenant)
    .fetch_optional(conn)
    .await
    .map_err(|_| FAILED)?
    .ok_or(missing)
}
async fn balance(
    conn: &mut PgConnection,
    wallet: Uuid,
    available: i64,
    pending: i64,
) -> Result<()> {
    sqlx::query("UPDATE wallets SET available_balance=$1,pending_balance=$2 WHERE id=$3")
        .bind(available)
        .bind(pending)
        .bind(wallet)
        .execute(conn)
        .await
        .map_err(|_| FAILED)?;
    Ok(())
}
async fn ledger(
    conn: &mut PgConnection,
    wallet: Uuid,
    id: Uuid,
    amount: i64,
    kind: &str,
    description: &str,
) -> Result<()> {
    sqlx::query("INSERT INTO ledger_entries(id,wallet_id,reference_id,reference_type,amount,entry_type,description) VALUES($1,$2,$3,'withdrawal',$4,$5,$6)")
 .bind(Uuid::new_v4()).bind(wallet).bind(id).bind(amount).bind(kind).bind(description).execute(conn).await.map_err(|_|FAILED)?;
    Ok(())
}
async fn read(conn: &mut PgConnection, id: Uuid, platform: bool) -> Result<Value> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!("{WITHDRAWAL}id=$1")))
        .bind(id)
        .fetch_one(conn)
        .await
        .map_err(|_| FAILED)?;
    Ok(withdrawal_row(row, platform))
}
pub(super) async fn request(State(s): State<Service>, h: HeaderMap, b: Bytes) -> Result<Response> {
    let tenant = tenant(&s, &h, "billing:withdraw").await?;
    let input: Request = parse(&b, BAD)?;
    let key = input.idempotency_key.trim();
    let amount = input.amount;
    let account = input
        .bank_account_id
        .filter(|v| !v.is_empty())
        .map(|v| Uuid::parse_str(&v).map_err(|_| BAD))
        .transpose()?;
    if key.is_empty() || key.len() > 255 || amount <= 0 {
        return Err(BAD);
    }
    let mut tx = s.db.begin().await.map_err(|_| FAILED)?;
    let (wallet, available, pending) = wallet(&mut tx, tenant, BALANCE).await?;
    if let Some(row)=sqlx::query("SELECT id,amount,bank_account_id FROM withdrawals WHERE tenant_id=$1 AND idempotency_key=$2").bind(tenant).bind(key).fetch_optional(&mut *tx).await.map_err(|_|FAILED)?{
 if row.get::<i64,_>("amount")!=amount||account.is_some_and(|a|a!=row.get::<Uuid,_>("bank_account_id")){return Err(Error(StatusCode::CONFLICT,"Idempotency key already used with a different request"))}
 let data=read(&mut tx,row.get("id"),false).await?;
 tx.commit().await.map_err(|_|FAILED)?;
 return Ok(created("Withdrawal requested successfully",data))
 }
    let minimum = std::env::var("WITHDRAWAL_MINIMUM_AMOUNT")
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(50000);
    if amount < minimum {
        return Err(Error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Withdrawal amount below minimum",
        ));
    }
    if sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM withdrawals WHERE tenant_id=$1 AND status IN ('requested','processing'))").bind(tenant).fetch_one(&mut *tx).await.map_err(|_|FAILED)?{return Err(Error(StatusCode::CONFLICT,"An open withdrawal request already exists"))}
    if amount > available {
        return Err(BALANCE);
    }
    if account == Some(Uuid::nil()) {
        return Err(BAD);
    }
    let row=sqlx::query("SELECT id,is_primary,bank_code,account_number,account_name FROM bank_accounts WHERE tenant_id=$1 AND deleted_at IS NULL AND (id=$2 OR ($2 IS NULL AND is_primary)) FOR UPDATE").bind(tenant).bind(account).fetch_optional(&mut *tx).await.map_err(|_|FAILED)?.ok_or(if account.is_none(){NO_PRIMARY}else{MISSING})?;
    if !row.get::<bool, _>("is_primary") {
        return Err(NO_PRIMARY);
    }
    if pending < 0 {
        return Err(FAILED);
    }
    let id = Uuid::new_v4();
    balance(
        &mut tx,
        wallet,
        available - amount,
        pending.checked_add(amount).ok_or(FAILED)?,
    )
    .await?;
    sqlx::query("INSERT INTO withdrawals(id,tenant_id,bank_account_id,amount,net_amount,admin_fee,status,idempotency_key,bank_code_snapshot,account_number_snapshot,account_name_snapshot) VALUES($1,$2,$3,$4,$4,0,'requested',$5,$6,$7,$8)")
 .bind(id).bind(tenant).bind(row.get::<Uuid,_>("id")).bind(amount).bind(key).bind(row.get::<String,_>("bank_code")).bind(row.get::<String,_>("account_number")).bind(row.get::<String,_>("account_name")).execute(&mut *tx).await.map_err(|_|FAILED)?;
    ledger(
        &mut tx,
        wallet,
        id,
        -amount,
        "withdrawal_hold",
        &format!("Withdrawal hold for request {id}"),
    )
    .await?;
    let data = read(&mut tx, id, false).await?;
    tx.commit().await.map_err(|_| FAILED)?;
    Ok(created("Withdrawal requested successfully", data))
}
enum Action {
    Cancel(Uuid),
    Decision {
        actor: Uuid,
        paid: bool,
        detail: String,
    },
}
async fn finish(s: &Service, id: Uuid, action: Action) -> Result<Response> {
    let mut tx = s.db.begin().await.map_err(|_| FAILED)?;
    let tenant = match action {
        Action::Cancel(t) => t,
        Action::Decision { .. } => {
            sqlx::query_scalar("SELECT tenant_id FROM withdrawals WHERE id=$1")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|_| FAILED)?
                .ok_or(MISSING)?
        }
    };
    let (wallet, available, pending) = wallet(&mut tx, tenant, MISSING).await?;
    let (amount, status): (i64, String) = sqlx::query_as(
        "SELECT amount,status FROM withdrawals WHERE id=$1 AND tenant_id=$2 FOR UPDATE",
    )
    .bind(id)
    .bind(tenant)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| FAILED)?
    .ok_or(MISSING)?;
    if status != "requested" {
        return Err(STATE);
    }
    if amount <= 0 || pending < amount {
        return Err(FAILED);
    }
    let paid = matches!(action, Action::Decision { paid: true, .. });
    let platform = matches!(action, Action::Decision { .. });
    let description = match action {
        Action::Cancel(_) => {
            sqlx::query("UPDATE withdrawals SET status='cancelled',cancelled_at=now() WHERE id=$1")
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(|_| FAILED)?;
            format!("Withdrawal release for cancelled request {id}")
        }
        Action::Decision { actor, detail, .. } => {
            let status = if paid { "paid" } else { "rejected" };
            sqlx::query("UPDATE withdrawals SET status=$2,decided_by=$3,decided_at=now(),processed_at=now(),transfer_reference=CASE WHEN $2='paid' THEN $4 ELSE transfer_reference END,reject_reason=CASE WHEN $2='rejected' THEN $4 ELSE reject_reason END WHERE id=$1")
 .bind(id).bind(status).bind(actor).bind(detail).execute(&mut *tx).await.map_err(|e|write_error(e,Error(StatusCode::CONFLICT,"Transfer reference already used"),FAILED))?;
            format!("Manual withdrawal {status} for request {id}")
        }
    };
    let available = if paid {
        available
    } else {
        available.checked_add(amount).ok_or(FAILED)?
    };
    balance(&mut tx, wallet, available, pending - amount).await?;
    ledger(
        &mut tx,
        wallet,
        id,
        amount,
        "withdrawal_release",
        &description,
    )
    .await?;
    if paid {
        ledger(
            &mut tx,
            wallet,
            id,
            -amount,
            "withdrawal_paid",
            &description,
        )
        .await?
    }
    let data = read(&mut tx, id, platform).await?;
    tx.commit().await.map_err(|_| FAILED)?;
    Ok(if platform {
        json_response(StatusCode::OK, json!({"status":"success","data":data}))
    } else {
        success("Withdrawal cancelled successfully", data)
    })
}
pub(super) async fn cancel(
    State(s): State<Service>,
    h: HeaderMap,
    Path(raw): Path<String>,
) -> Result<Response> {
    let tenant = tenant(&s, &h, "billing:withdraw").await?;
    finish(
        &s,
        id(&raw, "Invalid withdrawal ID")?,
        Action::Cancel(tenant),
    )
    .await
}
#[derive(Deserialize)]
struct Paid {
    transfer_reference: String,
}
#[derive(Deserialize)]
struct Reject {
    reason: String,
}
pub(super) async fn paid(
    State(s): State<Service>,
    h: HeaderMap,
    Path(raw): Path<String>,
    b: Bytes,
) -> Result<Response> {
    let actor = auth::platform(&s, &h).await?;
    let invalid = Error(StatusCode::BAD_REQUEST, "Transfer reference required");
    let detail = parse::<Paid>(&b, invalid)?.transfer_reference;
    if detail.is_empty() || detail.chars().count() > 255 {
        return Err(invalid);
    }
    decide(&s, actor, raw, true, detail).await
}
pub(super) async fn reject(
    State(s): State<Service>,
    h: HeaderMap,
    Path(raw): Path<String>,
    b: Bytes,
) -> Result<Response> {
    let actor = auth::platform(&s, &h).await?;
    let invalid = Error(StatusCode::BAD_REQUEST, "Reason required");
    let detail = parse::<Reject>(&b, invalid)?.reason;
    if detail.is_empty() || detail.chars().count() > 2000 {
        return Err(invalid);
    }
    decide(&s, actor, raw, false, detail).await
}
async fn decide(
    s: &Service,
    actor: Uuid,
    raw: String,
    paid: bool,
    detail: String,
) -> Result<Response> {
    let id = id(&raw, "Invalid withdrawal ID")?;
    let detail = detail.trim().to_owned();
    if detail.is_empty() || detail.len() > if paid { 255 } else { 2000 } {
        return Err(BAD);
    }
    finish(
        s,
        id,
        Action::Decision {
            actor,
            paid,
            detail,
        },
    )
    .await
}
