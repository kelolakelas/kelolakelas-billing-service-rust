use crate::{Error, Result, auth::Scope};
use axum::http::StatusCode;
use sqlx::{Postgres, QueryBuilder};
use std::collections::HashMap;
use time::{Date, Duration, OffsetDateTime, macros::format_description};
use uuid::Uuid;

pub struct Params(HashMap<String, String>);
pub struct Page {
    pub number: i64,
    pub size: i64,
}
impl Page {
    pub fn offset(&self) -> i64 {
        (self.number - 1).saturating_mul(self.size)
    }
    pub fn response(&self, items: Vec<serde_json::Value>, total: i64) -> serde_json::Value {
        serde_json::json!({"items":items,"pagination":{"page":self.number,"page_size":self.size,
            "total_items":total,"total_pages":total/self.size+i64::from(total%self.size!=0)}})
    }
}
pub struct Filters {
    status: String,
    student: Option<Uuid>,
    enrollment: Option<Uuid>,
    search: String,
    pub column: &'static str,
    pub from: Option<Date>,
    pub to: Option<Date>,
}
fn invalid(message: &'static str) -> Error {
    Error(StatusCode::BAD_REQUEST, message)
}
const DATE: &[time::format_description::BorrowedFormatItem<'_>] =
    format_description!("[year]-[month]-[day]");

impl Params {
    pub fn new(query: Option<String>) -> Self {
        let mut params = HashMap::new();
        for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
            params
                .entry(key.into_owned())
                .or_insert_with(|| value.into_owned());
        }
        Self(params)
    }
    pub fn has(&self, key: &str) -> bool {
        self.0.contains_key(key)
    }
    pub fn get(&self, key: &str) -> &str {
        self.0.get(key).map(String::as_str).unwrap_or("")
    }
    pub fn page(&self) -> Result<Page> {
        let number = |key: &str, default| match self.get(key) {
            "" => Ok(default),
            v => v
                .parse::<i64>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or(invalid("Invalid pagination")),
        };
        let page = Page {
            number: number("page", 1)?,
            size: number("page_size", 20)?,
        };
        if page.size > 100 {
            return Err(invalid("Invalid pagination"));
        }
        Ok(page)
    }
    pub fn range(&self, from: &str, to: &str, message: &'static str) -> Result<(Date, Date)> {
        let today = OffsetDateTime::now_utc().date();
        let date = |key: &str, default| match self.0.get(key) {
            None => Ok(default),
            Some(v) => Date::parse(v, DATE).map_err(|_| invalid(message)),
        };
        let start = date(from, today - Duration::days(29))?;
        let end = date(to, today)?;
        if start > end || (end - start).whole_days() >= 366 {
            return Err(invalid(message));
        }
        Ok((start, end))
    }
    pub fn filters(&self, export: bool) -> Result<Filters> {
        let status = match self.get("status") {
            "" if export => "paid",
            s @ ("" | "paid" | "creating" | "pending" | "failed" | "expired" | "cancelled"
            | "refunded") => s,
            _ => return Err(invalid("Invalid transaction status")),
        };
        let column = match self.get("date_by") {
            "" if export => "paid_at",
            "" | "created_at" => "created_at",
            "paid_at" => "paid_at",
            _ => return Err(invalid("Invalid date basis")),
        };
        if !export {
            self.page()?;
        }
        let id = |key: &str, message| match self.get(key) {
            "" => Ok(None),
            s => Uuid::parse_str(s).map(Some).map_err(|_| invalid(message)),
        };
        let student = id("student_id", "Invalid student_id")?;
        let enrollment = id("enrollment_id", "Invalid enrollment_id")?;
        let date = |key: &str, message| match self.get(key) {
            "" => Ok(None),
            s => Date::parse(s, DATE).map(Some).map_err(|_| invalid(message)),
        };
        let (from, to) = if export {
            let (a, b) = self.range("date_from", "date_to", "Invalid transaction date range")?;
            (Some(a), Some(b))
        } else {
            (
                date("date_from", "Invalid date_from")?,
                date("date_to", "Invalid date_to")?,
            )
        };
        Ok(Filters {
            status: status.into(),
            student,
            enrollment,
            search: self.get("search").into(),
            column,
            from,
            to,
        })
    }
}

pub fn scoped(query: &mut QueryBuilder<Postgres>, scope: &Scope) {
    query.push(" WHERE t.deleted_at IS NULL AND ");
    match scope {
        Scope::Tenant(id) => query.push("t.tenant_id = ").push_bind(*id),
        Scope::Parent(id) => query.push("t.parent_id = ").push_bind(*id),
    };
}

impl Filters {
    pub fn apply(&self, query: &mut QueryBuilder<Postgres>, scope: &Scope) {
        scoped(query, scope);
        if !self.status.is_empty() {
            query
                .push(" AND t.status = ")
                .push_bind(self.status.clone());
        }
        if let Some(id) = self.student {
            query.push(" AND t.student_id = ").push_bind(id);
        }
        if let Some(id) = self.enrollment {
            query.push(" AND t.enrollment_id = ").push_bind(id);
        }
        if !self.search.is_empty() {
            let pattern = format!("%{}%", self.search);
            query
                .push(" AND (t.merchant_order_id ILIKE ")
                .push_bind(pattern.clone())
                .push(" OR t.payment_intent_id ILIKE ")
                .push_bind(pattern)
                .push(")");
        }
        if let Some(from) = self.from {
            query
                .push(" AND t.")
                .push(self.column)
                .push(" >= ")
                .push_bind(from);
        }
        if let Some(to) = self.to {
            query
                .push(" AND t.")
                .push(self.column)
                .push(" < ")
                .push_bind(to)
                .push("::date + 1");
        }
    }
}
