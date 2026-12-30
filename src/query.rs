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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_defaults_bounds_and_response_shape() {
        let p = Params::new(None).page().unwrap();
        assert_eq!((p.number, p.size, p.offset()), (1, 20, 0));

        let p = Params::new(Some("page=3&page_size=25".into()))
            .page()
            .unwrap();
        assert_eq!((p.number, p.size, p.offset()), (3, 25, 50));
        let body = p.response(vec![serde_json::json!({"id": 1})], 51);
        assert_eq!(body["pagination"]["total_pages"], 3);
        assert_eq!(body["pagination"]["total_items"], 51);

        let exact = Page {
            number: 1,
            size: 10,
        }
        .response(vec![], 20);
        assert_eq!(exact["pagination"]["total_pages"], 2);

        for bad in [
            "page=0",
            "page=-1",
            "page=abc",
            "page_size=0",
            "page_size=101",
        ] {
            assert!(Params::new(Some(bad.into())).page().is_err(), "{bad}");
        }
    }

    #[test]
    fn range_validates_bounds_and_format() {
        let (a, b) = Params::new(None)
            .range("from", "to", "bad")
            .expect("default 30d window");
        assert_eq!((b - a).whole_days(), 29);

        let (a, b) = Params::new(Some("from=2026-01-01&to=2026-01-31".into()))
            .range("from", "to", "bad")
            .unwrap();
        assert_eq!((b - a).whole_days(), 30);

        for bad in [
            "from=2026-02-01&to=2026-01-01",
            "from=2025-01-01&to=2026-01-03",
            "from=2026-13-01&to=2026-12-01",
        ] {
            assert!(
                Params::new(Some(bad.into()))
                    .range("from", "to", "bad")
                    .is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn filters_validate_status_date_basis_and_uuids() {
        let export_defaults = Params::new(None).filters(true).unwrap();
        assert_eq!(export_defaults.status, "paid");
        assert_eq!(export_defaults.column, "paid_at");
        assert!(export_defaults.from.is_some() && export_defaults.to.is_some());

        let list_defaults = Params::new(None).filters(false).unwrap();
        assert_eq!(list_defaults.status, "");
        assert_eq!(list_defaults.column, "created_at");

        let sid = Uuid::new_v4();
        let eid = Uuid::new_v4();
        let ok = Params::new(Some(format!(
            "status=refunded&date_by=paid_at&student_id={sid}&enrollment_id={eid}&date_from=2026-01-01&date_to=2026-01-02&search=ORD"
        )))
        .filters(false)
        .unwrap();
        assert_eq!(ok.status, "refunded");
        assert_eq!(ok.student, Some(sid));
        assert_eq!(ok.enrollment, Some(eid));
        assert_eq!(ok.search, "ORD");

        for bad in [
            "status=unknown",
            "date_by=updated_at",
            "student_id=not-a-uuid",
            "enrollment_id=123",
            "date_from=01-01-2026",
            "date_to=bad",
            "page_size=500",
        ] {
            assert!(
                Params::new(Some(bad.into())).filters(false).is_err(),
                "{bad}"
            );
        }
    }
}
