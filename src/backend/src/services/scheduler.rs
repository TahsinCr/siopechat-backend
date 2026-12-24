//! Zero-polling local scheduler (`sleep_until` + `croner` + `misfire_policy`).

use chrono::{DateTime, Local, Utc};
use croner::Cron;
use rusqlite::{params, Row};
use serde_json::json;
use siopechat_protocol::{
    BroadcastEvent, ErrorCode, EventNames, MisfirePolicy, RpcError, ScheduleKind, ScheduleRecord,
};
use tokio::sync::{broadcast, Notify};

use crate::concurrency::now_unix;
use crate::storage::StorageActor;

const RUN_ONCE_GRACE_SECONDS: f64 = 24.0 * 3600.0;

#[derive(Clone)]
pub struct SchedulerService {
    db: StorageActor,
    events: broadcast::Sender<BroadcastEvent>,
    wake: std::sync::Arc<Notify>,
}

impl SchedulerService {
    pub fn new(db: StorageActor, events: broadcast::Sender<BroadcastEvent>) -> Self {
        Self {
            db,
            events,
            wake: std::sync::Arc::new(Notify::new()),
        }
    }

    pub fn wake_handle(&self) -> std::sync::Arc<Notify> {
        std::sync::Arc::clone(&self.wake)
    }

    pub fn compute_next_run_utc(
        kind: ScheduleKind,
        expr: &str,
        after_unix: f64,
    ) -> Result<f64, RpcError> {
        Self::compute_next_run_utc_tz(kind, expr, after_unix, None)
    }

    pub fn compute_next_run_utc_tz(
        kind: ScheduleKind,
        expr: &str,
        after_unix: f64,
        timezone: Option<&str>,
    ) -> Result<f64, RpcError> {
        match kind {
            ScheduleKind::Once => {
                let dt = DateTime::parse_from_rfc3339(expr.trim()).map_err(|e| {
                    RpcError::new(
                        ErrorCode::ValidationError,
                        format!("Invalid RFC3339 timestamp '{expr}': {e}"),
                    )
                })?;
                Ok(dt.with_timezone(&Utc).timestamp_millis() as f64 / 1000.0)
            }
            ScheduleKind::Cron => {
                let cron = Cron::new(expr.trim())
                    .with_seconds_optional()
                    .parse()
                    .map_err(|e| {
                        RpcError::new(
                            ErrorCode::ValidationError,
                            format!("Invalid cron expression '{expr}': {e}"),
                        )
                    })?;
                let base_utc =
                    DateTime::<Utc>::from_timestamp(after_unix as i64, 0).unwrap_or_else(Utc::now);
                let zone = match timezone.map(str::trim) {
                    None | Some("") => None,
                    Some(name)
                        if ["UTC", "Etc/UTC", "GMT"]
                            .iter()
                            .any(|v| name.eq_ignore_ascii_case(v)) =>
                    {
                        Some(chrono_tz::UTC)
                    }
                    Some(name) => Some(name.parse::<chrono_tz::Tz>().map_err(|_| {
                        RpcError::new(
                            ErrorCode::ValidationError,
                            format!("Unknown time zone: {name}"),
                        )
                    })?),
                };
                let next_utc = match zone {
                    Some(zone) => cron
                        .find_next_occurrence(&base_utc.with_timezone(&zone), false)
                        .map(|dt| dt.with_timezone(&Utc)),
                    None => cron
                        .find_next_occurrence(&base_utc.with_timezone(&Local), false)
                        .map(|dt| dt.with_timezone(&Utc)),
                }
                .map_err(|e| {
                    RpcError::new(
                        ErrorCode::ValidationError,
                        format!("No future occurrence for cron '{expr}': {e}"),
                    )
                })?;
                Ok(next_utc.timestamp_millis() as f64 / 1000.0)
            }
        }
    }

    fn row_to_record(r: &Row<'_>) -> rusqlite::Result<ScheduleRecord> {
        let kind_s: String = r.get(2)?;
        let mis_s: String = r.get(6)?;
        Ok(ScheduleRecord {
            id: r.get(0)?,
            name: r.get(1)?,
            kind: if kind_s == "cron" {
                ScheduleKind::Cron
            } else {
                ScheduleKind::Once
            },
            expr: r.get(3)?,
            timezone: r.get(4)?,
            next_run_at_utc: r.get(5)?,
            misfire_policy: if mis_s == "run_once" {
                MisfirePolicy::RunOnce
            } else {
                MisfirePolicy::Skip
            },
            enabled: r.get::<_, i64>(7)? != 0,
            account_key: r.get(8)?,
            chat_id: r.get(9)?,
            model: r.get(10)?,
            effort: r.get(11)?,
            prompt: r.get(12)?,
            notify: r.get::<_, i64>(13)? != 0,
            last_run_at: r.get(14)?,
            last_status: r.get(15)?,
            updated_at: r.get(16)?,
        })
    }

    pub async fn list(&self) -> Result<Vec<ScheduleRecord>, RpcError> {
        self.db
            .query(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, name, kind, expr, timezone, next_run_at_utc, misfire_policy,
                            enabled, account_key, chat_id, model, effort, prompt, notify,
                            last_run_at, last_status, updated_at
                     FROM schedules ORDER BY next_run_at_utc ASC",
                )?;
                let rows = stmt
                    .query_map([], Self::row_to_record)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    pub async fn has_enabled(&self) -> Result<bool, RpcError> {
        let count: i64 = self
            .db
            .query(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM schedules WHERE enabled = 1",
                    [],
                    |r| r.get(0),
                )
            })
            .await?;
        Ok(count > 0)
    }

    pub async fn next_due_at(&self) -> Result<Option<f64>, RpcError> {
        self.db
            .query(|conn| {
                let res: Option<f64> = conn
                    .query_row(
                        "SELECT MIN(next_run_at_utc) FROM schedules WHERE enabled = 1",
                        [],
                        |r| r.get(0),
                    )
                    .ok()
                    .flatten();
                Ok(res)
            })
            .await
    }

    pub async fn get(&self, id: &str) -> Result<ScheduleRecord, RpcError> {
        let key = id.to_owned();
        let err_id = id.to_owned();
        self.db
            .run(move |conn| {
                conn.query_row(
                    "SELECT id, name, kind, expr, timezone, next_run_at_utc, misfire_policy,
                            enabled, account_key, chat_id, model, effort, prompt, notify,
                            last_run_at, last_status, updated_at
                     FROM schedules WHERE id = ?1",
                    params![key],
                    Self::row_to_record,
                )
                .map_err(|e| match e {
                    rusqlite::Error::QueryReturnedNoRows => {
                        RpcError::new(ErrorCode::NotFound, format!("Schedule not found: {err_id}"))
                    }
                    other => RpcError::new(ErrorCode::StorageError, other.to_string()),
                })
            })
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create(
        &self,
        name: String,
        kind: ScheduleKind,
        expr: String,
        timezone: Option<String>,
        misfire_policy: Option<MisfirePolicy>,
        account_key: Option<String>,
        chat_id: Option<String>,
        model: Option<String>,
        effort: Option<String>,
        prompt: String,
        notify: bool,
    ) -> Result<ScheduleRecord, RpcError> {
        let now = now_unix();
        let tz = timezone
            .filter(|s| !s.trim().is_empty())
            .or_else(|| iana_time_zone::get_timezone().ok())
            .unwrap_or_else(|| "UTC".to_owned());
        let next_run = Self::compute_next_run_utc_tz(kind, &expr, now, Some(&tz))?;
        let policy = misfire_policy.unwrap_or(match kind {
            ScheduleKind::Once => MisfirePolicy::RunOnce,
            ScheduleKind::Cron => MisfirePolicy::Skip,
        });
        let rec = ScheduleRecord {
            id: format!("sch_{}", uuid::Uuid::new_v4().simple()),
            name,
            kind,
            expr,
            timezone: tz,
            next_run_at_utc: next_run,
            misfire_policy: policy,
            enabled: true,
            account_key,
            chat_id,
            model,
            effort,
            prompt,
            notify,
            last_run_at: None,
            last_status: None,
            updated_at: now,
        };
        let insert_rec = rec.clone();
        self.db
            .query(move |conn| {
                conn.execute(
                    "INSERT INTO schedules(
                        id, name, kind, expr, timezone, next_run_at_utc, misfire_policy,
                        enabled, account_key, chat_id, model, effort, prompt, notify,
                        last_run_at, last_status, updated_at
                    ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)",
                    params![
                        insert_rec.id,
                        insert_rec.name,
                        match insert_rec.kind {
                            ScheduleKind::Once => "once",
                            ScheduleKind::Cron => "cron",
                        },
                        insert_rec.expr,
                        insert_rec.timezone,
                        insert_rec.next_run_at_utc,
                        match insert_rec.misfire_policy {
                            MisfirePolicy::Skip => "skip",
                            MisfirePolicy::RunOnce => "run_once",
                        },
                        i64::from(insert_rec.enabled),
                        insert_rec.account_key,
                        insert_rec.chat_id,
                        insert_rec.model,
                        insert_rec.effort,
                        insert_rec.prompt,
                        i64::from(insert_rec.notify),
                        insert_rec.last_run_at,
                        insert_rec.last_status,
                        insert_rec.updated_at,
                    ],
                )?;
                Ok(())
            })
            .await?;
        self.wake.notify_one();
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::SCHEDULE_UPDATED, now).with_data(
                json!({ "id": rec.id, "action": "created" })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(rec)
    }

    pub async fn set_enabled(&self, id: &str, enabled: bool) -> Result<ScheduleRecord, RpcError> {
        let key = id.to_owned();
        let now = now_unix();
        self.db
            .query(move |conn| {
                conn.execute(
                    "UPDATE schedules SET enabled = ?1, updated_at = ?2 WHERE id = ?3",
                    params![i64::from(enabled), now, key],
                )?;
                Ok(())
            })
            .await?;
        self.wake.notify_one();
        let rec = self.get(id).await?;
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::SCHEDULE_UPDATED, now).with_data(
                json!({ "id": rec.id, "enabled": enabled })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(rec)
    }

    pub async fn record_status(&self, id: &str, status: &str) -> Result<(), RpcError> {
        let key = id.to_owned();
        let st = status.to_owned();
        let now = now_unix();
        self.db
            .query(move |conn| {
                conn.execute(
                    "UPDATE schedules SET last_status = ?1, last_run_at = ?2, updated_at = ?2 WHERE id = ?3",
                    params![st, now, key],
                )?;
                Ok(())
            })
            .await?;
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::SCHEDULE_UPDATED, now).with_data(
                json!({ "id": id, "status": status })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn update_full(
        &self,
        id: &str,
        name: Option<String>,
        kind: Option<ScheduleKind>,
        expr: Option<String>,
        timezone: Option<String>,
        misfire_policy: Option<MisfirePolicy>,
        enabled: Option<bool>,
        account_key: Option<Option<String>>,
        chat_id: Option<Option<String>>,
        model: Option<Option<String>>,
        effort: Option<Option<String>>,
        prompt: Option<String>,
        notify: Option<bool>,
    ) -> Result<ScheduleRecord, RpcError> {
        let mut rec = self.get(id).await?;
        let now = now_unix();
        let mut recompute = false;
        if let Some(v) = name {
            rec.name = v;
        }
        if let Some(v) = kind {
            rec.kind = v;
            recompute = true;
        }
        if let Some(v) = expr {
            rec.expr = v;
            recompute = true;
        }
        if let Some(v) = timezone {
            rec.timezone = v;
            recompute = true;
        }
        if let Some(v) = misfire_policy {
            rec.misfire_policy = v;
        }
        if let Some(v) = enabled {
            rec.enabled = v;
        }
        if let Some(v) = account_key {
            rec.account_key = v;
        }
        if let Some(v) = chat_id {
            rec.chat_id = v;
        }
        if let Some(v) = model {
            rec.model = v;
        }
        if let Some(v) = effort {
            rec.effort = v;
        }
        if let Some(v) = prompt {
            rec.prompt = v;
        }
        if let Some(v) = notify {
            rec.notify = v;
        }
        if recompute {
            rec.next_run_at_utc =
                Self::compute_next_run_utc_tz(rec.kind, &rec.expr, now, Some(&rec.timezone))?;
        }
        rec.updated_at = now;
        let u = rec.clone();
        self.db
            .query(move |conn| {
                conn.execute(
                    "UPDATE schedules SET
                        name = ?1, kind = ?2, expr = ?3, timezone = ?4, next_run_at_utc = ?5,
                        misfire_policy = ?6, enabled = ?7, account_key = ?8, chat_id = ?9,
                        model = ?10, effort = ?11, prompt = ?12, notify = ?13, updated_at = ?14
                     WHERE id = ?15",
                    params![
                        u.name,
                        match u.kind {
                            ScheduleKind::Once => "once",
                            ScheduleKind::Cron => "cron",
                        },
                        u.expr,
                        u.timezone,
                        u.next_run_at_utc,
                        match u.misfire_policy {
                            MisfirePolicy::Skip => "skip",
                            MisfirePolicy::RunOnce => "run_once",
                        },
                        i64::from(u.enabled),
                        u.account_key,
                        u.chat_id,
                        u.model,
                        u.effort,
                        u.prompt,
                        i64::from(u.notify),
                        u.updated_at,
                        u.id,
                    ],
                )?;
                Ok(())
            })
            .await?;
        self.wake.notify_one();
        let _ = self.events.send(
            BroadcastEvent::new(EventNames::SCHEDULE_UPDATED, now).with_data(
                json!({ "id": rec.id, "action": "updated" })
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        Ok(rec)
    }

    pub async fn delete(&self, id: &str) -> Result<bool, RpcError> {
        let key = id.to_owned();
        let n = self
            .db
            .query(move |conn| conn.execute("DELETE FROM schedules WHERE id = ?1", params![key]))
            .await?;
        self.wake.notify_one();
        if n > 0 {
            let _ = self.events.send(
                BroadcastEvent::new(EventNames::SCHEDULE_UPDATED, now_unix()).with_data(
                    json!({ "id": id, "action": "deleted" })
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                ),
            );
        }
        Ok(n > 0)
    }

    /// Collect and advance all schedules due at `now` according to `misfire_policy`.
    /// Returns `(record, delayed)` tuples that should fire immediately.
    pub async fn claim_due(&self, now: f64) -> Result<Vec<(ScheduleRecord, bool)>, RpcError> {
        let due = self
            .db
            .query(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, name, kind, expr, timezone, next_run_at_utc, misfire_policy,
                            enabled, account_key, chat_id, model, effort, prompt, notify,
                            last_run_at, last_status, updated_at
                     FROM schedules WHERE enabled = 1 AND next_run_at_utc <= ?1
                     ORDER BY next_run_at_utc ASC",
                )?;
                let rows = stmt
                    .query_map(params![now], Self::row_to_record)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await?;

        let mut to_fire = Vec::new();
        for rec in due {
            let lateness = now - rec.next_run_at_utc;
            let delayed = lateness > 120.0;
            let mut should_fire = match rec.misfire_policy {
                MisfirePolicy::Skip => !delayed,
                MisfirePolicy::RunOnce => lateness <= RUN_ONCE_GRACE_SECONDS,
            };
            let (next_enabled, next_run, status) = match rec.kind {
                ScheduleKind::Once => (
                    false,
                    rec.next_run_at_utc,
                    if should_fire {
                        if delayed {
                            "fired_delayed"
                        } else {
                            "fired"
                        }
                    } else {
                        "skipped_misfire"
                    },
                ),
                ScheduleKind::Cron => {
                    match Self::compute_next_run_utc_tz(
                        ScheduleKind::Cron,
                        &rec.expr,
                        now,
                        Some(&rec.timezone),
                    ) {
                        Ok(next) => (
                            true,
                            next,
                            if !should_fire {
                                "skipped_misfire"
                            } else if delayed {
                                "fired_delayed"
                            } else {
                                "fired"
                            },
                        ),
                        Err(_) => {
                            should_fire = false;
                            (false, rec.next_run_at_utc, "invalid_schedule")
                        }
                    }
                }
            };
            let id_clone = rec.id.clone();
            let expected_due = rec.next_run_at_utc;
            let expected_update = rec.updated_at;
            let claimed = self.db
                .query(move |conn| {
                    conn.execute(
                        "UPDATE schedules
                         SET enabled = ?1, next_run_at_utc = ?2, last_run_at = ?3, last_status = ?4, updated_at = ?5
                         WHERE id = ?6 AND enabled=1 AND next_run_at_utc=?7 AND updated_at=?8",
                        params![
                            i64::from(next_enabled),
                            next_run,
                            should_fire.then_some(now),
                            status,
                            now,
                            id_clone,
                            expected_due,
                            expected_update
                        ],
                    )
                })
                .await?;
            if claimed == 1 && should_fire {
                let _ = self.events.send(
                    BroadcastEvent::new(EventNames::SCHEDULE_FIRED, now).with_data(
                        json!({
                            "id": rec.id,
                            "name": rec.name,
                            "delayed": delayed,
                        })
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                    ),
                );
                to_fire.push((rec, delayed));
            }
        }
        Ok(to_fire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn misfire_policies_skip_and_run_once() {
        let dir = tempfile::tempdir().unwrap();
        let db = StorageActor::open(&dir.path().join("s.sqlite3")).unwrap();
        let (tx, _) = broadcast::channel(16);
        let svc = SchedulerService::new(db.clone(), tx);

        // Once task 10 minutes in the past with run_once -> fires delayed once & disables itself.
        let past_rfc = (Utc::now() - chrono::Duration::minutes(10)).to_rfc3339();
        let once = svc
            .create(
                "One-shot".into(),
                ScheduleKind::Once,
                past_rfc.clone(),
                Some("UTC".into()),
                Some(MisfirePolicy::RunOnce),
                None,
                None,
                None,
                None,
                "hi".into(),
                true,
            )
            .await
            .unwrap();

        // Once task 10 minutes in the past with skip -> skipped & disabled.
        let skip = svc
            .create(
                "Skipped".into(),
                ScheduleKind::Once,
                past_rfc,
                Some("UTC".into()),
                Some(MisfirePolicy::Skip),
                None,
                None,
                None,
                None,
                "hi".into(),
                true,
            )
            .await
            .unwrap();

        let now = now_unix();
        let (first, second) = tokio::join!(svc.claim_due(now), svc.claim_due(now));
        let mut fired = first.unwrap();
        fired.extend(second.unwrap());
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].0.id, once.id);
        assert!(fired[0].1);

        assert!(!svc.get(&once.id).await.unwrap().enabled);
        assert_eq!(
            svc.get(&skip.id).await.unwrap().last_status.as_deref(),
            Some("skipped_misfire")
        );
        db.shutdown().await;
    }

    #[test]
    fn cron_uses_iana_offsets_and_dst() {
        let next = |tz, at| {
            SchedulerService::compute_next_run_utc_tz(
                ScheduleKind::Cron,
                "0 10 * * *",
                at,
                Some(tz),
            )
        };
        for (day, offset) in [(1704067200., 5.), (1719792000., 4.)] {
            let utc = next("UTC", day).unwrap();
            assert_eq!(next("Asia/Tokyo", day).unwrap(), utc - 9. * 3600.);
            assert_eq!(next("America/New_York", day).unwrap(), utc + offset * 3600.);
        }
        assert!(next("Unknown/City", 0.).is_err());
    }

    #[test]
    fn cron_expressions_compute_future_occurrences() {
        let now = Utc::now().timestamp() as f64;
        for expr in ["0 8 * * *", "*/5 * * * *", "0 9 * * 1-5", "0 0 8 * * *"] {
            let next = SchedulerService::compute_next_run_utc(ScheduleKind::Cron, expr, now)
                .unwrap_or_else(|e| panic!("cron '{expr}' failed: {e}"));
            assert!(
                next > now,
                "cron '{expr}' next={next} should be > now={now}"
            );
        }
        assert!(
            SchedulerService::compute_next_run_utc(ScheduleKind::Cron, "not a cron", now).is_err()
        );
        let utc_next = SchedulerService::compute_next_run_utc_tz(
            ScheduleKind::Cron,
            "0 12 * * *",
            1_700_000_000.0,
            Some("UTC"),
        )
        .unwrap();
        let dt = DateTime::<Utc>::from_timestamp(utc_next as i64, 0).unwrap();
        assert_eq!(dt.format("%H:%M").to_string(), "12:00");
    }
}
