//! Cluster-wide maintenance window schedule parsing, evaluation and source resolution.
//!
//! Effective schedule order: `KindlingCluster.spec.maintenance`, else
//! `desired.rollout.maintenance` from the portal, else always open. In portal mode, a pass
//! before the desired state has been loaded treats the window as closed so an operator
//! restart cannot leak an update.

use chrono::{DateTime, Datelike, Duration, NaiveTime, SecondsFormat, Timelike, Utc, Weekday};
use kindling_api::{MaintenancePending, MaintenanceSource, MaintenanceState, MaintenanceStatus};
use serde_json::{Value, json};

use crate::condition;

const MAX_WINDOWS: usize = 16;
const WEEKDAYS: [Weekday; 7] = [
    Weekday::Mon,
    Weekday::Tue,
    Weekday::Wed,
    Weekday::Thu,
    Weekday::Fri,
    Weekday::Sat,
    Weekday::Sun,
];

/// Channel versions offered while the maintenance window is closed and not yet adopted.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PendingVersions {
    pub engine: Option<String>,
    pub loader: Option<String>,
    pub mentat: Option<String>,
}

impl PendingVersions {
    pub fn is_empty(&self) -> bool {
        self.engine.is_none() && self.loader.is_none() && self.mentat.is_none()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Window {
    /// Empty means every day; otherwise canonical `Mon..Sun` order, deduplicated.
    days: Vec<Weekday>,
    start: NaiveTime,
    duration_minutes: u32,
}

impl Window {
    fn matches_day(&self, day: Weekday) -> bool {
        self.days.is_empty() || self.days.contains(&day)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schedule {
    windows: Vec<Window>,
}

impl Schedule {
    pub fn is_unrestricted(&self) -> bool {
        self.windows.is_empty()
    }

    pub fn open(&self, now: DateTime<Utc>) -> bool {
        if self.windows.is_empty() {
            return true;
        }
        let today = now.date_naive();
        for w in &self.windows {
            // Check yesterday and today (UTC) to cover windows crossing midnight (max 1440 min).
            for delta in -1..=0 {
                let Some(date) = today.checked_add_signed(Duration::days(delta)) else {
                    continue;
                };
                if !w.matches_day(date.weekday()) {
                    continue;
                }
                let start = date.and_time(w.start).and_utc();
                let end = start + Duration::minutes(i64::from(w.duration_minutes));
                if start <= now && now < end {
                    return true;
                }
            }
        }
        false
    }

    pub fn next_start(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        if self.windows.is_empty() {
            return None;
        }
        let today = now.date_naive();
        let mut best: Option<DateTime<Utc>> = None;
        for w in &self.windows {
            for delta in 0..8 {
                let Some(date) = today.checked_add_signed(Duration::days(delta)) else {
                    continue;
                };
                if !w.matches_day(date.weekday()) {
                    continue;
                }
                let start = date.and_time(w.start).and_utc();
                if start > now {
                    best = Some(best.map_or(start, |b| b.min(start)));
                    break;
                }
            }
        }
        best
    }
}

fn parse_weekday(s: &str, portal: bool) -> Option<Weekday> {
    if portal {
        match s {
            "mon" => Some(Weekday::Mon),
            "tue" => Some(Weekday::Tue),
            "wed" => Some(Weekday::Wed),
            "thu" => Some(Weekday::Thu),
            "fri" => Some(Weekday::Fri),
            "sat" => Some(Weekday::Sat),
            "sun" => Some(Weekday::Sun),
            _ => None,
        }
    } else {
        match s {
            "Mon" => Some(Weekday::Mon),
            "Tue" => Some(Weekday::Tue),
            "Wed" => Some(Weekday::Wed),
            "Thu" => Some(Weekday::Thu),
            "Fri" => Some(Weekday::Fri),
            "Sat" => Some(Weekday::Sat),
            "Sun" => Some(Weekday::Sun),
            _ => None,
        }
    }
}

fn weekday_lower(d: Weekday) -> &'static str {
    match d {
        Weekday::Mon => "mon",
        Weekday::Tue => "tue",
        Weekday::Wed => "wed",
        Weekday::Thu => "thu",
        Weekday::Fri => "fri",
        Weekday::Sat => "sat",
        Weekday::Sun => "sun",
    }
}

fn parse_start(s: &str) -> Option<NaiveTime> {
    let b = s.as_bytes();
    // `u32::from_str` accepts a sign, so `+2:00` would pass without this.
    if b.len() != 5 || b[2] != b':' || !s.bytes().all(|c| c == b':' || c.is_ascii_digit()) {
        return None;
    }
    let hh: u32 = s[0..2].parse().ok()?;
    let mm: u32 = s[3..5].parse().ok()?;
    if hh > 23 || mm > 59 {
        return None;
    }
    NaiveTime::from_hms_opt(hh, mm, 0)
}

fn parse_schedule(v: &Value, portal: bool) -> Result<Schedule, String> {
    let obj = v
        .as_object()
        .ok_or_else(|| "maintenance must be an object".to_string())?;
    let dur_key = if portal {
        "duration_minutes"
    } else {
        "durationMinutes"
    };
    if portal && let Some(k) = obj.keys().find(|k| k.as_str() != "windows") {
        return Err(format!("maintenance has an unsupported key `{k}`"));
    }
    let raw_windows = match obj.get("windows") {
        None => &[][..],
        Some(Value::Array(list)) => list.as_slice(),
        Some(_) => return Err("windows must be a list".into()),
    };
    if raw_windows.len() > MAX_WINDOWS {
        return Err(format!(
            "at most {MAX_WINDOWS} maintenance windows are allowed"
        ));
    }
    let mut windows = Vec::with_capacity(raw_windows.len());
    for (idx, w) in raw_windows.iter().enumerate() {
        let wobj = w
            .as_object()
            .ok_or_else(|| format!("windows[{idx}] must be an object"))?;
        if portal
            && let Some(k) = wobj
                .keys()
                .find(|k| !matches!(k.as_str(), "days" | "start" | "duration_minutes"))
        {
            return Err(format!("windows[{idx}] has an unsupported key `{k}`"));
        }
        let days = match wobj.get("days") {
            None => vec![],
            Some(Value::Array(list)) => {
                let mut seen = [false; 7];
                for item in list {
                    let s = item
                        .as_str()
                        .ok_or_else(|| format!("windows[{idx}].days must contain strings"))?;
                    let day = parse_weekday(s, portal)
                        .ok_or_else(|| format!("windows[{idx}].days has invalid day `{s}`"))?;
                    seen[day.num_days_from_monday() as usize] = true;
                }
                WEEKDAYS
                    .into_iter()
                    .enumerate()
                    .filter_map(|(i, d)| seen[i].then_some(d))
                    .collect()
            }
            Some(_) => return Err(format!("windows[{idx}].days must be a list")),
        };
        let start = wobj
            .get("start")
            .and_then(Value::as_str)
            .and_then(parse_start)
            .ok_or_else(|| format!("windows[{idx}].start must be 24-hour HH:MM"))?;
        let duration_minutes = wobj
            .get(dur_key)
            .and_then(Value::as_u64)
            .filter(|d| (1..=1440).contains(d))
            .map(|d| d as u32)
            .ok_or_else(|| format!("windows[{idx}].{dur_key} must be an integer 1..=1440"))?;
        windows.push(Window {
            days,
            start,
            duration_minutes,
        });
    }
    Ok(Schedule { windows })
}

pub fn parse_crd(v: &Value) -> Result<Schedule, String> {
    parse_schedule(v, false)
}

pub fn parse_portal(v: &Value) -> Result<Schedule, String> {
    parse_schedule(v, true)
}

fn portal_maintenance(desired: &Value) -> Option<Result<Schedule, String>> {
    let rollout = desired.get("rollout")?;
    if rollout.is_null() {
        return None;
    }
    if !rollout.is_object() {
        return Some(Err("rollout must be an object".into()));
    }
    let m = rollout.get("maintenance")?;
    if m.is_null() {
        return None;
    }
    Some(parse_portal(m))
}

/// Validation error for `desired.rollout.maintenance`, if present and invalid.
pub fn portal_error(desired: &Value) -> Option<String> {
    match portal_maintenance(desired) {
        Some(Err(e)) => Some(format!("rollout.maintenance: {e}")),
        _ => None,
    }
}

/// Resolved maintenance window for one reconcile pass.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Effective {
    pub source: MaintenanceSource,
    pub state: MaintenanceState,
    pub next_start: Option<DateTime<Utc>>,
    pub schedule: Option<Schedule>,
    pub error: Option<String>,
    pub waiting_for_portal: bool,
}

impl Effective {
    pub fn is_open(&self) -> bool {
        matches!(
            self.state,
            MaintenanceState::Open | MaintenanceState::Unrestricted
        )
    }

    pub fn next_start_rfc3339(&self) -> Option<String> {
        self.next_start
            .map(|t| t.to_rfc3339_opts(SecondsFormat::Secs, true))
    }

    /// Stashes the resolved window on the in-memory cluster spec (same pattern as `_excludedNodes`).
    pub fn apply_to_spec(&self, spec: &mut Value) {
        spec["_maintenance"] = json!({
            "open": self.is_open(),
            "nextStart": self.next_start_rfc3339(),
        });
    }

    /// `KindlingCluster.status.maintenance`.
    pub fn status(&self, pending: &PendingVersions) -> Value {
        let pending = (!pending.is_empty()).then(|| MaintenancePending {
            engine_version: pending.engine.clone(),
            loader_version: pending.loader.clone(),
            mentat_version: pending.mentat.clone(),
        });
        serde_json::to_value(MaintenanceStatus {
            state: Some(self.state),
            next_start: self.next_start_rfc3339(),
            source: Some(self.source),
            pending,
        })
        .expect("MaintenanceStatus serializes")
    }

    /// The `MaintenanceWindow` condition on `KindlingCluster`.
    pub fn condition(&self, old_status: &Value) -> Value {
        let (ok, reason, msg) = match self.state {
            MaintenanceState::Unrestricted => (true, "Unrestricted", String::new()),
            MaintenanceState::Open => (true, "Open", String::new()),
            MaintenanceState::Closed if self.waiting_for_portal => (
                false,
                "WaitingForPortal",
                "waiting for desired state from the portal".into(),
            ),
            MaintenanceState::Closed => (
                false,
                "Closed",
                self.next_start_rfc3339()
                    .map(|t| format!("next window opens at {t}"))
                    .unwrap_or_default(),
            ),
            MaintenanceState::Invalid => (
                false,
                "Invalid",
                self.error
                    .clone()
                    .unwrap_or_else(|| "invalid maintenance schedule".into()),
            ),
        };
        let mut c = condition(old_status, "MaintenanceWindow", ok, reason);
        if !msg.is_empty() {
            c["message"] = json!(msg);
        }
        c
    }

    /// `rollout_control.maintenance` in the portal sync request.
    pub fn portal_report(&self, pending: &PendingVersions) -> Value {
        let source = match self.source {
            MaintenanceSource::Cluster => "cluster",
            MaintenanceSource::Portal => "portal",
            MaintenanceSource::None => "none",
        };
        let state = match self.state {
            MaintenanceState::Open => "open",
            MaintenanceState::Closed => "closed",
            MaintenanceState::Unrestricted => "unrestricted",
            MaintenanceState::Invalid => "invalid",
        };
        let windows = match &self.schedule {
            Some(s) => s
                .windows
                .iter()
                .map(|w| {
                    json!({
                        "days": w.days.iter().map(|d| weekday_lower(*d)).collect::<Vec<_>>(),
                        "start": format!("{:02}:{:02}", w.start.hour(), w.start.minute()),
                        "duration_minutes": w.duration_minutes,
                    })
                })
                .collect::<Vec<_>>(),
            None => vec![],
        };
        json!({
            "source": source,
            "state": state,
            "next_start": self.next_start.map(|t| t.timestamp()),
            "windows": windows,
            "pending": {
                "engine": pending.engine,
                "model_loader": pending.loader,
                "mentat": pending.mentat,
            },
        })
    }
}

fn from_schedule(
    source: MaintenanceSource,
    parsed: Result<Schedule, String>,
    now: DateTime<Utc>,
) -> Effective {
    match parsed {
        Ok(sched) if sched.is_unrestricted() => Effective {
            source,
            state: MaintenanceState::Unrestricted,
            next_start: None,
            schedule: Some(sched),
            error: None,
            waiting_for_portal: false,
        },
        Ok(sched) => {
            let state = if sched.open(now) {
                MaintenanceState::Open
            } else {
                MaintenanceState::Closed
            };
            let next_start = sched.next_start(now);
            Effective {
                source,
                state,
                next_start,
                schedule: Some(sched),
                error: None,
                waiting_for_portal: false,
            }
        }
        Err(err) => Effective {
            source,
            state: MaintenanceState::Invalid,
            next_start: None,
            schedule: None,
            error: Some(err),
            waiting_for_portal: false,
        },
    }
}

/// Resolves the effective maintenance window: `spec.maintenance`, else
/// `desired.rollout.maintenance`, else unrestricted (or closed while portal desired state
/// has not been loaded yet).
pub fn resolve(spec: &Value, desired: &Value, now: DateTime<Utc>) -> Effective {
    if !spec["maintenance"].is_null() {
        return from_schedule(
            MaintenanceSource::Cluster,
            parse_crd(&spec["maintenance"]),
            now,
        );
    }
    if !spec["portal"].is_null() {
        if desired.is_null() {
            return Effective {
                source: MaintenanceSource::None,
                state: MaintenanceState::Closed,
                next_start: None,
                schedule: None,
                error: None,
                waiting_for_portal: true,
            };
        }
        if let Some(parsed) = portal_maintenance(desired) {
            return from_schedule(MaintenanceSource::Portal, parsed, now);
        }
    }
    Effective {
        source: MaintenanceSource::None,
        state: MaintenanceState::Unrestricted,
        next_start: None,
        schedule: None,
        error: None,
        waiting_for_portal: false,
    }
}

/// Whether the in-memory cluster spec allows update-driven restarts right now.
/// Defaults to `true` when unset (no maintenance configured).
pub fn is_open(spec: &Value) -> bool {
    spec["_maintenance"]["open"].as_bool().unwrap_or(true)
}

/// Replica message when a hash-driven restart is held by the maintenance window.
pub fn held_message(spec: &Value) -> String {
    match spec["_maintenance"]["nextStart"]
        .as_str()
        .filter(|s| !s.is_empty())
    {
        Some(next) => format!("update held until the maintenance window opens ({next})"),
        None => "update held until the maintenance window opens".into(),
    }
}

/// Effective cluster-wide HA rollout default for one reconcile pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HaDefault {
    pub source: MaintenanceSource,
    pub default: bool,
}

impl HaDefault {
    pub fn apply_to_spec(&self, spec: &mut Value) {
        spec["_ha"] = json!({"default": self.default});
    }

    /// `rollout_control.ha` in the portal sync request.
    pub fn portal_report(&self) -> Value {
        let source = match self.source {
            MaintenanceSource::Cluster => "cluster",
            MaintenanceSource::Portal => "portal",
            MaintenanceSource::None => "none",
        };
        json!({"source": source, "default": self.default})
    }
}

/// Resolves the effective cluster HA default: `KindlingCluster.spec.rollout.highAvailability`,
/// else `desired.rollout.ha` from the portal, else `false`.
pub fn resolve_ha(spec: &Value, desired: &Value) -> HaDefault {
    if let Some(b) = spec
        .pointer("/rollout/highAvailability")
        .and_then(Value::as_bool)
    {
        return HaDefault {
            source: MaintenanceSource::Cluster,
            default: b,
        };
    }
    if !spec["portal"].is_null()
        && let Some(b) = desired.pointer("/rollout/ha").and_then(Value::as_bool)
    {
        return HaDefault {
            source: MaintenanceSource::Portal,
            default: b,
        };
    }
    HaDefault {
        source: MaintenanceSource::None,
        default: false,
    }
}

/// Validation error for `desired.rollout.ha`, if present and not a boolean.
pub fn ha_portal_error(desired: &Value) -> Option<String> {
    let rollout = desired.get("rollout")?.as_object()?;
    let ha = rollout.get("ha")?;
    if ha.is_null() || ha.is_boolean() {
        None
    } else {
        Some("rollout.ha: must be a boolean".into())
    }
}

/// Effective HA toggle for a model: its own `spec.rollout.highAvailability`,
/// else `KindlingCluster.spec.rollout.highAvailability`, else the stashed portal default
/// (`spec._ha.default`), else `false`.
pub fn effective_ha(cluster: &Value, model: &Value) -> bool {
    model
        .pointer("/spec/rollout/highAvailability")
        .and_then(Value::as_bool)
        .or_else(|| {
            cluster
                .pointer("/spec/rollout/highAvailability")
                .and_then(Value::as_bool)
        })
        .or_else(|| {
            cluster
                .pointer("/spec/_ha/default")
                .and_then(Value::as_bool)
        })
        .unwrap_or(false)
}

/// Whether `model` is eligible for HA rollouts: Auto placement, single rank, effective HA on,
/// and no non-RWX model-data claim. Reads the per-pass stashed `model["haEligible"]` when
/// present so `placement` and `models` agree.
pub fn ha_eligible(cluster: &Value, model: &Value) -> bool {
    if model["spec"]["placement"]["mode"].as_str() != Some("Auto")
        || model["spec"]["ranks"].as_u64().unwrap_or(1) != 1
    {
        return false;
    }
    if let Some(b) = model["haEligible"].as_bool() {
        return b;
    }
    effective_ha(cluster, model)
}

/// Whether `model` is frozen for this pass (for example because its model-data claim could not
/// be read). Frozen models are skipped by placement and model reconciliation.
pub fn ha_frozen(model: &Value) -> bool {
    model["haFrozen"] == true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    #[test]
    fn inside_and_outside_window_and_next_start() {
        let sched = parse_crd(&json!({
            "windows": [{"start": "02:00", "durationMinutes": 120}]
        }))
        .unwrap();
        // Before window opens.
        let before = utc("2026-06-15T01:59:59Z");
        assert!(!sched.open(before));
        assert_eq!(sched.next_start(before), Some(utc("2026-06-15T02:00:00Z")));

        // Exact start is open; next_start advances to the following day.
        let at_start = utc("2026-06-15T02:00:00Z");
        assert!(sched.open(at_start));
        assert_eq!(
            sched.next_start(at_start),
            Some(utc("2026-06-16T02:00:00Z"))
        );

        // Last second inside window.
        assert!(sched.open(utc("2026-06-15T03:59:59Z")));
        // Exact end is closed (half-open interval).
        let at_end = utc("2026-06-15T04:00:00Z");
        assert!(!sched.open(at_end));
        assert_eq!(sched.next_start(at_end), Some(utc("2026-06-16T02:00:00Z")));
    }

    #[test]
    fn window_crossing_midnight_and_full_day_duration() {
        // Saturday 23:00 UTC for 180 minutes -> closes Sunday 02:00 UTC.
        let sched = parse_crd(&json!({
            "windows": [{"days": ["Sat"], "start": "23:00", "durationMinutes": 180}]
        }))
        .unwrap();
        // 2026-06-13 is Saturday.
        assert!(!sched.open(utc("2026-06-13T22:59:59Z")));
        assert!(sched.open(utc("2026-06-13T23:00:00Z")));
        assert!(sched.open(utc("2026-06-14T01:59:59Z")));
        assert!(!sched.open(utc("2026-06-14T02:00:00Z")));
        // Day filter applies to the UTC start day, not Sunday.
        assert!(!sched.open(utc("2026-06-14T23:30:00Z")));
        // Next occurrence is the following Saturday.
        assert_eq!(
            sched.next_start(utc("2026-06-14T02:00:00Z")),
            Some(utc("2026-06-20T23:00:00Z"))
        );

        // Maximum duration (1440 minutes) starting Saturday 12:00 UTC runs until Sunday 12:00 UTC.
        let full_day = parse_crd(&json!({
            "windows": [{"days": ["Sat"], "start": "12:00", "durationMinutes": 1440}]
        }))
        .unwrap();
        assert!(!full_day.open(utc("2026-06-13T11:59:59Z")));
        assert!(full_day.open(utc("2026-06-13T12:00:00Z")));
        assert!(full_day.open(utc("2026-06-14T11:59:59Z")));
        assert!(!full_day.open(utc("2026-06-14T12:00:00Z")));
    }

    #[test]
    fn day_filter_matches_only_listed_days() {
        let sched = parse_crd(&json!({
            "windows": [{"days": ["Sat", "Sun"], "start": "02:00", "durationMinutes": 240}]
        }))
        .unwrap();
        // 2026-06-12 is Friday.
        assert!(!sched.open(utc("2026-06-12T03:00:00Z")));
        assert_eq!(
            sched.next_start(utc("2026-06-12T03:00:00Z")),
            Some(utc("2026-06-13T02:00:00Z"))
        );
        // Saturday and Sunday are open.
        assert!(sched.open(utc("2026-06-13T03:00:00Z")));
        assert!(sched.open(utc("2026-06-14T03:00:00Z")));
        // Monday is closed; next start is next Saturday.
        assert!(!sched.open(utc("2026-06-15T03:00:00Z")));
        assert_eq!(
            sched.next_start(utc("2026-06-15T03:00:00Z")),
            Some(utc("2026-06-20T02:00:00Z"))
        );
    }

    #[test]
    fn invalid_inputs_are_rejected_and_count_as_closed() {
        let bad_cases = [
            json!({"windows": [{"start": "24:00", "durationMinutes": 60}]}),
            json!({"windows": [{"start": "2:00", "durationMinutes": 60}]}),
            json!({"windows": [{"start": "02:60", "durationMinutes": 60}]}),
            json!({"windows": [{"start": "+2:00", "durationMinutes": 60}]}),
            json!({"windows": [{"start": "02:+5", "durationMinutes": 60}]}),
            json!({"windows": null}),
            json!({"windows": [{"days": null, "start": "02:00", "durationMinutes": 60}]}),
            json!({"windows": [{"start": "02:00", "durationMinutes": 0}]}),
            json!({"windows": [{"start": "02:00", "durationMinutes": 1441}]}),
            json!({"windows": [{"days": ["Funday"], "start": "02:00", "durationMinutes": 60}]}),
            json!({"windows": (0..17).map(|_| json!({"start": "02:00", "durationMinutes": 10})).collect::<Vec<_>>()}),
        ];
        for bad in bad_cases {
            assert!(parse_crd(&bad).is_err(), "{bad}");
            let eff = resolve(
                &json!({"maintenance": bad}),
                &Value::Null,
                utc("2026-06-15T02:30:00Z"),
            );
            assert!(!eff.is_open());
            assert_eq!(eff.state, MaintenanceState::Invalid);
            assert_eq!(eff.source, MaintenanceSource::Cluster);
            let cond = eff.condition(&Value::Null);
            assert_eq!(cond["type"], "MaintenanceWindow");
            assert_eq!(cond["status"], "False");
            assert_eq!(cond["reason"], "Invalid");
        }
        assert!(parse_portal(&json!({"unknown": "UTC", "windows": []})).is_err());
    }

    #[test]
    fn effective_source_resolution_and_unloaded_portal_state() {
        let now = utc("2026-06-15T12:00:00Z");

        // Offline, no maintenance -> unrestricted.
        let eff = resolve(&json!({}), &Value::Null, now);
        assert!(eff.is_open());
        assert_eq!(eff.state, MaintenanceState::Unrestricted);
        assert_eq!(eff.source, MaintenanceSource::None);
        assert!(eff.next_start.is_none());

        // Portal mode, desired state not yet loaded -> closed.
        let portal_spec = json!({"portal": {"url": "https://app.kindlingai.dev"}});
        let eff = resolve(&portal_spec, &Value::Null, now);
        assert!(!eff.is_open());
        assert_eq!(eff.state, MaintenanceState::Closed);
        assert!(eff.waiting_for_portal);

        // Portal mode, desired state loaded without rollout.maintenance -> unrestricted.
        let eff = resolve(&portal_spec, &json!({"deployments": []}), now);
        assert!(eff.is_open());
        assert_eq!(eff.state, MaintenanceState::Unrestricted);
        assert_eq!(eff.source, MaintenanceSource::None);

        // Portal mode, desired.rollout.maintenance applies when spec has none.
        let portal_desired = json!({
            "deployments": [],
            "rollout": {
                "maintenance": {
                    "windows": [{"days": ["sat"], "start": "02:00", "duration_minutes": 240}]
                }
            }
        });
        let eff = resolve(&portal_spec, &portal_desired, now);
        assert!(!eff.is_open());
        assert_eq!(eff.source, MaintenanceSource::Portal);
        assert_eq!(eff.state, MaintenanceState::Closed);

        // Spec maintenance wins over portal desired.rollout.maintenance.
        let mut with_spec = portal_spec.clone();
        with_spec["maintenance"] = json!({
            "windows": [{"start": "11:00", "durationMinutes": 120}]
        });
        let eff = resolve(&with_spec, &portal_desired, now);
        assert!(eff.is_open());
        assert_eq!(eff.source, MaintenanceSource::Cluster);
        assert_eq!(eff.state, MaintenanceState::Open);

        // Empty windows in spec -> unrestricted, owned by Cluster.
        with_spec["maintenance"] = json!({"windows": []});
        let eff = resolve(&with_spec, &portal_desired, now);
        assert!(eff.is_open());
        assert_eq!(eff.source, MaintenanceSource::Cluster);
        assert_eq!(eff.state, MaintenanceState::Unrestricted);
        assert!(eff.next_start.is_none());
    }
}
