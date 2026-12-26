//! `KindlingModel` validation and pod lifecycle.
//!
//! `reconcile` runs after placement: it validates every model, renders the recipe ConfigMap and
//! Service, advances each replica (create, restart, crash handling, state mapping from pods and
//! the head's `/health`) and persists `status`. The lifecycle itself is the pure `advance`, so
//! it is unit-tested without a cluster. Placement owns `ranks[].{rank,node}` of `Auto` models;
//! everything else in a replica status is written here.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use kindling_api::{LABEL_DEPLOYMENT_ID, LABEL_OWNER, OWNER_PORTAL, recipe_text};
use kindling_core::proto::InstanceKnobs;
use kindling_core::recipe::{
    MIN_TESSERAX_JSON_RECIPE, ValidatedRecipe, is_json_recipe, parse_recipe, resolve_weights,
    validate_knobs, validate_recipe,
};
use rand::Rng;
use serde_json::{Value, json};

use crate::catalog::{self, Pin};
use crate::model_pod::{self as mp, PodIn};
use crate::{Context, array, class, condition, name, owned, ready};

const MAX_RANKS: u64 = 16;
const MAX_THINKING_BUDGET: u64 = i32::MAX as u64;
/// Retry delay after the n-th restart of a multi-box replica (same constants as the portal).
const BACKOFF: [i64; 6] = [0, 2, 4, 8, 16, 32];
const MAX_ATTEMPTS: u32 = 5;
const HEALTHY_RESET_SECS: i64 = 600;
const CRASH_RESTARTS: i64 = 6;
const CRASH_WINDOW_SECS: i64 = 600;
/// Allow this long for a newly created rank to appear for the first time.
const SETTLE_SECS: i64 = 15;
/// A pod whose image still cannot be pulled after this long will not start.
const PULL_FAIL_SECS: i64 = 600;
/// First engine release with `--task live`.
const LIVE_MIN_ENGINE: semver::Version = semver::Version::new(0, 8, 0);
/// Log lines and bytes kept per rank. 16 ranks stay well below the 1 MiB ConfigMap limit.
const RANK_LOG_LINES: i64 = 200;
const RANK_LOG_BYTES: usize = 32 * 1024;
const BUSY: [&str; 3] = ["fetching", "armed", "loading"];
/// Replica reason while a rank's loader has not listed a weights pin the replica needs.
const WAITING: &str = "waiting_for_catalog";
/// Replica reason while a node of a `Manual` replica is not joined (revoked, excluded or gone).
const NOT_JOINED: &str = "node_not_joined";
/// Replica reason while a `Manual` replica waits to start on a cordoned node.
const CORDONED: &str = "node_cordoned";
/// A node agent report older than this counts as missing: the agent reports at least every 30 s.
const REPORT_STALE_SECS: i64 = 90;
/// Cap raw `/v1/models` HTTP response reads so a misbehaving engine cannot OOM the operator.
const MAX_MODELS_RESPONSE_BYTES: usize = 64 * 1024;
/// Per-replica serialized `modelCard` cap to protect Kubernetes etcd status size.
const MAX_MODEL_CARD_BYTES: usize = 16 * 1024;
/// Aggregate serialized `modelCard` budget across all replicas of one `KindlingModel`.
const MAX_TOTAL_MODEL_CARDS_BYTES: usize = 128 * 1024;

fn s<'a>(v: &'a Value, ptr: &str) -> Option<&'a str> {
    v.pointer(ptr)
        .and_then(Value::as_str)
        .filter(|x| !x.is_empty())
}

fn n(v: &Value, ptr: &str) -> Option<u64> {
    v.pointer(ptr).and_then(Value::as_u64)
}

fn spec_u32(model: &Value, key: &str, default: u32) -> u32 {
    n(model, &format!("/spec/{key}")).map_or(default, |v| v as u32)
}

fn auto(model: &Value) -> bool {
    s(model, "/spec/placement/mode") == Some("Auto")
}

fn ts(secs: i64) -> String {
    DateTime::<Utc>::from_timestamp(secs, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn parse_ts(v: &Value, ptr: &str) -> Option<i64> {
    DateTime::parse_from_rfc3339(s(v, ptr)?)
        .ok()
        .map(|d| d.timestamp())
}

/// Effective served name: spec, else the recipe's `served_model_name`, else its `name`, else the object name.
pub fn served_name(model: &Value, recipe: &ValidatedRecipe) -> String {
    s(model, "/spec/servedModelName")
        .map(String::from)
        .or_else(|| recipe.served_model_name.clone())
        .or_else(|| recipe.name.clone())
        .unwrap_or_else(|| name(model).to_string())
}

/// A rejection: `(status reason, human message)`.
type Reject = (&'static str, String);

fn invalid(msg: impl Into<String>) -> Reject {
    ("invalid_recipe", msg.into())
}

/// `^[A-Za-z0-9][A-Za-z0-9._-]{0,max-1}$`: safe as one argv word that cannot read as a flag.
fn safe_token(v: &str, max: usize) -> bool {
    v.len() <= max
        && v.starts_with(|c: char| c.is_ascii_alphanumeric())
        && v.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Auto placement needs a portal-managed model whose deployment the portal still wants.
fn authorize(model: &Value, cluster: &Value, desired: &Value) -> Result<(), Reject> {
    if label(model, LABEL_OWNER) != Some(OWNER_PORTAL) {
        return match auto(model) {
            true => Err((
                "placement_requires_portal",
                "placement.mode Auto needs a portal-managed object".into(),
            )),
            false => Ok(()),
        };
    }
    let known = label(model, LABEL_DEPLOYMENT_ID).is_some_and(|id| {
        array(&desired["deployments"])
            .iter()
            .any(|d| s(d, "/deployment_id") == Some(id))
    });
    if known && owned(model, cluster) {
        Ok(())
    } else {
        Err((
            "not_in_portal",
            "the portal no longer lists this deployment".into(),
        ))
    }
}

/// Typed execution options that only some workloads or chart policies allow.
fn execution(model: &Value, cluster: &Value) -> Result<(), Reject> {
    let workload = s(model, "/spec/workload").unwrap_or("llm");
    let on = |ptr: &str| model.pointer(ptr).and_then(Value::as_bool) == Some(true);
    let only = |opt: &str, want: &str| match workload == want {
        true => Ok(()),
        false => Err(invalid(format!(
            "`{opt}` needs workload {want}, not {workload}"
        ))),
    };
    if on("/spec/guided") {
        only("guided", "llm")?;
    }
    if let Some(b) = model
        .pointer("/spec/defaultThinkingBudget")
        .filter(|b| !b.is_null())
    {
        only("defaultThinkingBudget", "llm")?;
        if !b
            .as_u64()
            .is_some_and(|b| (1..=MAX_THINKING_BUDGET).contains(&b))
        {
            return Err(invalid(format!(
                "`defaultThinkingBudget` must be an integer 1..={MAX_THINKING_BUDGET}"
            )));
        }
    }
    if on("/spec/realtime") && workload != "live" {
        only("realtime", "transcribe")?;
    }
    match s(model, "/spec/memoryPolicy") {
        None | Some("Enforced" | "Reservation") => {}
        Some(other) => return Err(invalid(format!("unknown memoryPolicy `{other}`"))),
    }
    if on("/spec/compactMemory") && !mp::allowed(model, cluster, "allowPortalCompaction") {
        return Err(invalid(
            "compactMemory needs the chart policy engine.allowPortalCompaction",
        ));
    }
    if let Some(c) = s(model, "/spec/placement/nodeClass")
        && !array(&cluster["spec"]["nodeClasses"])
            .iter()
            .any(|k| k["name"] == c)
    {
        return Err(invalid(format!(
            "placement.nodeClass `{c}` is not a node class of this cluster"
        )));
    }
    Ok(())
}

/// The `profile` that applies to recipe `text`: a JSON recipe has it applied already.
fn profile_of<'a>(text: &str, profile: Option<&'a str>) -> Option<&'a str> {
    profile.filter(|_| !is_json_recipe(text))
}

/// Validates the recipe object of a model or variant: its effective text, and its JSON too while
/// there is a TOML. JSON alone is for engines that keep the KV it states.
fn validate_recipe_object(recipe: &Value, image: &str) -> Result<ValidatedRecipe, Reject> {
    let (toml, json) = mp::texts(recipe);
    if toml.is_empty() && json.is_empty() {
        return Err(invalid("recipe needs `json` or `toml`"));
    }
    if toml.is_empty() && mp::json_recipe_too_old(image) {
        return Err(invalid(format!(
            "recipe has only `json`, which needs an engine image tagged {MIN_TESSERAX_JSON_RECIPE} or later, not `{image}`; set `toml` too"
        )));
    }
    if !toml.is_empty() && !json.is_empty() {
        validate_recipe(json).map_err(|e| invalid(format!("recipe.json: {}", e.message)))?;
    }
    validate_recipe(recipe_text(toml, json)).map_err(|e| invalid(e.message))
}

fn check_live_tts_agreement(text: &str, profile: Option<&str>) -> Result<(), Reject> {
    let Some(table) = parse_recipe(text).ok() else {
        return Ok(());
    };
    if profile.is_some() {
        return Ok(());
    }
    let picks: Vec<_> = match table.get("profile").and_then(|p| p.as_table()) {
        Some(t) if !t.is_empty() => t.keys().map(|k| Some(k.as_str())).collect(),
        _ => vec![None],
    };
    let speech = |p| {
        let w = resolve_weights(&table, p);
        w.extra.contains_key("tts") || w.extra_magnets.contains_key("tts")
    };
    if picks.iter().any(|p| speech(*p) != speech(picks[0])) {
        return Err(invalid(
            "profiles disagree on `[weights.extra].tts`; set `profile`",
        ));
    }
    Ok(())
}

/// Live Voice: the recipe runs `task = "live"` exactly when the workload is `live` (and then on
/// one rank), and the model streams (`realtime`), has one combined memory budget and runs on an
/// engine that has the task. The recipe's own rules (`asr` required, speech knobs only with
/// `tts`) belong to `validate_recipe`.
fn live(model: &Value, cluster: &Value, recipe: &ValidatedRecipe) -> Result<(), Reject> {
    let text = mp::variant_of(model, None).text();
    let profile = profile_of(text, s(model, "/spec/profile"));
    let workload = s(model, "/spec/workload").unwrap_or("llm");
    let ranks = spec_u32(model, "ranks", 1);
    if !recipe
        .check_workload(workload, profile, ranks > 1)
        .map_err(|e| invalid(e.message))?
    {
        return Ok(());
    }
    if model.pointer("/spec/realtime").and_then(Value::as_bool) != Some(true) {
        return Err(invalid("workload live needs `realtime: true`"));
    }
    if n(model, "/spec/memoryBytes").unwrap_or(0) == 0 {
        return Err(invalid(
            "workload live needs `memoryBytes` for the text, ASR and speech models and their slots together",
        ));
    }
    let image = mp::image(model, cluster);
    if !mp::engine_version(&image).is_some_and(|v| v >= LIVE_MIN_ENGINE) {
        return Err(invalid(format!(
            "workload live needs an engine image tagged {LIVE_MIN_ENGINE} or later, not `{image}`"
        )));
    }
    // The gateway advertises speech from the recipe, so every profile a start may pick agrees.
    check_live_tts_agreement(text, profile)?;
    Ok(())
}

fn validate_variants(model: &Value, image: &str, workload: &str, ranks: u64) -> Result<(), Reject> {
    let variants = array(&model["spec"]["variants"]);
    if variants.is_empty() {
        return Ok(());
    }
    if !auto(model) {
        return Err(invalid("variants require placement.mode Auto"));
    }
    let mut seen = BTreeSet::new();
    for (idx, v) in variants.iter().enumerate() {
        let Some(vname) = s(v, "/name") else {
            return Err(invalid(format!("variants[{idx}] has no name")));
        };
        if !mp::valid_variant_name(vname) {
            return Err(invalid(format!(
                "variants[{idx}].name `{vname}` must match `^[A-Za-z0-9][A-Za-z0-9._:/-]{{0,127}}$`"
            )));
        }
        if !seen.insert(vname) {
            return Err(invalid(format!("variant `{vname}` is listed twice")));
        }
        let v_recipe = validate_recipe_object(&v["recipe"], image)?;
        let v_text = {
            let (toml, json) = mp::texts(&v["recipe"]);
            recipe_text(toml, json)
        };
        validate_knobs(&InstanceKnobs {
            max_model_len: n(v, "/knobs/maxModelLen"),
            slots: n(v, "/knobs/slots"),
            kv_cache_tokens: n(v, "/knobs/kvCacheTokens"),
            served_model_name: s(model, "/spec/servedModelName").map(String::from),
            default_reasoning_effort: s(v, "/knobs/defaultReasoningEffort").map(String::from),
        })
        .map_err(|e| invalid(e.message))?;
        let v_profile = s(v, "/profile");
        if let Some(p) = v_profile {
            if !safe_token(p, 64) {
                return Err(invalid(
                    "`profile` must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`",
                ));
            }
            let defined = is_json_recipe(v_text)
                || parse_recipe(v_text)
                    .ok()
                    .is_some_and(|t| t.get("profile").and_then(|x| x.get(p)).is_some());
            if !defined {
                return Err(invalid(format!(
                    "variant `{vname}` recipe has no profile `{p}`"
                )));
            }
        }
        let v_profile = profile_of(v_text, v_profile);
        let is_live = v_recipe
            .check_workload(workload, v_profile, ranks > 1)
            .map_err(|e| invalid(e.message))?;
        if is_live {
            check_live_tts_agreement(v_text, v_profile)?;
        }
        if n(v, "/memoryBytes").unwrap_or(0) == 0 {
            return Err(invalid(format!("variant `{vname}` needs memoryBytes > 0")));
        }
    }
    Ok(())
}

fn check(
    model: &Value,
    cluster: &Value,
    nodes: &[Value],
    desired: &Value,
) -> Result<ValidatedRecipe, Reject> {
    authorize(model, cluster, desired)?;
    let image = mp::image(model, cluster);
    let recipe = validate_recipe_object(&model["spec"]["recipe"], &image)?;
    validate_knobs(&InstanceKnobs {
        max_model_len: n(model, "/spec/knobs/maxModelLen"),
        slots: n(model, "/spec/knobs/slots"),
        kv_cache_tokens: n(model, "/spec/knobs/kvCacheTokens"),
        served_model_name: s(model, "/spec/servedModelName").map(String::from),
        default_reasoning_effort: s(model, "/spec/knobs/defaultReasoningEffort").map(String::from),
    })
    .map_err(|e| invalid(e.message))?;
    if let Some(p) = s(model, "/spec/profile") {
        if !safe_token(p, 64) {
            return Err(invalid(
                "`profile` must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`",
            ));
        }
        let text = mp::variant_of(model, None).text();
        let defined = is_json_recipe(text)
            || parse_recipe(text)
                .ok()
                .is_some_and(|t| t.get("profile").and_then(|v| v.get(p)).is_some());
        if !defined {
            return Err(invalid(format!("recipe has no profile `{p}`")));
        }
    }
    if let Some(w) = s(model, "/spec/workload")
        && !kindling_api::Workload::is_valid(w)
    {
        return Err(invalid(format!("invalid workload `{w}`")));
    }
    let workload = s(model, "/spec/workload").unwrap_or("llm");
    let (replicas, ranks) = (
        spec_u32(model, "replicas", 1) as usize,
        spec_u32(model, "ranks", 1) as u64,
    );
    if !(1..=MAX_RANKS).contains(&ranks) {
        return Err(invalid(format!("ranks must be 1..={MAX_RANKS}")));
    }
    validate_variants(model, &image, workload, ranks)?;
    if let Some(msg) = catalog::dependency_error(model) {
        return Err(("missing_speech_codec", msg));
    }
    if let Some(msg) = catalog::p2p_error(model, cluster) {
        return Err(invalid(msg));
    }
    if ranks > 1 {
        if cluster
            .pointer("/spec/mentat/enabled")
            .and_then(Value::as_bool)
            == Some(false)
        {
            return Err(invalid("ranks > 1 needs mentat"));
        }
        if s(model, "/spec/mentatShape") == Some("ring") && !(2..=4).contains(&ranks) {
            return Err(invalid("ring shape needs 2..=4 ranks"));
        }
    } else if s(model, "/spec/mentatShape") == Some("ring")
        && label(model, LABEL_OWNER) == Some(OWNER_PORTAL)
    {
        // Hand-written single-rank models never read the shape and stay valid.
        return Err(invalid("ring shape needs 2..=4 ranks"));
    }
    execution(model, cluster)?;
    live(model, cluster, &recipe)?;
    if auto(model) {
        if n(model, "/spec/memoryBytes").unwrap_or(0) == 0 {
            return Err(invalid("placement.mode Auto needs memoryBytes"));
        }
        return Ok(recipe);
    }
    let placed = array(&model["spec"]["placement"]["nodes"]);
    if placed.len() != replicas {
        return Err(invalid(format!(
            "placement.nodes needs {replicas} lists, one per replica"
        )));
    }
    for (i, list) in placed.iter().enumerate() {
        let names: Vec<&str> = array(list).iter().filter_map(Value::as_str).collect();
        if names.len() as u64 != ranks || names.len() != array(list).len() {
            return Err(invalid(format!(
                "placement.nodes[{i}] needs {ranks} node names"
            )));
        }
        if names.iter().collect::<BTreeSet<_>>().len() != names.len() {
            return Err(invalid(format!("placement.nodes[{i}] repeats a node")));
        }
        // A node that left after the model ran on it stops the replica (see `single`/`multi`);
        // only a node the model never ran on is a typo.
        let ran_on = |x: &str| {
            array(&model["status"]["replicas"])
                .iter()
                .flat_map(|r| array(&r["ranks"]))
                .any(|k| k["node"] == x)
        };
        if let Some(missing) = names
            .iter()
            .find(|x| !nodes.iter().any(|k| name(k) == **x) && !ran_on(x))
        {
            return Err(invalid(format!(
                "node `{missing}` is not a joined KindlingNode"
            )));
        }
        if let Some(want) = s(model, "/spec/placement/nodeClass")
            && let Some(k) = nodes
                .iter()
                .find(|k| names.contains(&name(k)) && s(k, "/status/nodeClass") != Some(want))
        {
            return Err(invalid(format!(
                "node `{}` is not in node class `{want}`",
                name(k)
            )));
        }
    }
    Ok(recipe)
}

/// Validation of one model. Reasons: `invalid_recipe`, `placement_requires_portal`, `not_in_portal`.
/// Cross-model `name_conflict` is decided by `reconcile`.
pub fn validate(
    model: &Value,
    cluster: &Value,
    nodes: &[Value],
    desired: &Value,
) -> std::result::Result<ValidatedRecipe, &'static str> {
    check(model, cluster, nodes, desired).map_err(|(reason, _)| reason)
}

// ---- pod observation -------------------------------------------------------------------

struct Progress(u64, u64);

enum Health {
    Ok,
    Loading(Option<Progress>, Option<String>),
    Down,
}

struct CardObs {
    load_seconds: Option<f64>,
    bytes: u64,
    card: Option<Value>,
    oversized: bool,
}

struct Obs {
    health: Health,
    /// Load metrics and sanitized model card from `GET /v1/models`.
    card: Option<CardObs>,
    /// Last non-empty engine container log line when `/health` is not reachable yet.
    tail: Option<String>,
}

fn max_model_card_bytes(replicas: u32) -> usize {
    MAX_MODEL_CARD_BYTES.min(MAX_TOTAL_MODEL_CARDS_BYTES / replicas.max(1) as usize)
}

fn model_card_fits(val: &Value, max_card_bytes: usize) -> bool {
    val.as_object().is_some_and(|m| !m.is_empty())
        && serde_json::to_vec(val).is_ok_and(|b| b.len() <= max_card_bytes)
}

fn source_incarnation(src: &str) -> &str {
    src.split("@cap=").next().unwrap_or(src)
}

fn source_rejected_cap(src: &str) -> Option<usize> {
    src.split_once("@cap=")
        .and_then(|(_, cap)| cap.parse().ok())
}

fn rejected_card_source(key: &str, max_card_bytes: usize) -> String {
    format!("{key}@cap={max_card_bytes}")
}

/// Reads a JSON HTTP response body up to `max_bytes`, discarding oversized or non-2xx responses.
async fn read_bounded_json(mut resp: reqwest::Response, max_bytes: usize) -> Option<Value> {
    if !resp.status().is_success() {
        return None;
    }
    if resp
        .content_length()
        .is_some_and(|len| len > max_bytes as u64)
    {
        tracing::warn!(
            content_length = resp.content_length(),
            max_bytes,
            "ignoring oversized /v1/models response"
        );
        return None;
    }
    let mut buf = Vec::new();
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                if buf.len().saturating_add(chunk.len()) > max_bytes {
                    tracing::warn!(
                        max_bytes,
                        "ignoring /v1/models response exceeding size limit"
                    );
                    return None;
                }
                buf.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(_) => return None,
        }
    }
    serde_json::from_slice(&buf).ok()
}

/// Extracts load figures and the model card stripped of volatile per-pod keys from `/v1/models`.
/// Empty or oversized sanitized cards return `card: None` while still preserving load metrics.
fn parse_model_card(body: &Value, max_card_bytes: usize) -> Option<CardObs> {
    let list = body.get("data")?.as_array()?;
    let mut obj = list.first()?.as_object()?.clone();
    let load_seconds = obj.get("load_seconds").and_then(Value::as_f64);
    let bytes = obj.get("bytes").and_then(Value::as_u64).unwrap_or(0);
    for k in ["resident", "bytes", "load_seconds", "loads"] {
        obj.remove(k);
    }
    let primary_id = obj
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let mut companions = Vec::new();
    if let Some(primary) = primary_id {
        for extra in list.iter().skip(1) {
            let Some(id) = extra
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            if extra.get("root").and_then(Value::as_str) != Some(primary) {
                continue;
            }
            if id == primary || companions.iter().any(|c| c == id) {
                continue;
            }
            companions.push(id.to_string());
        }
    }
    if !companions.is_empty() {
        obj.insert("companion_models".into(), json!(companions));
    }
    let (card, oversized) = if obj.is_empty() {
        (None, false)
    } else {
        let val = Value::Object(obj);
        match serde_json::to_vec(&val) {
            Ok(encoded) if encoded.len() <= max_card_bytes => (Some(val), false),
            Ok(encoded) => {
                tracing::warn!(
                    bytes = encoded.len(),
                    max_bytes = max_card_bytes,
                    "discarding oversized engine modelCard to protect status size"
                );
                (None, true)
            }
            Err(_) => (None, true),
        }
    };
    Some(CardObs {
        load_seconds,
        bytes,
        card,
        oversized,
    })
}

/// Applies a probed `/v1/models` observation to replica status, always recording the pod
/// incarnation (and rejected budget cap when oversized) so permanent rejections do not loop.
fn apply_card_obs(rep: &mut Value, card_obs: &CardObs, key: &str, max_card_bytes: usize) {
    match &card_obs.card {
        Some(card) if model_card_fits(card, max_card_bytes) => {
            put(rep, "modelCard", card.clone());
            put(rep, "modelCardSource", json!(key));
        }
        Some(_) => {
            del(rep, &["modelCard"]);
            put(
                rep,
                "modelCardSource",
                json!(rejected_card_source(key, max_card_bytes)),
            );
        }
        None if card_obs.oversized => {
            del(rep, &["modelCard"]);
            put(
                rep,
                "modelCardSource",
                json!(rejected_card_source(key, max_card_bytes)),
            );
        }
        None => {
            del(rep, &["modelCard"]);
            put(rep, "modelCardSource", json!(key));
        }
    }
}

/// Status of the engine container. An injected sidecar can be listed before it.
fn engine_status(p: &Value) -> Option<&Value> {
    let statuses = array(&p["status"]["containerStatuses"]);
    statuses
        .iter()
        .find(|c| c["name"].as_str() == Some("tessera"))
        .or_else(|| statuses.first())
}

/// The engine image `p` was made for. Admission can rewrite the one in its spec.
fn pod_image(p: &Value) -> Option<&str> {
    ann(p, mp::ANN_IMAGE).or_else(|| {
        let containers = array(&p["spec"]["containers"]);
        let engine = containers.iter().find(|c| c["name"] == "tessera");
        s(engine?, "/image")
    })
}

/// Gives up on the image of `p` if an earlier one worked. The next pass starts that one.
fn fall_back(r: &mut Value, p: &Value, msg: &str) -> bool {
    let Some(img) = pod_image(p).filter(|img| s(r, "/goodImage").is_some_and(|good| good != *img))
    else {
        return false;
    };
    put(r, "blocked", json!({"image": img, "message": msg}));
    put(r, "attempts", json!(0));
    del(r, &["retryAt", "healthySince"]);
    true
}

/// `None` when `r` has no working image to run instead.
fn blocked_message(r: &Value, blocked: &Value) -> Option<String> {
    let (good, bad) = (s(r, "/goodImage")?, s(blocked, "/image")?);
    let detail = s(blocked, "/message").unwrap_or_default();
    Some(format!("{bad} failed to start, using {good}: {detail}"))
}

/// Stable identity token for a running head pod + engine container incarnation.
/// Changes on pod recreation (`metadata.uid` or name) and in-place container restarts
/// (`containerID` or `restartCount`).
fn pod_card_key(p: &Value) -> String {
    let uid = s(p, "/metadata/uid").unwrap_or_default();
    let cs = engine_status(p);
    let cid = cs.and_then(|c| s(c, "/containerID")).unwrap_or_default();
    let restarts = cs.and_then(|c| c["restartCount"].as_u64()).unwrap_or(0);
    format!("{}:{uid}:{restarts}:{cid}", name(p))
}

/// True when this exact head pod/container incarnation has already been observed at a budget
/// that still applies (re-probes if a previously oversized card now has a larger budget).
fn card_recorded(model: &Value, p: &Value) -> bool {
    let Some(i) = label(p, mp::LABEL_REPLICA).and_then(|v| v.parse::<u64>().ok()) else {
        return false;
    };
    let key = pod_card_key(p);
    let max_card_bytes = max_model_card_bytes(spec_u32(model, "replicas", 1));
    array(&model["status"]["replicas"]).iter().any(|r| {
        if r["index"].as_u64() != Some(i)
            || !r["ranks"][0]["pod"].as_str().is_none_or(|pn| pn == name(p))
        {
            return false;
        }
        let Some(src) = s(r, "/modelCardSource") else {
            return false;
        };
        if source_incarnation(src) != key {
            return false;
        }
        match source_rejected_cap(src) {
            Some(cap) => max_card_bytes <= cap,
            None => true,
        }
    })
}

fn phase(p: &Value) -> &str {
    s(p, "/status/phase").unwrap_or("Pending")
}

fn pod_ready(p: &Value) -> bool {
    array(&p["status"]["conditions"])
        .iter()
        .any(|c| c["type"] == "Ready" && c["status"] == "True")
}

fn deleting(p: &Value) -> bool {
    p.pointer("/metadata/deletionTimestamp")
        .is_some_and(|t| !t.is_null())
}

fn label<'a>(p: &'a Value, key: &str) -> Option<&'a str> {
    p.pointer("/metadata/labels")?.get(key)?.as_str()
}

fn ann<'a>(p: &'a Value, key: &str) -> Option<&'a str> {
    p.pointer("/metadata/annotations")?.get(key)?.as_str()
}

fn pod_ip(p: &Value) -> Option<&str> {
    s(p, "/status/podIP")
}

fn crashed(p: &Value, now: i64) -> bool {
    let st = engine_status(p);
    let restarts = st.and_then(|c| c["restartCount"].as_i64()).unwrap_or(0);
    let last = st.and_then(|c| parse_ts(c, "/lastState/terminated/finishedAt"));
    restarts >= CRASH_RESTARTS && last.is_some_and(|t| now - t < CRASH_WINDOW_SECS)
}

fn unpullable(p: &Value, now: i64) -> bool {
    let status = &p["status"];
    let waiting = |c: &Value| {
        let reason = s(c, "/state/waiting/reason");
        matches!(
            reason,
            Some("ImagePullBackOff" | "ErrImagePull" | "InvalidImageName")
        )
    };
    parse_ts(p, "/metadata/creationTimestamp").is_some_and(|t| now - t >= PULL_FAIL_SECS)
        && (array(&status["initContainerStatuses"]).iter())
            .chain(array(&status["containerStatuses"]))
            .any(waiting)
}

fn parse_progress(body: &Value) -> (Option<Progress>, Option<String>) {
    let all = array(&body["progress"]);
    fn step_label(st: &Value) -> Option<&str> {
        st["label"]
            .as_str()
            .or_else(|| st["name"].as_str())
            .or_else(|| st["step"].as_str())
            .filter(|s| !s.is_empty())
    }
    fn unfinished(st: &Value) -> bool {
        st["total"]
            .as_u64()
            .is_none_or(|tot| tot == 0 || st["done"].as_u64().unwrap_or(0) < tot)
    }
    fn is_compile_label(s: &str) -> bool {
        s.to_ascii_lowercase()
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|w| w.starts_with("compil"))
    }
    let has_fetch = all
        .iter()
        .any(|st| unfinished(st) && step_label(st).is_some_and(|l| is_fetch_step(Some(l))));
    // Prefer an active kernel-compilation step (whether top-level alongside `load <model>` or
    // nested under `load <model>` / `join ranks`) unless a weight fetch is active.
    if !has_fetch
        && let Some(compile) = all
            .iter()
            .rev()
            .find(|st| unfinished(st) && step_label(st).is_some_and(is_compile_label))
    {
        let pr = compile["total"]
            .as_u64()
            .filter(|&tot| tot > 0)
            .map(|tot| Progress(compile["done"].as_u64().unwrap_or(0), tot));
        let step = step_label(compile).map(|s| truncate_text(s, 80));
        return (pr, step);
    }
    let steps: Vec<&Value> = all
        .iter()
        .filter(|st| st["unit"] == "bytes" && st["parent"].is_null())
        .collect();
    let progress = (!steps.is_empty()).then(|| {
        Progress(
            steps.iter().filter_map(|st| st["done"].as_u64()).sum(),
            steps.iter().filter_map(|st| st["total"].as_u64()).sum(),
        )
    });
    // Prefer the active unfinished top-level step label/name; fall back to the last step or top-level status string.
    let step = all
        .iter()
        .find(|st| st["parent"].is_null() && step_label(st).is_some() && unfinished(st))
        .and_then(step_label)
        .or_else(|| all.iter().rev().find_map(step_label))
        .or_else(|| {
            body["phase"]
                .as_str()
                .or_else(|| body["stage"].as_str())
                .filter(|s| !s.is_empty())
        })
        .map(|s| truncate_text(s, 80));
    (progress, step)
}

fn truncate_text(s: &str, max: usize) -> String {
    let trimmed = s.trim();
    if trimmed.chars().count() <= max {
        trimmed.to_string()
    } else {
        let mut out: String = trimmed.chars().take(max.saturating_sub(3)).collect();
        out.push_str("...");
        out
    }
}

/// How the engine container last ended, unless it is running for the first time.
fn terminated(p: &Value) -> Option<&Value> {
    let c = engine_status(p)?;
    ["/state/terminated", "/lastState/terminated"]
        .into_iter()
        .find_map(|ptr| c.pointer(ptr).filter(|t| t.is_object()))
}

/// Older engines take the API key as an argument, so a line that names the flag is left out.
fn names_api_key(line: &str) -> bool {
    line.replace("--api-key-file", "").contains("--api-key")
}

/// The newest whole lines of `log` that fit in `max` bytes, without lines that name the API key.
fn log_tail(log: &str, max: usize) -> String {
    let mut lines = vec![];
    let mut size = 0;
    for line in log.lines().rev().filter(|l| !names_api_key(l)) {
        size += line.len() + 1;
        if size > max {
            break;
        }
        lines.push(line);
    }
    lines.reverse();
    lines.join("\n")
}

/// Last non-empty line the engine logged before it exited with an error.
fn last_line(terminated: &Value) -> Option<&str> {
    let mut lines = terminated["message"].as_str()?.lines().map(str::trim);
    lines.rfind(|l| !l.is_empty()).filter(|l| !names_api_key(l))
}

fn termination_line(p: &Value) -> Option<&str> {
    terminated(p).and_then(last_line)
}

fn append_termination_line(base: &str, line: Option<&str>) -> String {
    match line {
        Some(line) => truncate_text(&format!("{base}: {line}"), 200),
        None => base.to_string(),
    }
}

/// Concise human-readable status of a non-running rank pod from its Kubernetes container/init statuses.
fn pod_detail(p: &Value, state: &str, step: Option<&str>, tail: Option<&str>) -> Option<String> {
    if state == "running" {
        return None;
    }
    // 1. Init containers (wait-model, compact-memory, image pulls).
    for ic in array(&p["status"]["initContainerStatuses"]) {
        let cname = ic["name"].as_str().unwrap_or("init");
        if let Some(w) = ic.pointer("/state/waiting").filter(|v| v.is_object()) {
            let reason = w["reason"].as_str().unwrap_or("Waiting");
            let detail = match reason {
                "ImagePullBackOff" | "ErrImagePull" => {
                    let msg = w["message"].as_str().unwrap_or_default();
                    if msg.is_empty() {
                        format!("Init {cname}: {reason}")
                    } else {
                        format!("Init {cname}: {reason}: {msg}")
                    }
                }
                "PodInitializing" | "ContainerCreating" => {
                    format!("Starting init container ({cname})")
                }
                _ => format!("Init {cname}: {reason}"),
            };
            return Some(truncate_text(&detail, 200));
        }
        if ic.pointer("/state/running").is_some_and(Value::is_object) {
            let detail = match cname {
                "wait-model" => "Waiting for model weights (model-loader)".to_string(),
                "compact-memory" => "Compacting host memory".to_string(),
                _ => format!("Running init container ({cname})"),
            };
            return Some(detail);
        }
        if let Some(t) = ic.pointer("/state/terminated").filter(|v| v.is_object())
            && t["exitCode"].as_i64().unwrap_or(0) != 0
        {
            let code = t["exitCode"].as_i64().unwrap_or(1);
            let reason = t["reason"].as_str().unwrap_or("Error");
            return Some(format!("Init {cname} failed ({reason}, exit {code})"));
        }
    }

    // 2. Main engine container.
    if let Some(c) = engine_status(p) {
        let restarts = c["restartCount"].as_i64().unwrap_or(0);
        if let Some(w) = c.pointer("/state/waiting").filter(|v| v.is_object()) {
            let reason = w["reason"].as_str().unwrap_or("Waiting");
            let detail = match reason {
                "CrashLoopBackOff" => {
                    let last_reason = c
                        .pointer("/lastState/terminated/reason")
                        .and_then(Value::as_str);
                    let last_code = c
                        .pointer("/lastState/terminated/exitCode")
                        .and_then(Value::as_i64);
                    let base = match (last_reason, last_code) {
                        (Some(r), Some(code)) if !r.is_empty() && r != "Error" => {
                            format!(
                                "CrashLoopBackOff (restart {restarts}/{CRASH_RESTARTS}: {r}, exit {code})"
                            )
                        }
                        (_, Some(code)) => {
                            format!(
                                "CrashLoopBackOff (restart {restarts}/{CRASH_RESTARTS}: exit {code})"
                            )
                        }
                        _ => format!("CrashLoopBackOff (restart {restarts}/{CRASH_RESTARTS})"),
                    };
                    append_termination_line(&base, termination_line(p))
                }
                "ImagePullBackOff" | "ErrImagePull" => {
                    let msg = w["message"].as_str().unwrap_or_default();
                    if msg.is_empty() {
                        format!("Image pull failed ({reason})")
                    } else {
                        format!("Image pull failed ({reason}): {msg}")
                    }
                }
                "ContainerCreating" => "Pulling image / creating container".to_string(),
                "PodInitializing" => "Initializing pod".to_string(),
                _ => {
                    let msg = w["message"].as_str().unwrap_or_default();
                    if msg.is_empty() {
                        reason.to_string()
                    } else {
                        format!("{reason}: {msg}")
                    }
                }
            };
            return Some(truncate_text(&detail, 200));
        }
        if c.pointer("/state/running").is_some_and(Value::is_object) {
            if state == "loading" {
                return step.map(|s| truncate_text(s, 120));
            }
            if state == "fetching" {
                if let Some(s) = step {
                    return Some(truncate_text(s, 120));
                }
                if let Some(line) = tail.filter(|l| !l.trim().is_empty()) {
                    return Some(truncate_text(line, 180));
                }
                return Some(if restarts > 0 {
                    format!("Starting engine (restart {restarts}, waiting for /health)")
                } else {
                    "Starting engine (waiting for /health)".to_string()
                });
            }
        }
        if let Some(t) = c.pointer("/state/terminated").filter(|v| v.is_object()) {
            let code = t["exitCode"].as_i64().unwrap_or(0);
            let reason = t["reason"].as_str().unwrap_or("Terminated");
            let base = format!("Container terminated ({reason}, exit {code})");
            return Some(append_termination_line(&base, termination_line(p)));
        }
    }

    // 3. Unscheduled / pending pod conditions.
    if let Some(cond) = array(&p["status"]["conditions"])
        .iter()
        .find(|c| c["type"] == "PodScheduled" && c["status"] == "False")
    {
        let msg = cond["message"]
            .as_str()
            .or_else(|| cond["reason"].as_str())
            .unwrap_or("Unschedulable");
        return Some(truncate_text(&format!("Scheduling: {msg}"), 200));
    }

    if phase(p) == "Pending" {
        return Some("Pod pending".to_string());
    }
    step.map(|s| truncate_text(s, 120))
}

/// `(replica, start_seq, attempt)` keys of live head pods that are already Ready.
fn ready_head_keys(pods: &[Value]) -> HashSet<(&str, &str, &str)> {
    pods.iter()
        .filter(|p| label(p, mp::LABEL_RANK) == Some("0") && !deleting(p) && pod_ready(p))
        .filter_map(|p| {
            Some((
                label(p, mp::LABEL_REPLICA)?,
                ann(p, mp::ANN_START_SEQ)?,
                ann(p, mp::ANN_ATTEMPT)?,
            ))
        })
        .collect()
}

/// Whether `observe` should probe `p`.
///
/// Heads are probed on `/health` until Ready and once on `/v1/models` to record their model card.
/// Followers have no readiness probe (so `pod_ready` is immediately true once `Running`), and they
/// serve `/health` during weight fetch and preflight before `start_mentat` resolves ranks; probe
/// them until their head pod is Ready so per-rank download progress surfaces on follower nodes.
fn should_probe_pod(model: &Value, p: &Value, ready_heads: &HashSet<(&str, &str, &str)>) -> bool {
    if phase(p) != "Running" || deleting(p) {
        return false;
    }
    match label(p, mp::LABEL_RANK) {
        Some("0") => !(pod_ready(p) && card_recorded(model, p)),
        Some(_) => {
            let key = (
                label(p, mp::LABEL_REPLICA),
                ann(p, mp::ANN_START_SEQ),
                ann(p, mp::ANN_ATTEMPT),
            );
            !matches!(key, (Some(rep), Some(seq), Some(att)) if ready_heads.contains(&(rep, seq, att)))
        }
        None => false,
    }
}

/// Probes rank pods that need it: `/health` while starting (including followers), `/v1/models` on
/// ready heads whose model card is not yet recorded.
async fn observe(ctx: &Context, model: &Value, pods: &[Value]) -> HashMap<String, Obs> {
    let key = match model
        .pointer("/spec/apiKeySecretRef")
        .filter(|r| r.is_object())
    {
        Some(r) => ctx
            .secret(
                s(r, "/name").unwrap_or_default(),
                s(r, "/key").unwrap_or_default(),
            )
            .await
            .ok(),
        None => None,
    };
    let max_card_bytes = max_model_card_bytes(spec_u32(model, "replicas", 1));
    let ready_heads = ready_head_keys(pods);
    // The model card is read once per pod/container incarnation: skip heads already recorded.
    let probes = pods
        .iter()
        .filter(|p| should_probe_pod(model, p, &ready_heads))
        .map(|p| {
            let key = key.clone();
            let is_head = label(p, mp::LABEL_RANK) == Some("0");
            async move {
                let ip = pod_ip(p)?;
                let base = format!("http://{ip}:{}", ann(p, mp::ANN_PORT)?);
                let get = |path: &str| {
                    let req = ctx
                        .http
                        .get(format!("{base}{path}"))
                        .timeout(Duration::from_secs(3));
                    match &key {
                        Some(k) if path != "/health" => req.bearer_auth(k),
                        _ => req,
                    }
                };
                let obs = if is_head && pod_ready(p) {
                    let card = match get("/v1/models").send().await {
                        Ok(r) => read_bounded_json(r, MAX_MODELS_RESPONSE_BYTES).await,
                        Err(_) => None,
                    }
                    .and_then(|b| parse_model_card(&b, max_card_bytes));
                    Obs {
                        health: Health::Ok,
                        card,
                        tail: None,
                    }
                } else {
                    let health = match get("/health").send().await {
                        Ok(r) if r.status() == 200 => Health::Ok,
                        Ok(r) if r.status() == 503 => {
                            let (pr, step) = r
                                .json::<Value>()
                                .await
                                .ok()
                                .as_ref()
                                .map(parse_progress)
                                .unwrap_or((None, None));
                            Health::Loading(pr, step)
                        }
                        _ => Health::Down,
                    };
                    let tail = if is_head && matches!(health, Health::Down) {
                        ctx.pod_log_tail(name(p), "tessera").await
                    } else {
                        None
                    };
                    Obs {
                        health,
                        card: None,
                        tail,
                    }
                };
                Some((name(p).to_string(), obs))
            }
        });
    futures::future::join_all(probes)
        .await
        .into_iter()
        .flatten()
        .collect()
}

// ---- lifecycle -------------------------------------------------------------------------

struct Run<'a> {
    ns: &'a str,
    cluster: &'a Value,
    nodes: &'a [Value],
    model: &'a Value,
    /// Weights the loaders must list before a replica starts (see `Run::gaps`).
    pins: Vec<Pin>,
    /// Per-variant weights pins keyed by variant name (used when a replica selects a variant).
    variant_pins: HashMap<String, Vec<Pin>>,
    now: i64,
    rollout_busy: bool,
}

#[derive(Default)]
struct Out {
    replicas: Vec<Value>,
    create: Vec<Value>,
    /// `(pod, force)`; force when the pod's node is gone or not Ready.
    delete: Vec<(String, bool)>,
    /// `(pod, uid, annotation)`: a running pod learns the JSON of the recipe it runs.
    record: Vec<(String, Value, String)>,
    /// `(replica, ranks)`: replicas whose rank logs are kept before their pods are deleted.
    logs: Vec<(u32, u32)>,
}

/// A pod that is current for a recipe sent with JSON keeps its hash and records that JSON, so
/// the recipe can later be sent as JSON alone.
fn record_recipe(out: &mut Out, pod: &Value, want: &Value) {
    if let Some(a) = ann(want, mp::ANN_RECIPE)
        && ann(pod, mp::ANN_RECIPE) != Some(a)
        && !deleting(pod)
    {
        let uid = pod["metadata"]["uid"].clone();
        out.record.push((name(pod).to_string(), uid, a.to_string()));
    }
}

/// Verdict of one replica before it is folded into its status.
struct Verdict {
    state: &'static str,
    reason: Option<&'static str>,
    message: Option<String>,
    endpoint: Option<String>,
    progress: Option<Progress>,
    step: Option<String>,
    /// Pins a loader has not listed yet (`Run::gaps`); becomes the replica's `catalogWait`.
    waiting: Vec<Value>,
}

fn verdict(state: &'static str) -> Verdict {
    Verdict {
        state,
        reason: None,
        message: None,
        endpoint: None,
        progress: None,
        step: None,
        waiting: vec![],
    }
}

fn wait_message(gaps: &[Value]) -> String {
    let shown: Vec<&str> = gaps
        .iter()
        .take(3)
        .filter_map(|g| g["message"].as_str())
        .collect();
    let more = gaps.len().saturating_sub(3);
    let tail = if more > 0 {
        format!("; and {more} more")
    } else {
        String::new()
    };
    format!(
        "waiting for the model-loader catalog: {}{tail}",
        shown.join("; ")
    )
}

/// No pod is created yet. Nothing was started, so no restart attempt is spent.
fn waiting(gaps: Vec<Value>) -> Verdict {
    Verdict {
        reason: Some(WAITING),
        message: Some(wait_message(&gaps)),
        waiting: gaps,
        ..verdict("pending")
    }
}

/// A live replica keeps serving while its spec update waits for the loaders.
fn held(mut v: Verdict, gaps: Vec<Value>) -> Verdict {
    v.message = Some(format!("update held, {}", wait_message(&gaps)));
    v.waiting = gaps;
    v
}

impl Run<'_> {
    /// What the hash of the replica's pod sees of its recipe. A recipe with JSON alone that the
    /// pod already runs is judged by what the pod was made with, so that sending it as JSON
    /// instead of TOML never rolls the pod.
    fn recipe_id(&self, replica: Option<&Value>, pod: Option<&Value>) -> mp::RecipeId {
        let v = mp::variant_of(self.model, replica);
        let id = mp::RecipeId::of(self.model, &v);
        let kept = pod.and_then(mp::RecipeRecord::of_pod);
        match kept {
            Some(k) if v.toml().is_empty() && k.json == mp::json_hash(v.json()) => k.id,
            _ => id,
        }
    }

    fn pins_for(&self, replica: Option<&Value>) -> &[Pin] {
        if let Some(vname) = replica.and_then(|r| s(r, "/variant"))
            && let Some(pins) = self.variant_pins.get(vname)
        {
            return pins;
        }
        &self.pins
    }

    /// What stops a new replica on `assigned` from starting: for each node, the agent report that
    /// is missing, stale or says the loader is unreachable, or else every needed pin the loader
    /// catalog does not list yet. Each entry has `node`, `phase` (`agent`, `loader` or
    /// `catalog`), `reason`, `message` and, for a pin, `repo` and `revision`. Empty when all
    /// loaders listed the pins (the weights themselves are fetched lazily by ranges).
    #[cfg(test)]
    fn gaps(&self, assigned: &[String]) -> Vec<Value> {
        self.gaps_for(assigned, None)
    }

    fn gaps_for(&self, assigned: &[String], replica: Option<&Value>) -> Vec<Value> {
        let pins = self.pins_for(replica);
        assigned
            .iter()
            .flat_map(|node| self.node_gaps(node, pins))
            .collect()
    }

    fn node_gaps(&self, node: &str, pins: &[Pin]) -> Vec<Value> {
        if pins.is_empty() {
            return vec![];
        }
        let c = self
            .node(node)
            .map_or(&Value::Null, |k| &k["status"]["catalog"]);
        let report = |phase: &str, reason: &str, msg: String| {
            vec![json!({"node": node, "phase": phase, "reason": reason,
                "message": format!("node {node}: {msg}")})]
        };
        if c.is_null() {
            return report(
                "agent",
                "report_missing",
                "the node agent has not reported the loader catalog (agent older than the operator?)".into(),
            );
        }
        if parse_ts(c, "/observedAt").is_none_or(|t| self.now - t > REPORT_STALE_SECS) {
            return report(
                "agent",
                "report_stale",
                format!("the node agent report is older than {REPORT_STALE_SECS} s"),
            );
        }
        if let Some(e) = s(c, "/error") {
            return report(
                "loader",
                "loader_unreachable",
                format!("the node agent cannot read the loader catalog ({e})"),
            );
        }
        let listed = array(&c["pins"]);
        pins.iter()
            .filter(|p| !listed.iter().any(|h| h == p.hash.as_str()))
            .map(|p| {
                let short = &p.revision[..p.revision.len().min(12)];
                json!({"node": node, "repo": p.repo, "revision": p.revision,
                    "phase": "catalog", "reason": "catalog_missing",
                    "message": format!("node {node}: the loader catalog does not list {}@{short} yet", p.repo)})
            })
            .collect()
    }

    fn node(&self, node: &str) -> Option<&Value> {
        self.nodes.iter().find(|k| name(k) == node)
    }

    fn node_ok(&self, node: &str) -> bool {
        self.node(node).is_some_and(ready)
    }

    /// The first of `assigned` whose `KindlingNode` is cordoned (`spec.schedulable: false`):
    /// it takes no new pods, while the ones it already runs are left alone.
    fn cordoned<'a>(&self, assigned: &'a [String]) -> Option<&'a str> {
        assigned.iter().map(String::as_str).find(|a| {
            self.node(a)
                .is_some_and(|k| k["spec"]["schedulable"] == false)
        })
    }

    fn failover(&self) -> i64 {
        n(self.cluster, "/spec/failoverAfterSeconds").unwrap_or(120) as i64
    }

    fn window_open(&self) -> bool {
        crate::maintenance::is_open(&self.cluster["spec"])
    }

    fn maintenance_held_message(&self) -> String {
        crate::maintenance::held_message(&self.cluster["spec"])
    }

    #[allow(clippy::too_many_arguments)]
    fn input<'a>(
        &'a self,
        node: &'a Value,
        replica_status: Option<&'a Value>,
        recipe: &'a mp::RecipeId,
        replica: u32,
        rank: u32,
        ranks: u32,
        attempt: u32,
        peer: u16,
        head: &'a str,
    ) -> PodIn<'a> {
        PodIn {
            ns: self.ns,
            model: self.model,
            replica_status,
            cluster: self.cluster,
            class: class(&self.cluster["spec"], node),
            node,
            recipe,
            replica,
            rank,
            ranks,
            start_seq: n(self.model, "/spec/startSeq").unwrap_or(1),
            attempt,
            peer_port: peer,
            head_addr: head,
        }
    }
}

// Shared pod settings (engine, pull secrets) can change every model's hash at once.
// Keep the slot across deletion and cold start, including an operator restart, and throughout an
// in-flight HA replacement.
fn updating(replicas: &[Value]) -> bool {
    replicas
        .iter()
        .any(|r| r["updating"] == true || r["next"].is_object())
}

/// Mutable view of the restart budget: hash-driven restarts roll one replica at a time.
struct Roll {
    busy_elsewhere: bool,
    rolled: bool,
}

impl Roll {
    fn allow(&mut self) -> bool {
        let ok = !self.busy_elsewhere && !self.rolled;
        self.rolled |= ok;
        ok
    }
}

fn mint_instance_id() -> String {
    let mut rng = rand::rng();
    (0..12)
        .map(|_| char::from(b"abcdefghijklmnopqrstuvwxyz0123456789"[rng.random_range(0..36)]))
        .collect()
}

fn put(v: &mut Value, k: &str, x: Value) {
    v[k] = x;
}

fn del(v: &mut Value, keys: &[&str]) {
    if let Some(m) = v.as_object_mut() {
        keys.iter().for_each(|k| drop(m.remove(*k)));
    }
}

fn failed_nodes(r: &Value) -> Vec<&str> {
    array(&r["failedNodes"])
        .iter()
        .filter_map(Value::as_str)
        .collect()
}

fn mark_failed(r: &mut Value, nodes: &[String]) {
    let mut all: Vec<String> = failed_nodes(r).iter().map(|x| x.to_string()).collect();
    for node in nodes {
        if !all.contains(node) {
            all.push(node.clone());
        }
    }
    put(r, "failedNodes", json!(all));
}

fn advance(
    run: &Run,
    pods: &[Value],
    obs: &HashMap<String, Obs>,
    ports: &mut BTreeSet<u16>,
) -> Out {
    let model = run.model;
    let (replicas, ranks) = (spec_u32(model, "replicas", 1), spec_u32(model, "ranks", 1));
    let start_seq = n(model, "/spec/startSeq").unwrap_or(1);
    let ha = crate::maintenance::ha_eligible(run.cluster, model);
    let prev = array(&model["status"]["replicas"]);
    let prev_of = |i: u32| prev.iter().find(|r| r["index"] == i);
    let mut out = Out::default();
    let mut rolled = false;
    for i in 0..replicas {
        let mut r = prev_of(i).cloned().unwrap_or_else(|| json!({}));
        if !ha {
            del(&mut r, &["next"]);
        }
        // An HA-eligible serving replica keeps its old entry and startSeq until its successor swaps.
        let ha_serving = ha && r["state"] == "running";
        if !ha_serving {
            if r["startSeq"].as_u64().is_some_and(|q| q != start_seq) {
                del(
                    &mut r,
                    &[
                        "state",
                        "reason",
                        "message",
                        "attempts",
                        "endpoint",
                        "peerPort",
                        "failedNodes",
                        "retryAt",
                        "healthySince",
                        "catalogWait",
                        "modelCard",
                        "modelCardSource",
                        "blocked",
                        "next",
                    ],
                );
            }
            put(&mut r, "startSeq", json!(start_seq));
        } else if r["startSeq"].is_null() {
            put(&mut r, "startSeq", json!(start_seq));
        }
        put(&mut r, "index", json!(i));
        let busy_elsewhere = prev.iter().any(|o| {
            o["index"] != i
                && (BUSY.contains(&o["state"].as_str().unwrap_or_default())
                    || o["updating"] == true
                    || o["next"].is_object())
        });
        let mut roll = Roll {
            busy_elsewhere: busy_elsewhere
                || (run.rollout_busy && r["updating"] != true && !r["next"].is_object()),
            rolled,
        };
        let mine: Vec<&Value> = pods
            .iter()
            .filter(|p| label(p, mp::LABEL_REPLICA) == Some(&i.to_string()))
            .collect();
        let mut r = replica(
            run, i, r, &mine, obs, ports, &mut roll, &mut out, ranks, start_seq, ha,
        );
        if (roll.rolled && !rolled) || r["next"].is_object() {
            put(&mut r, "updating", json!(true));
        } else if r["state"] == "running" || array(&r["ranks"]).is_empty() {
            del(&mut r, &["updating"]);
        }
        rolled = roll.rolled;
        out.replicas.push(r);
    }
    // Replicas that no longer exist: remove their pods.
    for p in pods {
        if label(p, mp::LABEL_REPLICA)
            .and_then(|v| v.parse::<u32>().ok())
            .is_some_and(|i| i >= replicas)
        {
            out.delete.push((
                name(p).to_string(),
                !run.node_ok(ann(p, mp::ANN_NODE).unwrap_or_default()),
            ));
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn replica(
    run: &Run,
    i: u32,
    mut r: Value,
    mine: &[&Value],
    obs: &HashMap<String, Obs>,
    ports: &mut BTreeSet<u16>,
    roll: &mut Roll,
    out: &mut Out,
    ranks: u32,
    start_seq: u64,
    ha: bool,
) -> Value {
    let model = run.model;
    let now = run.now;
    let prev_ranks = array(&r["ranks"]).to_vec();
    let mut assigned: Vec<String> = if auto(model) {
        prev_ranks
            .iter()
            .filter_map(|k| s(k, "/node").map(String::from))
            .collect()
    } else {
        array(&model["spec"]["placement"]["nodes"][i as usize])
            .iter()
            .filter_map(|x| x.as_str().map(String::from))
            .collect()
    };
    let kill = |out: &mut Out, p: &Value| {
        if !deleting(p) {
            out.delete.push((
                name(p).to_string(),
                !run.node_ok(ann(p, mp::ANN_NODE).unwrap_or_default()),
            ));
        }
    };
    let kill_all = |out: &mut Out, ps: &[&Value]| ps.iter().for_each(|p| kill(out, p));

    if assigned.len() != ranks as usize {
        kill_all(out, mine);
        // Placement owns state and reason of an unplaced replica (`pending`/`no_fit`, or the old failure).
        del(
            &mut r,
            &[
                "endpoint",
                "healthySince",
                "retryAt",
                "catalogWait",
                "modelCard",
                "modelCardSource",
                "next",
            ],
        );
        put(&mut r, "ranks", json!([]));
        if r["state"].is_null() {
            put(&mut r, "state", json!("pending"));
        }
        return r;
    }

    // Rank statuses: keep what we know, mint the instance id once.
    let mut rank_vals: Vec<Value> = (0..ranks)
        .map(|k| {
            let mut v = prev_ranks
                .iter()
                .find(|p| p["rank"] == k)
                .cloned()
                .unwrap_or_else(|| json!({}));
            put(&mut v, "rank", json!(k));
            put(&mut v, "node", json!(assigned[k as usize]));
            if s(&v, "/instanceId").is_none() {
                put(&mut v, "instanceId", json!(mint_instance_id()));
            }
            let dead = !run.node_ok(&assigned[k as usize]);
            match (dead, s(&v, "/nodeNotReadySince").is_some()) {
                (true, false) => put(&mut v, "nodeNotReadySince", json!(ts(now))),
                (false, true) => del(&mut v, &["nodeNotReadySince"]),
                _ => {}
            }
            v
        })
        .collect();

    // Ensure a placed HA successor has its alternate pod name recorded before splitting pods.
    if ha
        && ranks == 1
        && r["next"].is_object()
        && s(&r["next"]["ranks"][0], "/node").is_some()
        && s(&r["next"]["ranks"][0], "/pod").is_none()
    {
        let succ_pod = mp::alternate_pod_name(name(model), i, 0, s(&rank_vals[0], "/pod"));
        put(&mut r["next"]["ranks"][0], "pod", json!(succ_pod));
    }

    // Split by name first: pods named in `next.ranks[].pod` belong to the successor.
    let next_target = (ha && ranks == 1 && r["next"].is_object()).then(|| {
        (
            s(&r["next"]["ranks"][0], "/node").map(String::from),
            s(&r["next"]["ranks"][0], "/pod").map(String::from),
        )
    });
    let mut next_pods: Vec<&Value> = vec![];
    let mut keep: Vec<&Value> = vec![];
    for p in mine {
        if let Some((Some(nn), Some(np))) = &next_target
            && name(p) == np.as_str()
            && ann(p, mp::ANN_NODE) == Some(nn.as_str())
            && label(p, mp::LABEL_RANKS) == Some("1")
        {
            next_pods.push(p);
            continue;
        }
        let k = label(p, mp::LABEL_RANK).and_then(|v| v.parse::<usize>().ok());
        // When the rank status names a pod, keep only that pod and retire any other for the rank.
        let fits = k.is_some_and(|k| {
            k < assigned.len()
                && ann(p, mp::ANN_NODE) == Some(assigned[k].as_str())
                && s(&rank_vals[k], "/pod").is_none_or(|named| name(p) == named)
        }) && label(p, mp::LABEL_RANKS) == Some(&ranks.to_string());
        if fits { keep.push(p) } else { kill(out, p) }
    }

    // A failed replica stays failed until its nodes change or `startSeq` is raised.
    let sticky = r["state"] == "failed"
        && assigned
            .iter()
            .all(|a| failed_nodes(&r).contains(&a.as_str()));
    if sticky {
        kill_all(out, &keep);
        kill_all(out, &next_pods);
        rank_vals.iter_mut().for_each(|v| {
            put(v, "state", json!("failed"));
            del(v, &["pod", "progress"]);
        });
        del(
            &mut r,
            &[
                "endpoint",
                "catalogWait",
                "modelCard",
                "modelCardSource",
                "next",
            ],
        );
        put(&mut r, "ranks", Value::Array(rank_vals));
        return r;
    }
    if r["state"] == "failed" {
        del(
            &mut r,
            &["state", "reason", "message", "attempts", "retryAt"],
        );
    }

    // Before anything replaces the head: an update can arrive with the operator that first records this.
    let wanted = mp::image(model, run.cluster);
    let head = keep
        .iter()
        .find(|p| label(p, mp::LABEL_RANK) == Some("0") && !deleting(p));
    if let Some(p) = head.filter(|p| head_verdict(p, obs).state == "running") {
        put(&mut r, "goodImage", json!(pod_image(p)));
        if s(&r, "/blocked/image").is_some_and(|b| b != wanted) {
            del(&mut r, &["blocked"]);
        }
    }
    let stuck = keep.iter().find(|p| {
        !deleting(p)
            && unpullable(p, now)
            && ann(p, mp::ANN_START_SEQ) == Some(&start_seq.to_string())
    });
    let mut v = if stuck.is_some_and(|p| {
        let why = pod_detail(p, "fetching", None, None).unwrap_or_default();
        fall_back(&mut r, p, &why)
    }) {
        kill_all(out, &keep);
        verdict("pending")
    } else if ranks == 1 && ha {
        let old_running = run.node(&assigned[0]).is_some()
            && keep.first().is_some_and(|p| {
                !deleting(p)
                    && !matches!(phase(p), "Failed" | "Succeeded")
                    && !crashed(p, now)
                    && head_verdict(p, obs).state == "running"
            });
        if r["next"].is_object() && !old_running {
            // The old pod stopped serving while a successor exists: swap at once if placed.
            if let Some(next_node) = s(&r["next"]["ranks"][0], "/node").map(String::from) {
                kill_all(out, &keep);
                let next_seq = n(&r["next"], "/startSeq").unwrap_or(start_seq);
                let next_variant = s(&r["next"], "/variant").map(String::from);
                put(&mut r, "startSeq", json!(next_seq));
                put(&mut r, "placedAt", json!(ts(now)));
                match next_variant {
                    Some(v) => put(&mut r, "variant", json!(v)),
                    None => del(&mut r, &["variant"]),
                }
                del(
                    &mut r,
                    &[
                        "next",
                        "reason",
                        "message",
                        "endpoint",
                        "catalogWait",
                        "modelCard",
                        "modelCardSource",
                    ],
                );
                assigned[0] = next_node.clone();
                put(&mut rank_vals[0], "node", json!(next_node));
                del(
                    &mut rank_vals[0],
                    &["pod", "residentBytes", "loadSeconds", "nodeNotReadySince"],
                );
                if !run.node_ok(&next_node) {
                    put(&mut rank_vals[0], "nodeNotReadySince", json!(ts(now)));
                }
                keep = next_pods;
                single(
                    run, i, &mut r, &assigned, &keep, obs, roll, out, next_seq, false,
                )
            } else {
                del(&mut r, &["next"]);
                if r["startSeq"].as_u64() != Some(start_seq) {
                    del(
                        &mut r,
                        &[
                            "state",
                            "reason",
                            "message",
                            "attempts",
                            "endpoint",
                            "peerPort",
                            "failedNodes",
                            "retryAt",
                            "healthySince",
                            "catalogWait",
                            "modelCard",
                            "modelCardSource",
                        ],
                    );
                    put(&mut r, "startSeq", json!(start_seq));
                }
                single(
                    run, i, &mut r, &assigned, &keep, obs, roll, out, start_seq, false,
                )
            }
        } else if r["next"].is_object() {
            if let Some(swapped) = advance_next(
                run,
                i,
                &mut r,
                &mut rank_vals[0],
                keep[0],
                &next_pods,
                obs,
                out,
                start_seq,
            ) {
                return swapped;
            }
            head_verdict(keep[0], obs)
        } else if old_running {
            single(
                run, i, &mut r, &assigned, &keep, obs, roll, out, start_seq, true,
            )
        } else {
            if r["startSeq"].as_u64() != Some(start_seq) {
                del(
                    &mut r,
                    &[
                        "state",
                        "reason",
                        "message",
                        "attempts",
                        "endpoint",
                        "peerPort",
                        "failedNodes",
                        "retryAt",
                        "healthySince",
                        "catalogWait",
                        "modelCard",
                        "modelCardSource",
                    ],
                );
                put(&mut r, "startSeq", json!(start_seq));
            }
            single(
                run, i, &mut r, &assigned, &keep, obs, roll, out, start_seq, false,
            )
        }
    } else if ranks == 1 {
        single(
            run, i, &mut r, &assigned, &keep, obs, roll, out, start_seq, false,
        )
    } else {
        multi(
            run, i, &mut r, &assigned, &keep, obs, ports, roll, out, start_seq,
        )
    };

    if v.state != "failed" && v.message.is_none() {
        let own = Some(&r["blocked"]).filter(|b| s(b, "/image") == Some(wanted.as_str()));
        let block = own.or_else(|| mp::rollout_blocked(run.model, &wanted));
        v.message = block.and_then(|b| blocked_message(&r, b));
    }

    // Fold each rank's observation into its status, falling back to the head when a follower
    // has not reported its own `/health` progress (e.g. after closing HTTP to follow rank 0).
    for (k, rv) in rank_vals.iter_mut().enumerate() {
        let pod = keep
            .iter()
            .find(|p| label(p, mp::LABEL_RANK) == Some(&k.to_string()));
        match pod {
            Some(p) => put(rv, "pod", json!(name(p))),
            None => del(rv, &["pod"]),
        }
        let (state, rank_progress, rank_step) = if k == 0 || v.reason == Some(WAITING) {
            (
                v.state,
                if k == 0 {
                    v.progress.as_ref().map(|Progress(a, b)| Progress(*a, *b))
                } else {
                    None
                },
                if k == 0 { v.step.clone() } else { None },
            )
        } else {
            follower_verdict(v.state, pod.copied(), obs)
        };
        put(rv, "state", json!(state));
        match rank_progress {
            Some(Progress(done, total)) => {
                put(rv, "progress", json!({"done": done, "total": total}))
            }
            None => del(rv, &["progress"]),
        }
        match (rank_step.as_deref(), state) {
            (Some(step), "loading" | "fetching") => put(rv, "step", json!(step)),
            _ => del(rv, &["step"]),
        }
        let rank_detail = if let Some(p) = pod {
            let tail = obs.get(name(p)).and_then(|o| o.tail.as_deref());
            pod_detail(p, state, rank_step.as_deref(), tail)
        } else if v.reason == Some(WAITING) {
            v.waiting
                .iter()
                .find(|g| g["node"] == rv["node"])
                .and_then(|g| g["message"].as_str())
                .map(|m| truncate_text(m, 200))
        } else if state != "running" {
            v.message.as_deref().map(|m| truncate_text(m, 200))
        } else {
            None
        };
        match rank_detail {
            Some(d) if !d.is_empty() => put(rv, "detail", json!(d)),
            _ => del(rv, &["detail"]),
        }
        if k == 0 {
            let max_card_bytes = max_model_card_bytes(spec_u32(run.model, "replicas", 1));
            let cur_key = pod.map(|p| pod_card_key(p));
            let stale_source = cur_key.as_deref().is_some_and(|key| {
                s(&r, "/modelCardSource").is_some_and(|src| source_incarnation(src) != key)
            });
            let card_obs = pod
                .and_then(|p| obs.get(name(p)))
                .and_then(|o| o.card.as_ref());
            match (v.state, card_obs) {
                ("running", Some(c)) => {
                    if stale_source || rv["loadSeconds"].is_null() {
                        put(rv, "residentBytes", json!(c.bytes));
                        match c.load_seconds {
                            Some(secs) => put(rv, "loadSeconds", json!(secs)),
                            None => del(rv, &["loadSeconds"]),
                        }
                    }
                    if let Some(key) = cur_key.as_deref() {
                        apply_card_obs(&mut r, c, key, max_card_bytes);
                    } else {
                        del(&mut r, &["modelCard", "modelCardSource"]);
                    }
                }
                ("running", None) => {
                    if stale_source {
                        del(rv, &["residentBytes", "loadSeconds"]);
                        del(&mut r, &["modelCard", "modelCardSource"]);
                    } else if !r["modelCard"].is_null()
                        && !model_card_fits(&r["modelCard"], max_card_bytes)
                    {
                        tracing::warn!(
                            max_bytes = max_card_bytes,
                            "pruning retained modelCard exceeding current replica budget"
                        );
                        del(&mut r, &["modelCard"]);
                        if let Some(key) = cur_key.as_deref() {
                            put(
                                &mut r,
                                "modelCardSource",
                                json!(rejected_card_source(key, max_card_bytes)),
                            );
                        }
                    }
                }
                _ => {
                    del(rv, &["residentBytes", "loadSeconds"]);
                    del(&mut r, &["modelCard", "modelCardSource"]);
                }
            }
        }
    }
    let replica_state =
        if v.state == "loading" && rank_vals.iter().any(|rv| rv["state"] == "fetching") {
            "fetching"
        } else {
            v.state
        };
    put(&mut r, "ranks", Value::Array(rank_vals));
    put(&mut r, "state", json!(replica_state));
    for (k, x) in [
        ("reason", v.reason.map(String::from)),
        ("message", v.message),
        ("endpoint", v.endpoint),
    ] {
        match x {
            Some(x) => put(&mut r, k, json!(x)),
            None => del(&mut r, &[k]),
        }
    }
    if v.waiting.is_empty() {
        del(&mut r, &["catalogWait"]);
    } else {
        put(&mut r, "catalogWait", json!(v.waiting));
    }
    r
}

/// True when a running engine's `/health` progress step is downloading model files.
fn is_fetch_step(step: Option<&str>) -> bool {
    step.is_some_and(|s| s.starts_with("model-loader ") || s.starts_with("download "))
}

fn follower_state(head: &str, pod: Option<&Value>) -> &'static str {
    match (head, pod) {
        ("running", _) => "running",
        ("failed", _) => "failed",
        ("fetching", _) => "fetching",
        (_, Some(p)) if phase(p) == "Running" => "loading",
        _ => "fetching",
    }
}

/// State, progress, and step of a follower rank from its own `/health`, falling back to the head.
fn follower_verdict(
    head: &str,
    pod: Option<&Value>,
    obs: &HashMap<String, Obs>,
) -> (&'static str, Option<Progress>, Option<String>) {
    match head {
        "running" => return ("running", None, None),
        "failed" => return ("failed", None, None),
        _ => {}
    }
    if let Some(p) = pod
        && phase(p) == "Running"
        && let Some(Health::Loading(pr, step)) = obs.get(name(p)).map(|o| &o.health)
    {
        let state = if is_fetch_step(step.as_deref()) {
            "fetching"
        } else {
            "loading"
        };
        return (
            state,
            pr.as_ref().map(|Progress(a, b)| Progress(*a, *b)),
            step.clone(),
        );
    }
    (follower_state(head, pod), None, None)
}

/// State of a head pod from its phase, readiness and `/health`.
fn head_verdict(p: &Value, obs: &HashMap<String, Obs>) -> Verdict {
    let port = ann(p, mp::ANN_PORT).unwrap_or("8080");
    let endpoint = pod_ip(p).map(|ip| format!("{ip}:{port}"));
    if pod_ready(p) {
        return Verdict {
            endpoint,
            ..verdict("running")
        };
    }
    if phase(p) != "Running" {
        return verdict("fetching");
    }
    match obs.get(name(p)).map(|o| &o.health) {
        Some(Health::Ok) => Verdict {
            endpoint,
            ..verdict("running")
        },
        Some(Health::Loading(pr, step)) => Verdict {
            progress: pr.as_ref().map(|Progress(a, b)| Progress(*a, *b)),
            step: step.clone(),
            ..verdict(if is_fetch_step(step.as_deref()) {
                "fetching"
            } else {
                "loading"
            })
        },
        _ => verdict("fetching"),
    }
}

/// Advances an in-flight HA successor while the old pod keeps serving.
/// Returns `Some(r)` when the successor becomes `running` and swaps into `r` (leaving the old pod
/// untouched until the following pass); returns `None` while the old pod keeps describing `r`.
#[allow(clippy::too_many_arguments)]
fn advance_next(
    run: &Run,
    i: u32,
    r: &mut Value,
    cur_rank: &mut Value,
    cur_pod: &Value,
    next_pods: &[&Value],
    obs: &HashMap<String, Obs>,
    out: &mut Out,
    start_seq: u64,
) -> Option<Value> {
    let reason = r["next"]["reason"].as_str().unwrap_or_default().to_string();
    let cur_node_name = s(cur_rank, "/node").unwrap_or_default().to_string();
    // Cancel an in-flight rollout once the serving pod already satisfies the desired state or move reason.
    let cancel = match reason.as_str() {
        "update" | "restart" => run.node(&cur_node_name).is_some_and(|node| {
            let rid = run.recipe_id(Some(r), Some(cur_pod));
            let mut want_in = run.input(node, Some(r), &rid, i, 0, 1, 0, 0, "");
            want_in.start_seq = start_seq;
            let want = mp::pod(&want_in);
            ann(cur_pod, mp::ANN_HASH) == ann(&want, mp::ANN_HASH)
                && ann(cur_pod, mp::ANN_START_SEQ) == Some(&start_seq.to_string())
        }),
        "move" => run.node(&cur_node_name).is_some_and(|node| {
            let node_cls = class(&run.cluster["spec"], node)["name"]
                .as_str()
                .unwrap_or_default();
            node["spec"]["schedulable"] != false
                && s(run.model, "/spec/placement/nodeClass").is_none_or(|want| want == node_cls)
                && crate::placement::replica_variant_ok(run.cluster, run.model, node, r)
        }),
        "rebalance" => false,
        _ => false,
    };
    if cancel {
        for np in next_pods {
            if !deleting(np) {
                out.delete.push((
                    name(np).to_string(),
                    !run.node_ok(ann(np, mp::ANN_NODE).unwrap_or_default()),
                ));
            }
        }
        del(r, &["next", "updating"]);
        return None;
    }

    let next_seq = n(&r["next"], "/startSeq").unwrap_or(start_seq);
    if next_seq != start_seq {
        // A newer startSeq supersedes any in-flight successor and clears failedNodes.
        for np in next_pods {
            if !deleting(np) {
                out.delete.push((
                    name(np).to_string(),
                    !run.node_ok(ann(np, mp::ANN_NODE).unwrap_or_default()),
                ));
            }
        }
        del(r, &["failedNodes"]);
        let next_reason = if reason == "move" { "move" } else { "restart" };
        put(
            r,
            "next",
            json!({"reason": next_reason, "startSeq": start_seq, "ranks": [], "state": "pending"}),
        );
        return None;
    }
    let next_node_name = s(&r["next"]["ranks"][0], "/node")?.to_string();
    let next_pod_name = s(&r["next"]["ranks"][0], "/pod")
        .map(String::from)
        .unwrap_or_else(|| mp::alternate_pod_name(name(run.model), i, 0, s(cur_rank, "/pod")));
    let next_pod = next_pods.first().copied();

    let fail_successor = |r: &mut Value, out: &mut Out, msg: String| {
        if let Some(np) = next_pod
            && !deleting(np)
        {
            out.delete
                .push((name(np).to_string(), !run.node_ok(&next_node_name)));
        }
        mark_failed(r, std::slice::from_ref(&next_node_name));
        if reason == "rebalance" {
            del(r, &["next"]);
        } else {
            put(&mut r["next"], "ranks", json!([]));
            put(&mut r["next"], "state", json!("pending"));
            put(&mut r["next"], "message", json!(msg));
            del(&mut r["next"], &["catalogWait", "variant"]);
        }
    };

    let Some(next_node) = run.node(&next_node_name) else {
        fail_successor(r, out, format!("node {next_node_name} is not joined"));
        return None;
    };
    let next_rid = run.recipe_id(Some(&r["next"]), next_pod);
    let mut succ_in = run.input(next_node, Some(&r["next"]), &next_rid, i, 0, 1, 0, 0, "");
    succ_in.start_seq = next_seq;
    let want_succ = mp::pod_named(&succ_in, Some(&next_pod_name));

    if let Some(np) = next_pod {
        if deleting(np) {
            put(&mut r["next"], "state", json!("pending"));
            put(&mut r["next"]["ranks"][0], "state", json!("pending"));
            return None;
        }
        // Verify the successor pod matches the current desired spec and startSeq before promoting.
        if ann(np, mp::ANN_HASH) != ann(&want_succ, mp::ANN_HASH)
            || ann(np, mp::ANN_START_SEQ) != Some(&next_seq.to_string())
        {
            out.delete
                .push((name(np).to_string(), !run.node_ok(&next_node_name)));
            put(&mut r["next"], "state", json!("pending"));
            put(&mut r["next"]["ranks"][0], "state", json!("pending"));
            return None;
        }
        if matches!(phase(np), "Failed" | "Succeeded") {
            fail_successor(
                r,
                out,
                append_termination_line("the successor pod failed", termination_line(np)),
            );
            return None;
        }
        if crashed(np, run.now) {
            fail_successor(
                r,
                out,
                append_termination_line(
                    "the successor engine keeps crashing",
                    termination_line(np),
                ),
            );
            return None;
        }
        let sv = head_verdict(np, obs);
        if sv.state == "running" {
            let mut swapped = r.clone();
            let next_variant = s(&r["next"], "/variant").map(String::from);
            put(&mut swapped, "startSeq", json!(next_seq));
            put(&mut swapped, "placedAt", json!(ts(run.now)));
            put(&mut swapped, "state", json!("running"));
            match next_variant {
                Some(v) => put(&mut swapped, "variant", json!(v)),
                None => del(&mut swapped, &["variant"]),
            }
            del(
                &mut swapped,
                &[
                    "next",
                    "reason",
                    "message",
                    "catalogWait",
                    "modelCard",
                    "modelCardSource",
                ],
            );
            match sv.endpoint {
                Some(ep) => put(&mut swapped, "endpoint", json!(ep)),
                None => del(&mut swapped, &["endpoint"]),
            }
            let mut rv = cur_rank.clone();
            put(&mut rv, "rank", json!(0));
            put(&mut rv, "node", json!(next_node_name));
            put(&mut rv, "pod", json!(name(np)));
            put(&mut rv, "state", json!("running"));
            del(
                &mut rv,
                &[
                    "residentBytes",
                    "loadSeconds",
                    "progress",
                    "step",
                    "detail",
                    "nodeNotReadySince",
                ],
            );
            if let Some(c) = obs.get(name(np)).and_then(|o| o.card.as_ref()) {
                put(&mut rv, "residentBytes", json!(c.bytes));
                if let Some(secs) = c.load_seconds {
                    put(&mut rv, "loadSeconds", json!(secs));
                }
                let max_card_bytes = max_model_card_bytes(spec_u32(run.model, "replicas", 1));
                apply_card_obs(&mut swapped, c, &pod_card_key(np), max_card_bytes);
            }
            put(&mut swapped, "ranks", json!([rv]));
            return Some(swapped);
        }
    }

    // Successor has not run yet: fail it off this node if the node was cordoned
    // or stayed not Ready past the failover window.
    let dead = !run.node_ok(&next_node_name);
    match (
        dead,
        s(&r["next"]["ranks"][0], "/nodeNotReadySince").is_some(),
    ) {
        (true, false) => put(
            &mut r["next"]["ranks"][0],
            "nodeNotReadySince",
            json!(ts(run.now)),
        ),
        (false, true) => del(&mut r["next"]["ranks"][0], &["nodeNotReadySince"]),
        _ => {}
    }
    if run
        .cordoned(std::slice::from_ref(&next_node_name))
        .is_some()
    {
        fail_successor(r, out, format!("node {next_node_name} is cordoned"));
        return None;
    }
    let next_cls = class(&run.cluster["spec"], next_node)["name"]
        .as_str()
        .unwrap_or_default();
    if s(run.model, "/spec/placement/nodeClass").is_some_and(|want| want != next_cls) {
        fail_successor(
            r,
            out,
            format!("node {next_node_name} is not of the required class"),
        );
        return None;
    }
    let node_lost = dead
        && (parse_ts(&r["next"]["ranks"][0], "/nodeNotReadySince")
            .is_some_and(|t| run.now - t >= run.failover())
            || array(&next_node["status"]["conditions"])
                .iter()
                .find(|c| c["type"] == "Ready")
                .and_then(|c| parse_ts(c, "/lastTransitionTime"))
                .is_some_and(|t| run.now - t >= run.failover()));
    if node_lost {
        fail_successor(r, out, format!("node {next_node_name} is not ready"));
        return None;
    }

    let Some(np) = next_pod else {
        if dead {
            put(&mut r["next"], "state", json!("pending"));
            put(
                &mut r["next"],
                "message",
                json!(format!("node {next_node_name} is not ready")),
            );
            put(&mut r["next"]["ranks"][0], "state", json!("pending"));
            return None;
        }
        let next_gaps = run.gaps_for(std::slice::from_ref(&next_node_name), Some(&r["next"]));
        if !next_gaps.is_empty() {
            put(&mut r["next"], "state", json!("pending"));
            put(&mut r["next"], "message", json!(wait_message(&next_gaps)));
            put(&mut r["next"], "catalogWait", json!(next_gaps));
            put(&mut r["next"]["ranks"][0], "state", json!("pending"));
            if let Some(msg) = r["next"]["catalogWait"][0]["message"].as_str() {
                let detail = truncate_text(msg, 200);
                put(&mut r["next"]["ranks"][0], "detail", json!(detail));
            }
            return None;
        }
        out.create.push(want_succ);
        put(&mut r["next"], "state", json!("fetching"));
        del(&mut r["next"], &["message", "catalogWait"]);
        put(&mut r["next"]["ranks"][0], "state", json!("fetching"));
        del(&mut r["next"]["ranks"][0], &["progress", "step", "detail"]);
        return None;
    };

    let sv = head_verdict(np, obs);
    put(&mut r["next"], "state", json!(sv.state));
    del(&mut r["next"], &["catalogWait"]);
    if dead {
        put(
            &mut r["next"],
            "message",
            json!(format!("node {next_node_name} is not ready")),
        );
    } else {
        del(&mut r["next"], &["message"]);
    }
    let nr = &mut r["next"]["ranks"][0];
    put(nr, "rank", json!(0));
    put(nr, "node", json!(next_node_name));
    put(nr, "pod", json!(name(np)));
    put(nr, "state", json!(sv.state));
    match sv.progress {
        Some(Progress(done, total)) => put(nr, "progress", json!({"done": done, "total": total})),
        None => del(nr, &["progress"]),
    }
    match (sv.step.as_deref(), sv.state) {
        (Some(step), "loading" | "fetching") => put(nr, "step", json!(step)),
        _ => del(nr, &["step"]),
    }
    let tail = obs.get(name(np)).and_then(|o| o.tail.as_deref());
    match pod_detail(np, sv.state, sv.step.as_deref(), tail) {
        Some(d) if !d.is_empty() => put(nr, "detail", json!(d)),
        _ => del(nr, &["detail"]),
    }
    None
}

#[allow(clippy::too_many_arguments)]
fn single(
    run: &Run,
    i: u32,
    r: &mut Value,
    assigned: &[String],
    keep: &[&Value],
    obs: &HashMap<String, Obs>,
    roll: &mut Roll,
    out: &mut Out,
    start_seq: u64,
    ha: bool,
) -> Verdict {
    let Some(node) = run.node(&assigned[0]) else {
        keep.iter()
            .for_each(|p| out.delete.push((name(p).to_string(), true)));
        return Verdict {
            reason: Some(NOT_JOINED),
            message: Some(format!("node {} is not joined", assigned[0])),
            ..verdict("pending")
        };
    };
    let rid = run.recipe_id(Some(r), keep.first().copied());
    let mut want_in = run.input(node, Some(r), &rid, i, 0, 1, 0, 0, "");
    want_in.start_seq = start_seq;
    let want = mp::pod(&want_in);
    let gaps = run.gaps_for(assigned, Some(r));
    let cordoned = run.cordoned(assigned);
    let Some(p) = keep.first() else {
        if let Some(c) = cordoned {
            return Verdict {
                reason: Some(CORDONED),
                message: Some(format!("node {c} is cordoned")),
                ..verdict("pending")
            };
        }
        if s(run.model, "/spec/placement/mode") == Some("Auto")
            && !crate::placement::replica_variant_ok(run.cluster, run.model, node, r)
        {
            return Verdict {
                reason: Some("no_fit"),
                message: Some("waiting for a compatible node".into()),
                ..verdict("pending")
            };
        }
        if !gaps.is_empty() {
            return waiting(gaps);
        }
        out.create.push(want);
        return verdict("fetching");
    };
    if deleting(p) {
        return verdict("pending");
    }
    let seq_changed = ann(p, mp::ANN_START_SEQ) != Some(&start_seq.to_string());
    // A spec update restarts a healthy replica only once its new weights are listed.
    let stale = ann(p, mp::ANN_HASH) != ann(&want, mp::ANN_HASH);
    if !stale {
        record_recipe(out, p, &want);
    }
    let window_allows = run.window_open() || r["updating"] == true;
    if ha {
        // Serving HA replica: open `next` instead of deleting the running pod.
        let mut v = head_verdict(p, obs);
        if seq_changed {
            if roll.allow() {
                del(r, &["failedNodes"]);
                put(
                    r,
                    "next",
                    json!({"reason": "restart", "startSeq": start_seq, "ranks": [], "state": "pending"}),
                );
            }
        } else if stale {
            if !window_allows {
                v.message = Some(run.maintenance_held_message());
            } else if roll.allow() {
                put(
                    r,
                    "next",
                    json!({"reason": "update", "startSeq": start_seq, "ranks": [], "state": "pending"}),
                );
            }
        }
        return v;
    }
    let outdated = seq_changed
        || (stale && window_allows && gaps.is_empty() && cordoned.is_none() && roll.allow());
    if outdated || matches!(phase(p), "Failed" | "Succeeded") {
        out.delete
            .push((name(p).to_string(), !run.node_ok(&assigned[0])));
        return verdict("pending");
    }
    if crashed(p, run.now) {
        let msg = append_termination_line("the engine keeps crashing", termination_line(p));
        out.delete.push((name(p).to_string(), false));
        if fall_back(r, p, &msg) {
            return verdict("pending");
        }
        mark_failed(r, assigned);
        return Verdict {
            reason: Some("crashed"),
            message: Some(msg),
            ..verdict("failed")
        };
    }
    let mut v = head_verdict(p, obs);
    if !run.node_ok(&assigned[0]) && v.state != "running" {
        v.message = Some(format!("node {} is not ready", assigned[0]));
    }
    if stale && !gaps.is_empty() {
        v = held(v, gaps);
    } else if let (true, Some(c)) = (stale, cordoned) {
        v.message = Some(format!("update held, node {c} is cordoned"));
    } else if stale && !window_allows {
        v.message = Some(run.maintenance_held_message());
    }
    v
}

#[allow(clippy::too_many_arguments)]
fn multi(
    run: &Run,
    i: u32,
    r: &mut Value,
    assigned: &[String],
    keep: &[&Value],
    obs: &HashMap<String, Obs>,
    ports: &mut BTreeSet<u16>,
    roll: &mut Roll,
    out: &mut Out,
    start_seq: u64,
) -> Verdict {
    let now = run.now;
    let ranks = assigned.len();
    let by_rank: Vec<Option<&Value>> = (0..ranks)
        .map(|k| {
            keep.iter()
                .find(|p| label(p, mp::LABEL_RANK) == Some(&k.to_string()))
                .copied()
        })
        .collect();
    let kill_all = |out: &mut Out| {
        keep.iter().filter(|p| !deleting(p)).for_each(|p| {
            out.delete.push((
                name(p).to_string(),
                !run.node_ok(ann(p, mp::ANN_NODE).unwrap_or_default()),
            ));
        })
    };
    let failed_all =
        |r: &mut Value, out: &mut Out, reason: &'static str, msg: &str, sticky: bool| {
            kill_all(out);
            if sticky {
                mark_failed(r, assigned);
            }
            Verdict {
                reason: Some(reason),
                message: Some(msg.into()),
                ..verdict("failed")
            }
        };

    let mut attempts = n(r, "/attempts").unwrap_or(0) as u32;
    let peer = n(r, "/peerPort")
        .map(|p| p as u16)
        .or_else(|| {
            keep.iter()
                .find_map(|p| ann(p, mp::ANN_PEER_PORT)?.parse().ok())
        })
        .or_else(|| {
            let free = (mp::PEER_PORT_FIRST..mp::PEER_PORT_FIRST + mp::PEER_PORT_COUNT)
                .find(|p| !ports.contains(p))?;
            ports.insert(free);
            Some(free)
        });
    let Some(peer) = peer else {
        return failed_all(
            r,
            out,
            "no_free_port",
            "no free peer port in 29500..29599",
            false,
        );
    };
    put(r, "peerPort", json!(peer));
    put(r, "attempts", json!(attempts));

    if let Some(gone) = assigned.iter().find(|a| run.node(a).is_none()) {
        kill_all(out);
        return Verdict {
            reason: Some(NOT_JOINED),
            message: Some(format!("node {gone} is not joined")),
            ..verdict("pending")
        };
    }
    let Some(head_addr) = run
        .node(&assigned[0])
        .and_then(|k| s(k, "/status/address"))
        .map(String::from)
    else {
        kill_all(out);
        return Verdict {
            message: Some(format!("node {} has no address", assigned[0])),
            ..verdict("pending")
        };
    };
    let nodes: Vec<&Value> = assigned.iter().filter_map(|a| run.node(a)).collect();

    // Pods are immutable: compare each against the pod it would be rendered as today.
    let rid = run.recipe_id(Some(r), keep.first().copied());
    let render = |rep: &Value, k: usize, attempt: u32| {
        mp::pod(&run.input(
            nodes[k],
            Some(rep),
            &rid,
            i,
            k as u32,
            ranks as u32,
            attempt,
            peer,
            &head_addr,
        ))
    };
    let stale = |k: usize, p: &Value| {
        let attempt = ann(p, mp::ANN_ATTEMPT)
            .and_then(|a| a.parse().ok())
            .unwrap_or(attempts);
        ann(p, mp::ANN_HASH) != ann(&render(r, k, attempt), mp::ANN_HASH)
    };
    let seq_changed = keep
        .iter()
        .any(|p| ann(p, mp::ANN_START_SEQ) != Some(&start_seq.to_string()));
    let hash_changed = by_rank
        .iter()
        .enumerate()
        .any(|(k, p)| p.is_some_and(|p| stale(k, p)));
    if !hash_changed {
        for (k, p) in by_rank.iter().enumerate() {
            if let Some(p) = p {
                record_recipe(out, p, &render(r, k, attempts));
            }
        }
    }
    // A spec update restarts a healthy replica only once every rank's loader lists its weights.
    let gaps = run.gaps_for(assigned, Some(r));
    let cordoned = run.cordoned(assigned);
    let window_allows = run.window_open() || r["updating"] == true;
    if seq_changed
        || (hash_changed && window_allows && gaps.is_empty() && cordoned.is_none() && roll.allow())
    {
        kill_all(out);
        return verdict("pending");
    }
    if keep.iter().any(|p| deleting(p)) {
        return verdict("pending");
    }

    // Any rank lost takes the whole replica down: restart as a unit.
    let oldest = keep
        .iter()
        .filter_map(|p| parse_ts(p, "/metadata/creationTimestamp"))
        .min();
    let settled = oldest.is_some_and(|t| now - t >= SETTLE_SECS);
    let missing = by_rank
        .iter()
        .enumerate()
        .any(|(k, pod)| pod.is_none() && (settled || r["ranks"][k]["pod"].is_string()));
    let lost = keep
        .iter()
        .any(|p| matches!(phase(p), "Failed" | "Succeeded"))
        || missing
        || array(&r["ranks"])
            .iter()
            .any(|k| parse_ts(k, "/nodeNotReadySince").is_some_and(|t| now - t >= run.failover()));
    if lost && !keep.is_empty() {
        out.logs.push((i, ranks as u32));
        // The first rank to exit has the cause; the others only report a lost peer.
        let ended = by_rank.iter().flatten().filter_map(|p| terminated(p));
        let line = ended
            .min_by_key(|t| t["finishedAt"].as_str())
            .and_then(last_line);
        if attempts >= MAX_ATTEMPTS {
            let msg = append_termination_line("a rank kept exiting", line);
            if fall_back(r, keep[0], &msg) {
                kill_all(out);
                return verdict("pending");
            }
            return failed_all(r, out, "rank_exit", &msg, true);
        }
        attempts += 1;
        put(r, "attempts", json!(attempts));
        put(r, "retryAt", json!(ts(now + BACKOFF[attempts as usize])));
        del(r, &["healthySince"]);
        kill_all(out);
        return Verdict {
            message: Some(append_termination_line(
                "restarting after a lost rank",
                line,
            )),
            ..verdict("pending")
        };
    }

    if keep.is_empty() {
        if parse_ts(r, "/retryAt").is_some_and(|t| t > now) {
            return verdict("pending");
        }
        if let Some(c) = cordoned {
            return Verdict {
                reason: Some(CORDONED),
                message: Some(format!("node {c} is cordoned")),
                ..verdict("pending")
            };
        }
        if auto(run.model)
            && nodes
                .iter()
                .any(|node| !crate::placement::replica_variant_ok(run.cluster, run.model, node, r))
        {
            return Verdict {
                reason: Some("no_fit"),
                message: Some("waiting for compatible nodes".into()),
                ..verdict("pending")
            };
        }
        del(r, &["retryAt"]);
        // All ranks start together or none does: a rank created alone would be lost to its peers.
        // Ranks that already exist are completed regardless, so none is orphaned.
        if !gaps.is_empty() {
            del(r, &["healthySince"]);
            return waiting(gaps);
        }
    }
    for k in (0..ranks).filter(|k| by_rank[*k].is_none()) {
        out.create.push(render(r, k, attempts));
    }
    let head = by_rank[0];
    let mut v = match head {
        Some(p) => head_verdict(p, obs),
        None => verdict("fetching"),
    };
    if v.state == "running" {
        let since = parse_ts(r, "/healthySince").unwrap_or_else(|| {
            put(r, "healthySince", json!(ts(now)));
            now
        });
        if attempts > 0 && now - since >= HEALTHY_RESET_SECS {
            put(r, "attempts", json!(0));
        }
    } else {
        del(r, &["healthySince"]);
    }
    if hash_changed && !gaps.is_empty() {
        v = held(v, gaps);
    } else if let (true, Some(c)) = (hash_changed, cordoned) {
        v.message = Some(format!("update held, node {c} is cordoned"));
    } else if hash_changed && !window_allows {
        v.message = Some(run.maintenance_held_message());
    }
    v
}

// ---- reconcile -------------------------------------------------------------------------

/// Conditions written by others, kept as they are.
fn foreign(status: &Value) -> Vec<Value> {
    array(&status["conditions"])
        .iter()
        .filter(|c| {
            !matches!(
                c["type"].as_str(),
                Some(
                    "Ready"
                        | "Placed"
                        | "CatalogReady"
                        | "NotInPortal"
                        | "Conflict"
                        | "RolloutBlocked"
                )
            )
        })
        .cloned()
        .collect()
}

fn with_message(mut c: Value, msg: &str) -> Value {
    if !msg.is_empty() {
        put(&mut c, "message", json!(msg));
    }
    c
}

/// Sticky sessions are managed automatically by the operator when a prompt-cache-sensitive
/// workload (`llm` or `live`) is scaled horizontally (`spec.replicas > 1`).
pub(crate) fn sticky_sessions_enabled(model: &Value) -> bool {
    let want = spec_u32(model, "replicas", 1);
    let workload = s(model, "/spec/workload").unwrap_or("llm");
    want > 1 && matches!(workload, "llm" | "live")
}

/// Status of a model that is not reconciled.
fn rejected(model: &Value, (reason, msg): &Reject, generation: Option<i64>) -> Value {
    let status = &model["status"];
    let mut conds = foreign(status);
    conds.push(with_message(condition(status, "Ready", false, reason), msg));
    if *reason == "not_in_portal" {
        conds.push(with_message(
            condition(status, "NotInPortal", true, reason),
            msg,
        ));
    }
    if matches!(*reason, "catalog_conflict" | "name_conflict") {
        conds.push(with_message(
            condition(status, "Conflict", true, reason),
            msg,
        ));
    }
    let mut st = status.clone();
    put(&mut st, "conditions", Value::Array(conds));
    put(&mut st, "readyReplicas", json!(0));
    if let Some(obj) = st.as_object_mut() {
        obj.remove("stickySessions");
    }
    if let Some(g) = generation {
        put(&mut st, "observedGeneration", json!(g));
    }
    st
}

fn finished(
    model: &Value,
    wanted_image: &str,
    replicas: Vec<Value>,
    ranks: u32,
    generation: Option<i64>,
) -> Value {
    let status = &model["status"];
    let want = spec_u32(model, "replicas", 1) as usize;
    let running = replicas.iter().filter(|r| r["state"] == "running").count();
    let placed = replicas
        .iter()
        .all(|r| array(&r["ranks"]).len() == ranks as usize);
    let lagging = replicas.iter().find(|r| r["state"] != "running");
    let reason = lagging.map_or("ready", |r| {
        r["reason"]
            .as_str()
            .or(r["state"].as_str())
            .unwrap_or("pending")
    });
    let msg = format!("{running}/{want} replicas running");
    let mut st = status.clone();
    let mut conds = foreign(status);
    conds.push(with_message(
        condition(status, "Ready", running >= want, reason),
        &msg,
    ));
    conds.push(condition(
        status,
        "Placed",
        placed,
        if placed { "placed" } else { "unplaced" },
    ));
    let wait: Vec<Value> = replicas
        .iter()
        .flat_map(|r| array(&r["catalogWait"]).to_vec())
        .collect();
    conds.push(with_message(
        condition(
            status,
            "CatalogReady",
            wait.is_empty(),
            wait.first()
                .and_then(|g| g["reason"].as_str())
                .unwrap_or("listed"),
        ),
        &if wait.is_empty() {
            String::new()
        } else {
            wait_message(&wait)
        },
    ));
    let blocked = replicas
        .iter()
        .find(|r| s(r, "/blocked/image") == Some(wanted_image));
    if let Some(msg) = blocked.and_then(|r| blocked_message(r, &r["blocked"])) {
        conds.push(with_message(
            condition(status, "RolloutBlocked", true, "image_failed"),
            &msg,
        ));
    }
    put(&mut st, "replicas", Value::Array(replicas));
    put(&mut st, "readyReplicas", json!(running));
    put(&mut st, "conditions", Value::Array(conds));
    if sticky_sessions_enabled(model) {
        put(&mut st, "stickySessions", json!(true));
    } else if let Some(obj) = st.as_object_mut() {
        obj.remove("stickySessions");
    }
    if let Some(g) = generation {
        put(&mut st, "observedGeneration", json!(g));
    }
    st
}

/// Every node a model is (or will be) on.
fn model_nodes(model: &Value) -> Vec<String> {
    let from = |v: Vec<&Value>| {
        v.into_iter()
            .filter_map(|x| x.as_str().map(String::from))
            .collect::<Vec<_>>()
    };
    if auto(model) {
        array(&model["status"]["replicas"])
            .iter()
            .flat_map(|r| array(&r["ranks"]))
            .filter_map(|k| s(k, "/node").map(String::from))
            .collect()
    } else {
        from(
            array(&model["spec"]["placement"]["nodes"])
                .iter()
                .flat_map(array)
                .collect(),
        )
    }
}

// Invalid recipes and storage conflicts normally leave pods untouched. Consent still wins.
fn withdrawn<'a>(model: &Value, pods: &'a [Value], excluded: &[Value]) -> Vec<&'a str> {
    if excluded.is_empty() {
        return vec![];
    }
    let mine = pods.iter().filter(|p| owned(p, model));
    let revoked: BTreeSet<_> = mine
        .clone()
        .filter(|p| excluded.contains(&p["metadata"]["annotations"][mp::ANN_NODE]))
        .filter_map(|p| label(p, mp::LABEL_REPLICA))
        .collect();
    mine.filter(|p| {
        !deleting(p) && label(p, mp::LABEL_REPLICA).is_some_and(|r| revoked.contains(r))
    })
    .map(name)
    .collect()
}

/// Indexes of the models rejected for a served name another model holds on one of their nodes.
/// The earliest-created model keeps a (node, served name); `served` is `None` for an invalid model.
fn name_conflicts(models: &mut [Value], served: &[Option<String>]) -> BTreeSet<usize> {
    let mut claims: HashMap<(String, String), String> = HashMap::new();
    let mut order: Vec<usize> = (0..models.len()).filter(|k| served[*k].is_some()).collect();
    order.sort_by_key(|k| {
        (
            s(&models[*k], "/metadata/creationTimestamp").map(String::from),
            name(&models[*k]).to_string(),
        )
    });
    let mut conflicted = BTreeSet::new();
    for &k in &order {
        let me = name(&models[k]).to_string();
        for node in model_nodes(&models[k]) {
            let key = (node, served[k].clone().expect("filtered valid"));
            if *claims.entry(key).or_insert_with(|| me.clone()) != me {
                conflicted.insert(k);
            }
        }
    }
    // A successor may not land where another model serves the name. Give up that node instead
    // of rejecting the model, whose old pod is still serving.
    for &k in &order {
        let me = name(&models[k]).to_string();
        for r in models[k]["status"]["replicas"]
            .as_array_mut()
            .into_iter()
            .flatten()
        {
            let Some(node) = s(&r["next"]["ranks"][0], "/node").map(String::from) else {
                continue;
            };
            let key = (node.clone(), served[k].clone().expect("filtered valid"));
            if *claims.entry(key).or_insert_with(|| me.clone()) != me {
                mark_failed(r, std::slice::from_ref(&node));
                r["next"]["ranks"] = json!([]);
                r["next"]["state"] = json!("pending");
                r["next"]["message"] =
                    json!(format!("another model serves this name on node {node}"));
                del(&mut r["next"], &["catalogWait"]);
            }
        }
    }
    conflicted
}

pub async fn reconcile(
    ctx: &Context,
    cluster: &Value,
    nodes: &[Value],
    models: &mut [Value],
    desired: &Value,
    published_catalog: &std::collections::BTreeMap<catalog::Key, Value>,
) -> anyhow::Result<()> {
    let now = Utc::now().timestamp();
    let pods: Vec<Value> = ctx
        .list("Pod")
        .await?
        .into_iter()
        .filter(|p| label(p, mp::LABEL_MODEL).is_some())
        .collect();

    let checks: Vec<Result<ValidatedRecipe, Reject>> = models
        .iter()
        .map(|m| check(m, cluster, nodes, desired))
        .collect();

    let served: Vec<Option<String>> = checks
        .iter()
        .zip(models.iter())
        .map(|(c, m)| c.as_ref().ok().map(|r| served_name(m, r)))
        .collect();
    let conflicted = name_conflicts(models, &served);

    let mut ports: BTreeSet<u16> = pods
        .iter()
        .filter_map(|p| ann(p, mp::ANN_PEER_PORT)?.parse().ok())
        .collect();
    ports.extend(
        models
            .iter()
            .flat_map(|m| array(&m["status"]["replicas"]))
            .filter_map(|r| r["peerPort"].as_u64().map(|p| p as u16)),
    );

    let mut first_err = None;
    let mut rollout_busy = models
        .iter()
        .any(|m| updating(array(&m["status"]["replicas"])));
    for (k, model) in models.iter_mut().enumerate() {
        let generation = model
            .pointer("/metadata/generation")
            .and_then(Value::as_i64);
        // Storage is prepared only for a model that will run: a scaled-to-zero model whose claim
        // is gone must still reach `advance` to remove its pods.
        let stored: Option<Reject> = match (&checks[k], conflicted.contains(&k)) {
            (Ok(_), false)
                if model["catalogConflict"] != true && spec_u32(model, "replicas", 1) > 0 =>
            {
                crate::storage::prepare(ctx, cluster, model)
                    .await
                    .err()
                    .map(|e| ("storage_unavailable", e.to_string()))
            }
            _ => None,
        };
        let mut actions = None;
        let status = match (&checks[k], conflicted.contains(&k), &stored) {
            _ if model["catalogConflict"] == true => rejected(
                model,
                &(
                    "catalog_conflict",
                    "another object defines the same catalog entry differently".into(),
                ),
                generation,
            ),
            (Err(rej), ..) => rejected(model, rej, generation),
            (Ok(_), true, _) => rejected(
                model,
                &(
                    "name_conflict",
                    "another model serves this name on the same node".into(),
                ),
                generation,
            ),
            (Ok(_), false, Some(rej)) => rejected(model, rej, generation),
            (Ok(recipe), false, None) => {
                // Only pods this model controls are ever deleted.
                let mine: Vec<Value> = pods
                    .iter()
                    .filter(|p| label(p, mp::LABEL_MODEL) == Some(name(model)) && owned(p, model))
                    .cloned()
                    .collect();
                let p2p = catalog::p2p_enabled(cluster);
                let variant_pins = array(&model["spec"]["variants"])
                    .iter()
                    .filter_map(|v| {
                        let vname = v["name"].as_str().filter(|s| !s.is_empty())?;
                        let rep = json!({"variant": vname});
                        Some((
                            vname.to_string(),
                            catalog::variant_pins_resolved(
                                model,
                                Some(&rep),
                                p2p,
                                published_catalog,
                            ),
                        ))
                    })
                    .collect();
                let run = Run {
                    ns: &ctx.ns,
                    cluster,
                    nodes,
                    model,
                    pins: catalog::pins_resolved(
                        model,
                        recipe.pinned_repos.clone(),
                        p2p,
                        published_catalog,
                    ),
                    variant_pins,
                    now,
                    rollout_busy,
                };
                match apply_model(ctx, &run, &mine, &mut ports).await {
                    Ok((replicas, out)) => {
                        rollout_busy |= updating(&replicas);
                        actions = Some(out);
                        finished(
                            model,
                            &mp::image(model, cluster),
                            replicas,
                            spec_u32(model, "ranks", 1),
                            generation,
                        )
                    }
                    Err(e) => {
                        first_err.get_or_insert(e);
                        continue;
                    }
                }
            }
        };
        if actions.is_none() {
            for pod in withdrawn(model, &pods, array(&cluster["spec"]["_excludedNodes"])) {
                ctx.delete("Pod", pod, false).await?;
            }
        }
        // Persist the slot before deleting a pod, or a restart could roll a second service.
        if let Err(e) = ctx.status(model, status.clone()).await {
            first_err.get_or_insert(e);
            continue;
        }
        if let Some(out) = actions
            && let Err(e) = execute(ctx, model, out).await
        {
            first_err.get_or_insert(e);
        }
        model["status"] = status;
    }
    first_err.map_or(Ok(()), Err)
}

async fn apply_model(
    ctx: &Context,
    run: &Run<'_>,
    pods: &[Value],
    ports: &mut BTreeSet<u16>,
) -> anyhow::Result<(Vec<Value>, Out)> {
    ctx.apply(run.model, mp::recipe_configmap(run.model, run.ns))
        .await?;
    ctx.apply(run.model, mp::service(run.model, run.ns)).await?;
    // Migrate owned pods in place. Never send portal scrape credentials to a manual model.
    let portal = label(run.model, LABEL_OWNER) == Some(OWNER_PORTAL);
    for p in pods {
        if (label(p, LABEL_OWNER) == Some(OWNER_PORTAL)) != portal {
            ctx.patch(
                "Pod",
                name(p),
                json!({"metadata": {
                    "uid": p["metadata"]["uid"],
                    "labels": {LABEL_OWNER: portal.then_some(OWNER_PORTAL)}
                }}),
            )
            .await?;
        }
    }
    let obs = observe(ctx, run.model, pods).await;
    let mut out = advance(run, pods, &obs, ports);
    let (replicas, create) = (std::mem::take(&mut out.replicas), &mut out.create);
    // Creating a pod whose predecessor still exists would be an immutable change.
    create.retain(|p| !pods.iter().any(|e| name(e) == name(p)));
    Ok((replicas, out))
}

/// Keeps the logs of each rank in a ConfigMap. A failure here never holds up the restart.
async fn keep_logs(ctx: &Context, model: &Value, replica: u32, ranks: u32) {
    let reads = (0..ranks).map(|rank| async move {
        let pod = mp::pod_name(name(model), replica, rank);
        let log = ctx.pod_log(&pod, "tessera", RANK_LOG_LINES).await;
        log_tail(&log.unwrap_or_default(), RANK_LOG_BYTES)
    });
    let tails = futures::future::join_all(reads).await;
    if tails.iter().all(String::is_empty) {
        return;
    }
    // Every rank gets a key, so a rank without a log never shows one from an earlier failure.
    let keys = tails.into_iter().enumerate();
    let data = keys.map(|(k, tail)| (format!("rank-{k}.log"), json!(tail)));
    let data = data.collect();
    let cm = mp::rank_logs_configmap(model, &ctx.ns, replica, data);
    if let Err(e) = ctx.apply(model, cm).await {
        tracing::warn!(model = name(model), replica, error = %e, "could not keep the rank logs");
    }
}

async fn execute(ctx: &Context, model: &Value, out: Out) -> anyhow::Result<()> {
    for (replica, ranks) in &out.logs {
        keep_logs(ctx, model, *replica, *ranks).await;
    }
    for (pod, force) in out.delete {
        ctx.delete("Pod", &pod, force).await?;
    }
    for (pod, uid, record) in out.record {
        let meta = json!({"uid": uid, "annotations": {mp::ANN_RECIPE: record}});
        ctx.patch("Pod", &pod, json!({"metadata": meta})).await?;
    }
    for pod in out.create {
        ctx.apply(model, pod).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const RECIPE: &str = "name = \"demo\"\n[weights]\nhf = \"kindlingai/demo@0123456789abcdef0123456789abcdef01234567\"\n";
    const NOW: i64 = 1_800_000_000;

    fn cluster() -> Value {
        json!({"metadata":{"uid":"cluster"}, "spec": {"failoverAfterSeconds": 120, "engine": {"image": "tessera:1"},
            "nodeClasses": [{"name": "c", "gpu": {"resourceName": "nvidia.com/gpu"}}]}})
    }

    fn knode(name: &str, ip: &str, ok: bool) -> Value {
        json!({"metadata": {"name": name}, "status": {"nodeClass": "c", "address": ip,
            "conditions": [{"type": "Ready", "status": if ok {"True"} else {"False"}}]}})
    }

    fn nodes() -> Vec<Value> {
        vec![
            knode("a", "10.0.0.1", true),
            knode("b", "10.0.0.2", true),
            knode("c", "10.0.0.3", true),
        ]
    }

    fn model(spec: Value) -> Value {
        let mut m = json!({"metadata": {"name": "demo", "namespace": "ns", "labels": {}},
            "spec": {"recipe": {"toml": RECIPE}, "placement": {"nodes": [["a"]]}}, "status": {}});
        for (k, v) in spec.as_object().unwrap() {
            m["spec"][k] = v.clone();
        }
        m
    }

    fn run<'a>(m: &'a Value, c: &'a Value, ns: &'a [Value], now: i64) -> Run<'a> {
        Run {
            ns: "ns",
            cluster: c,
            nodes: ns,
            model: m,
            pins: vec![],
            variant_pins: HashMap::new(),
            now,
            rollout_busy: false,
        }
    }

    /// A pod as the operator would render it, plus the status the kubelet would report.
    #[allow(clippy::too_many_arguments)]
    fn live(
        r: &Run,
        replica: u32,
        rank: u32,
        ranks: u32,
        attempt: u32,
        peer: u16,
        phase: &str,
        ok: bool,
        age: i64,
    ) -> Value {
        let nodes_of = array(&r.model["spec"]["placement"]["nodes"][replica as usize]);
        let node = r.node(nodes_of[rank as usize].as_str().unwrap()).unwrap();
        let head = r.node(nodes_of[0].as_str().unwrap()).unwrap()["status"]["address"]
            .as_str()
            .unwrap();
        let rhash = r.recipe_id(None, None);
        let mut p = mp::pod(&r.input(
            node, None, &rhash, replica, rank, ranks, attempt, peer, head,
        ));
        p["metadata"]["creationTimestamp"] = json!(ts(r.now - age));
        p["status"] = json!({"phase": phase, "podIP": "10.1.1.1",
            "conditions": [{"type": "Ready", "status": if ok {"True"} else {"False"}}]});
        p
    }

    fn adv(r: &Run, pods: &[Value], obs: &HashMap<String, Obs>) -> Out {
        advance(r, pods, obs, &mut BTreeSet::new())
    }

    #[test]
    fn recipes_with_the_p0_serve_keys_and_draft_validate() {
        let recipe = format!(
            "{RECIPE}[serve]\nattic = true\nreads = \"direct\"\nread_threads = 4\nkv_store = \"ram:,size=8G\"\n\
             [draft.lower]\nshape = []\n[config.\"draft/config.json\"]\nfile = \"dense/exlr8-vocab.safetensors\"\n"
        );
        let m = model(json!({"recipe": {"toml": recipe}}));
        assert_eq!(validate(&m, &cluster(), &nodes(), &Value::Null).err(), None);
    }

    #[test]
    fn json_recipes_validate_alone_or_beside_toml() {
        let (c, ns) = (cluster(), nodes());
        let v = |spec: Value| validate(&model(spec), &c, &ns, &Value::Null).err();
        let json = r#"{"schema":"2.0.1","kind":"model","model":{"id":"demo"},"variants":[
            {"name":"k","weights":{"hf":"kindlingai/demo@0123456789abcdef0123456789abcdef01234567"}}]}"#;
        // A recipe needs `json` or `toml`.
        assert_eq!(v(json!({"recipe": {}})), Some("invalid_recipe"));
        assert_eq!(
            v(json!({"recipe": {"toml": "", "json": ""}})),
            Some("invalid_recipe")
        );
        // Each alone, or both, with a profile only the TOML can have.
        assert_eq!(v(json!({"recipe": {"json": json}})), None);
        assert_eq!(
            v(json!({"recipe": {"json": json}, "profile": "fast"})),
            None
        );
        assert_eq!(v(json!({"recipe": {"toml": RECIPE, "json": json}})), None);
        // A bad JSON is no excuse beside a good TOML.
        assert_eq!(
            v(json!({"recipe": {"toml": RECIPE, "json": "{\"kind\":\"model\"}"}})),
            Some("invalid_recipe")
        );
        assert_eq!(v(json!({"recipe": {"json": "{"}})), Some("invalid_recipe"));
        // JSON alone needs an engine that keeps the KV it states: known older tags are refused.
        let on = |image: &str| v(json!({"recipe": {"json": json}, "image": image}));
        assert_eq!(on("tessera:0.8.19"), Some("invalid_recipe"));
        assert_eq!(on("tessera:0.8.20"), None);
        assert_eq!(on("tessera@sha256:0123"), None);
        assert_eq!(
            v(json!({"recipe": {"toml": RECIPE, "json": json}, "image": "tessera:0.8.19"})),
            None
        );
        // Variants take the same recipes.
        let portal = |recipe: Value| {
            let mut m = model(json!({"placement": {"mode": "Auto"}, "memoryBytes": 1,
                "recipe": {"toml": RECIPE}, "image": "tessera:0.8.19",
                "variants": [{"name": "a", "memoryBytes": 1, "recipe": recipe}]}));
            m["metadata"]["labels"] = json!({LABEL_OWNER: OWNER_PORTAL, LABEL_DEPLOYMENT_ID: "d"});
            m["metadata"]["ownerReferences"] = json!([{"controller": true, "uid": "cluster"}]);
            let desired = json!({"deployments": [{"deployment_id": "d"}]});
            validate(&m, &c, &ns, &desired).err()
        };
        assert_eq!(portal(json!({"toml": RECIPE, "json": json})), None);
        assert_eq!(portal(json!({"json": json})), Some("invalid_recipe"));
        assert_eq!(portal(json!({})), Some("invalid_recipe"));
    }

    #[test]
    fn validation_reasons() {
        let (c, ns) = (cluster(), nodes());
        let v = |m: &Value, d: &Value| validate(m, &c, &ns, d).err();
        assert_eq!(v(&model(json!({})), &Value::Null), None);
        assert_eq!(
            v(
                &model(json!({"recipe": {"toml": "nope = ["}})),
                &Value::Null
            ),
            Some("invalid_recipe")
        );
        assert_eq!(
            v(&model(json!({"replicas": 2})), &Value::Null),
            Some("invalid_recipe")
        );
        let profiled = format!("{RECIPE}[profile.long.serve]\nmax_model_len = 131072\n");
        let with = |profile: Value, effort: Value| {
            model(json!({"recipe": {"toml": profiled}, "profile": profile,
                "knobs": {"defaultReasoningEffort": effort}}))
        };
        assert_eq!(v(&with(json!("long"), json!("high")), &Value::Null), None);
        assert_eq!(v(&with(json!(null), json!(null)), &Value::Null), None);
        for (profile, effort) in [
            (json!("missing"), json!(null)),
            (json!("--serve"), json!(null)),
            (json!("long"), json!("--high")),
            (json!("long"), json!("a b")),
        ] {
            assert_eq!(
                v(&with(profile, effort), &Value::Null),
                Some("invalid_recipe")
            );
        }
        // No `[profile.*]` tables: a pinned profile cannot apply.
        assert_eq!(
            v(&model(json!({"profile": "long"})), &Value::Null),
            Some("invalid_recipe")
        );
        assert_eq!(
            v(
                &model(json!({"placement": {"nodes": [["zzz"]]}})),
                &Value::Null
            ),
            Some("invalid_recipe")
        );
        assert_eq!(
            v(&model(json!({"ranks": 17, "replicas": 1})), &Value::Null),
            Some("invalid_recipe")
        );
        let ring = model(
            json!({"ranks": 5, "mentatShape": "ring", "placement": {"nodes": [["a", "b", "c", "a", "b"]]}}),
        );
        assert_eq!(v(&ring, &Value::Null), Some("invalid_recipe"));
        let auto = model(json!({"placement": {"mode": "Auto"}, "memoryBytes": 10}));
        assert_eq!(v(&auto, &Value::Null), Some("placement_requires_portal"));
        let mut portal = auto.clone();
        portal["metadata"]["labels"] = json!({LABEL_OWNER: "portal", LABEL_DEPLOYMENT_ID: "d1"});
        assert_eq!(v(&portal, &Value::Null), Some("not_in_portal"));
        assert_eq!(
            v(&portal, &json!({"deployments": [{"deployment_id": "d2"}]})),
            Some("not_in_portal")
        );
        let desired = json!({"deployments": [{"deployment_id": "d1"}]});
        assert_eq!(v(&portal, &desired), Some("not_in_portal"));
        portal["metadata"]["ownerReferences"] = json!([{"controller":true,"uid":"cluster"}]);
        assert_eq!(v(&portal, &desired), None);
        let mut no_mentat = cluster();
        no_mentat["spec"]["mentat"] = json!({"enabled": false});
        let two = model(json!({"ranks": 2, "placement": {"nodes": [["a", "b"]]}}));
        assert_eq!(
            validate(&two, &no_mentat, &ns, &Value::Null).err(),
            Some("invalid_recipe")
        );
        assert_eq!(validate(&two, &c, &ns, &Value::Null).err(), None);
    }

    fn portal_model(spec: Value) -> Value {
        let mut m = model(json!({"placement": {"mode": "Auto"}, "memoryBytes": 10}));
        m["metadata"]["labels"] = json!({LABEL_OWNER: "portal", LABEL_DEPLOYMENT_ID: "d1"});
        m["metadata"]["ownerReferences"] = json!([{"controller": true, "uid": "cluster"}]);
        for (k, v) in spec.as_object().unwrap() {
            m["spec"][k] = v.clone();
        }
        m
    }

    const LIVE: &str = "name = \"talk\"\n[weights]\nhf = \"kindlingai/llm@0123456789abcdef0123456789abcdef01234567\"\n\
        [weights.extra]\nasr = \"kindlingai/asr@1111111111111111111111111111111111111111\"\n\
        tts = \"kindlingai/tts@2222222222222222222222222222222222222222\"\n[serve]\ntask = \"live\"\n";
    const ENGINE: &str = "ghcr.io/kindlingai/tessera:0.8.0";

    #[test]
    fn live_voice_is_one_streaming_rank_with_a_budget_on_an_engine_that_has_it() {
        let (c, ns) = (cluster(), nodes());
        let desired = json!({"deployments": [{"deployment_id": "d1"}]});
        let v = |m: &Value| validate(m, &c, &ns, &desired).err();
        let live = |patch: Value| {
            let mut m = portal_model(json!({"workload": "live", "realtime": true,
                "recipe": {"toml": LIVE}, "image": ENGINE}));
            for (k, v) in patch.as_object().unwrap() {
                m["spec"][k] = v.clone();
            }
            m
        };
        assert_eq!(v(&live(json!({}))), None);
        for bad in [
            json!({"ranks": 2}),
            json!({"realtime": false}),
            json!({"guided": true}),
            json!({"image": "ghcr.io/kindlingai/tessera:0.7.7"}),
            json!({"image": "ghcr.io/kindlingai/tessera:0.8.0-rc1"}),
            json!({"image": "ghcr.io/kindlingai/tessera@sha256:0123"}),
            json!({"image": null}),
            json!({"recipe": {"toml": RECIPE}}),
            json!({"workload": "llm"}),
            json!({"workload": "transcribe"}),
        ] {
            assert_eq!(v(&live(bad.clone())), Some("invalid_recipe"), "{bad}");
        }
        assert_eq!(
            v(&live(json!({"image": format!("{ENGINE}@sha256:0123")}))),
            None
        );
        // Placement and the engine's combined memory check both need the one budget.
        let mut manual = live(json!({"placement": {"mode": "Manual", "nodes": [["a"]]}}));
        manual["spec"]["memoryBytes"] = json!(0);
        assert_eq!(v(&manual), Some("invalid_recipe"));
        // The recipe's profiles must agree on speech, or the model names the one to use.
        let split = LIVE.replace(
            "tts = \"kindlingai/tts@2222222222222222222222222222222222222222\"\n",
            "",
        ) + "[profile.voice.weights.extra]\ntts = \"kindlingai/tts@2222222222222222222222222222222222222222\"\n\
             [profile.text]\nabout = \"transcript replies only\"\n";
        assert_eq!(
            v(&live(json!({"recipe": {"toml": split}}))),
            Some("invalid_recipe")
        );
        assert_eq!(
            v(&live(
                json!({"recipe": {"toml": split}, "profile": "voice"})
            )),
            None
        );
        // Transcription keeps its own rules.
        accept_realtime_transcribe(&c, &ns, &desired);
    }

    fn accept_realtime_transcribe(c: &Value, ns: &[Value], desired: &Value) {
        let m = portal_model(json!({"workload": "transcribe", "realtime": true}));
        assert_eq!(validate(&m, c, ns, desired).err(), None);
    }

    #[test]
    fn execution_options_are_validated_before_anything_starts() {
        let (c, ns) = (cluster(), nodes());
        let desired = json!({"deployments": [{"deployment_id": "d1"}]});
        let v = |m: &Value, c: &Value| validate(m, c, &ns, &desired).err();
        let reject = |m: Value| assert_eq!(v(&m, &c), Some("invalid_recipe"), "{}", m["spec"]);
        let accept = |m: Value| assert_eq!(v(&m, &c), None, "{}", m["spec"]);

        accept(portal_model(
            json!({"guided": true, "defaultThinkingBudget": 2147483647u64}),
        ));
        reject(portal_model(json!({"defaultThinkingBudget": 0})));
        reject(portal_model(
            json!({"defaultThinkingBudget": 2147483648u64}),
        ));
        for workload in ["embed", "transcribe", "speech"] {
            reject(portal_model(json!({"workload": workload, "guided": true})));
            reject(portal_model(
                json!({"workload": workload, "defaultThinkingBudget": 8}),
            ));
        }
        reject(portal_model(json!({"realtime": true})));
        accept(portal_model(
            json!({"workload": "transcribe", "realtime": true}),
        ));
        accept(portal_model(json!({"realtime": false})));

        // Chart policy: portal models need the flag, hand-written ones never do.
        let compact = portal_model(json!({"compactMemory": true}));
        assert_eq!(v(&compact, &c), Some("invalid_recipe"));
        let mut allowed = c.clone();
        allowed["spec"]["engine"]["allowPortalCompaction"] = json!(true);
        assert_eq!(v(&compact, &allowed), None);
        accept(model(json!({"compactMemory": true})));

        // Either memory policy needs no chart flag. The API fills in Reservation, so a
        // hand-placed model without memoryBytes has it too.
        accept(portal_model(json!({"memoryPolicy": "Reservation"})));
        accept(portal_model(json!({"memoryPolicy": "Enforced"})));
        accept(model(json!({"memoryPolicy": "Reservation"})));
        reject(portal_model(json!({"memoryPolicy": "Loose"})));

        // Ring needs 2..=4 ranks for portal models; a hand-written single rank never read it.
        reject(portal_model(json!({"mentatShape": "ring"})));
        accept(model(json!({"mentatShape": "ring"})));

        // Node class: it must exist, and hand-placed nodes must belong to it.
        accept(portal_model(
            json!({"placement": {"mode": "Auto", "nodeClass": "c"}}),
        ));
        accept(portal_model(
            json!({"placement": {"mode": "Auto", "nodeClass": ""}}),
        ));
        reject(portal_model(
            json!({"placement": {"mode": "Auto", "nodeClass": "gone"}}),
        ));
        accept(model(
            json!({"placement": {"nodes": [["a"]], "nodeClass": "c"}}),
        ));
        let mut other = nodes();
        other[0]["status"]["nodeClass"] = json!("d");
        let mut classes = c.clone();
        classes["spec"]["nodeClasses"] = json!([{"name": "c"}, {"name": "d"}]);
        let pinned = model(json!({"placement": {"nodes": [["a"]], "nodeClass": "c"}}));
        assert_eq!(
            validate(&pinned, &classes, &other, &Value::Null).err(),
            Some("invalid_recipe")
        );
    }

    #[test]
    fn default_execution_keeps_running_pods_and_changes_roll_them() {
        let (c, ns) = (cluster(), nodes());
        let old = model(json!({}));
        let r = run(&old, &c, &ns, NOW);
        let pod = live(&r, 0, 0, 1, 0, 0, "Running", true, 100);
        // New fields at their defaults leave the running pod alone.
        let same = model(
            json!({"guided": false, "realtime": false, "memoryPolicy": "Reservation",
            "placement": {"nodes": [["a"]], "nodeClass": "c"}}),
        );
        let out = adv(
            &run(&same, &c, &ns, NOW),
            std::slice::from_ref(&pod),
            &HashMap::new(),
        );
        assert!(out.create.is_empty() && out.delete.is_empty());
        // Turning guided decoding on replaces it through the usual rolling restart.
        let guided = model(json!({"guided": true}));
        let out = adv(&run(&guided, &c, &ns, NOW), &[pod], &HashMap::new());
        assert_eq!(out.delete.len(), 1);
    }

    #[test]
    fn single_box_lifecycle() {
        let (c, ns, m) = (cluster(), nodes(), model(json!({})));
        let r = run(&m, &c, &ns, NOW);
        let out = adv(&r, &[], &HashMap::new());
        assert_eq!(out.create.len(), 1);
        let rep = &out.replicas[0];
        assert_eq!(
            (rep["state"].as_str(), rep["startSeq"].as_u64()),
            (Some("fetching"), Some(1))
        );
        let id = rep["ranks"][0]["instanceId"].as_str().unwrap();
        assert!(
            id.len() == 12
                && id
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        );

        let pod = live(&r, 0, 0, 1, 0, 0, "Running", true, 100);
        let out = adv(&r, std::slice::from_ref(&pod), &HashMap::new());
        assert!(out.create.is_empty() && out.delete.is_empty());
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["endpoint"], "10.1.1.1:8080");

        let mut loading = pod.clone();
        loading["status"]["conditions"][0]["status"] = json!("False");
        let obs = HashMap::from([(
            "demo-0-0".into(),
            Obs {
                health: Health::Loading(Some(Progress(5, 10)), Some("Loading weights".into())),
                card: None,
                tail: None,
            },
        )]);
        let rep = &adv(&r, &[loading], &obs).replicas[0];
        assert_eq!(rep["state"], "loading");
        assert_eq!(rep["ranks"][0]["progress"], json!({"done": 5, "total": 10}));
        assert!(rep.get("endpoint").is_none());

        // Weight downloads reported over /health surface as "fetching" with progress and step detail.
        for step in [
            "model-loader kindlingai--demo: the recipe's weights",
            "download kindlingai/demo",
        ] {
            let mut fetching = pod.clone();
            fetching["status"]["conditions"][0]["status"] = json!("False");
            let fobs = HashMap::from([(
                "demo-0-0".into(),
                Obs {
                    health: Health::Loading(Some(Progress(43, 100)), Some(step.into())),
                    card: None,
                    tail: None,
                },
            )]);
            let rep = &adv(&r, &[fetching], &fobs).replicas[0];
            assert_eq!(rep["state"], "fetching", "step={step}");
            assert_eq!(rep["ranks"][0]["state"], "fetching");
            assert_eq!(
                rep["ranks"][0]["progress"],
                json!({"done": 43, "total": 100})
            );
            assert_eq!(rep["ranks"][0]["step"], step);
            assert_eq!(rep["ranks"][0]["detail"], step);
        }
        assert_eq!(follower_state("fetching", Some(&pod)), "fetching");
    }

    #[test]
    fn crash_loop_fails_stickily_until_start_seq_changes() {
        let (c, ns, mut m) = (cluster(), nodes(), model(json!({})));
        let r = run(&m, &c, &ns, NOW);
        let mut pod = live(&r, 0, 0, 1, 0, 0, "Running", false, 900);
        pod["status"]["containerStatuses"] = json!([{"restartCount": 6,
            "lastState": {"terminated": {"finishedAt": ts(NOW - 30)}}}]);
        let out = adv(&r, std::slice::from_ref(&pod), &HashMap::new());
        let rep = out.replicas[0].clone();
        assert_eq!(
            (
                rep["state"].as_str(),
                rep["reason"].as_str(),
                rep["message"].as_str()
            ),
            (
                Some("failed"),
                Some("crashed"),
                Some("the engine keeps crashing")
            )
        );
        assert_eq!(rep["failedNodes"], json!(["a"]));
        assert_eq!(out.delete, [("demo-0-0".to_string(), false)]);

        // With a multi-line termination message and trailing blank lines, the last non-empty
        // line is kept on the sticky failure after the pod is deleted.
        pod["status"]["containerStatuses"][0]["lastState"]["terminated"]["message"] = json!(
            "starting engine\n  tesserax: recipe needs 113.79 GB but only 113.49 GB is available  \n\n  \n"
        );
        let out = adv(&r, std::slice::from_ref(&pod), &HashMap::new());
        let rep = out.replicas[0].clone();
        assert_eq!(
            rep["message"],
            "the engine keeps crashing: tesserax: recipe needs 113.79 GB but only 113.49 GB is available"
        );

        m["status"] = json!({"replicas": [rep]});
        let r = run(&m, &c, &ns, NOW + 10);
        let out = adv(&r, &[], &HashMap::new());
        assert!(out.create.is_empty());
        assert_eq!(out.replicas[0]["state"], "failed");
        assert_eq!(
            out.replicas[0]["message"],
            "the engine keeps crashing: tesserax: recipe needs 113.79 GB but only 113.49 GB is available"
        );

        m["spec"]["startSeq"] = json!(2);
        let r = run(&m, &c, &ns, NOW + 10);
        let out = adv(&r, &[], &HashMap::new());
        assert_eq!(out.create.len(), 1);
        assert_eq!(out.replicas[0]["failedNodes"], Value::Null);
        assert_eq!(out.replicas[0]["startSeq"], 2);
    }

    #[test]
    fn stray_pods_are_removed_and_forced_when_the_node_is_gone() {
        let (c, mut ns, m) = (cluster(), nodes(), model(json!({})));
        let r = run(&m, &c, &ns, NOW);
        let mut other = live(&r, 0, 0, 1, 0, 0, "Running", true, 100);
        other["metadata"]["annotations"][mp::ANN_NODE] = json!("gone");
        let extra = {
            let mut p = other.clone();
            p["metadata"]["name"] = json!("demo-3-0");
            p["metadata"]["labels"][mp::LABEL_REPLICA] = json!("3");
            p["metadata"]["annotations"][mp::ANN_NODE] = json!("b");
            p
        };
        let out = adv(&r, &[other, extra], &HashMap::new());
        assert!(out.delete.contains(&("demo-0-0".to_string(), true)));
        assert!(out.delete.contains(&("demo-3-0".to_string(), false)));
        ns[1] = knode("b", "10.0.0.2", false);
        let r = run(&m, &c, &ns, NOW);
        let mut p = live(&r, 0, 0, 1, 0, 0, "Running", true, 100);
        p["metadata"]["name"] = json!("demo-4-0");
        p["metadata"]["labels"][mp::LABEL_REPLICA] = json!("4");
        p["metadata"]["annotations"][mp::ANN_NODE] = json!("b");
        assert_eq!(
            adv(&r, &[p], &HashMap::new()).delete,
            [("demo-4-0".to_string(), true)]
        );
    }

    #[test]
    fn auto_replica_without_ranks_is_unplaced_and_keeps_placement_state() {
        let (c, ns) = (cluster(), nodes());
        let mut m = model(json!({"placement": {"mode": "Auto"}, "memoryBytes": 10}));
        m["status"] = json!({"replicas": [{"index": 0, "startSeq": 1, "state": "pending", "reason": "no_fit", "ranks": []}]});
        let out = adv(&run(&m, &c, &ns, NOW), &[], &HashMap::new());
        assert!(out.create.is_empty());
        assert_eq!(out.replicas[0]["reason"], "no_fit");
        assert_eq!(out.replicas[0]["ranks"], json!([]));
    }

    fn multi_model() -> Value {
        model(json!({"ranks": 2, "placement": {"nodes": [["a", "b"]]}}))
    }

    #[test]
    fn multi_box_restarts_as_a_unit_when_a_rank_pod_is_missing() {
        let (c, ns, mut m) = (cluster(), nodes(), multi_model());
        m["status"] =
            json!({"replicas": [{"index": 0, "startSeq": 1, "peerPort": 29500, "attempts": 0}]});
        let r = run(&m, &c, &ns, NOW);

        // Fresh start: both pods, one peer port.
        let out = advance(&r, &[], &HashMap::new(), &mut BTreeSet::new());
        assert_eq!(out.create.len(), 2);
        assert_eq!(
            out.create[0]["metadata"]["labels"][mp::LABEL_SERVING],
            "true"
        );
        assert_eq!(out.replicas[0]["peerPort"], 29500);

        // The follower vanished while the head has been up for a while.
        let head = live(&r, 0, 0, 2, 0, 29500, "Running", true, 100);
        let out = adv(&r, std::slice::from_ref(&head), &HashMap::new());
        assert_eq!(out.delete, [("demo-0-0".to_string(), false)]);
        assert!(out.create.is_empty());
        let rep = out.replicas[0].clone();
        assert_eq!(rep["attempts"], 1);
        assert_eq!(rep["retryAt"], ts(NOW + 2));
        assert_eq!(rep["state"], "pending");

        // A freshly created head with a follower not listed yet is not a loss.
        let young = live(&r, 0, 0, 2, 0, 29500, "Pending", false, 3);
        let out = adv(&r, &[young], &HashMap::new());
        assert_eq!((out.create.len(), out.delete.len()), (1, 0));

        // A follower that was already observed can disappear inside the settle window.
        m["status"]["replicas"][0]["ranks"] = json!([
            {"rank": 0, "pod": "demo-0-0"}, {"rank": 1, "pod": "demo-0-1"}
        ]);
        let r = run(&m, &c, &ns, NOW);
        let young = live(&r, 0, 0, 2, 0, 29500, "Running", true, 3);
        let out = adv(&r, &[young], &HashMap::new());
        assert_eq!(out.delete, [("demo-0-0".to_string(), false)]);
        assert!(out.create.is_empty());
        assert_eq!(out.replicas[0]["attempts"], 1);

        // After the restart: wait for retryAt, then recreate with the next attempt.
        m["status"] = json!({"replicas": [rep]});
        let early = run(&m, &c, &ns, NOW + 1);
        assert!(adv(&early, &[], &HashMap::new()).create.is_empty());
        let late = run(&m, &c, &ns, NOW + 2);
        let out = adv(&late, &[], &HashMap::new());
        assert_eq!(out.create.len(), 2);
        assert_eq!(
            out.create[0]["metadata"]["annotations"][mp::ANN_ATTEMPT],
            "1"
        );
        assert!(out.replicas[0].get("retryAt").is_none());
    }

    #[test]
    fn log_tail_keeps_the_newest_whole_lines_without_api_keys() {
        assert_eq!(log_tail("one\ntwo\nthree\n", 10), "two\nthree");
        assert_eq!(log_tail("a\nserve --api-key abc\n\nb\n", 100), "a\n\nb");
        assert_eq!(
            log_tail("serve --api-key-file /k\n", 100),
            "serve --api-key-file /k"
        );
        assert_eq!(log_tail("", 100), "");
    }

    #[test]
    fn multi_box_gives_up_after_five_attempts_and_resets_when_healthy() {
        let (c, ns, mut m) = (cluster(), nodes(), multi_model());
        // Retrying after a lost rank reports the rank that exited first.
        m["status"] =
            json!({"replicas": [{"index": 0, "startSeq": 1, "peerPort": 29500, "attempts": 1}]});
        let r = run(&m, &c, &ns, NOW);
        let exited = |rank, ago, message: &str| {
            let mut p = live(&r, 0, rank, 2, 1, 29500, "Failed", false, 100);
            p["status"]["containerStatuses"] = json!([{"name": "tessera", "state": {"terminated":
                {"exitCode": 1, "finishedAt": ts(NOW - ago), "message": message}}}]);
            p
        };
        let oom = "init ok\n  tesserax: out of memory  \n\n";
        for (head_ago, cause, want) in [
            (10, oom, ": tesserax: peer 1 is gone"),
            (5, oom, ": tesserax: out of memory"),
            (5, "", ""),
        ] {
            let head = exited(0, head_ago, "tesserax: peer 1 is gone\n");
            let out = adv(&r, &[head, exited(1, 10, cause)], &HashMap::new());
            assert_eq!(out.replicas[0]["state"], "pending");
            assert_eq!(out.replicas[0]["attempts"], 2);
            assert_eq!(
                out.replicas[0]["message"],
                format!("restarting after a lost rank{want}")
            );
        }

        m["status"] =
            json!({"replicas": [{"index": 0, "startSeq": 1, "peerPort": 29500, "attempts": 5}]});
        let r = run(&m, &c, &ns, NOW);
        let head = live(&r, 0, 0, 2, 5, 29500, "Running", true, 100);
        let mut follower = live(&r, 0, 1, 2, 5, 29500, "Failed", false, 100);
        let out = adv(&r, &[head.clone(), follower.clone()], &HashMap::new());
        let rep = &out.replicas[0];
        assert_eq!(
            (
                rep["state"].as_str(),
                rep["reason"].as_str(),
                rep["message"].as_str()
            ),
            (
                Some("failed"),
                Some("rank_exit"),
                Some("a rank kept exiting")
            )
        );
        assert_eq!(out.delete.len(), 2);
        assert_eq!(rep["failedNodes"], json!(["a", "b"]));
        // The logs of every rank are kept, including the head that was still running.
        assert_eq!(out.logs, [(0, 2)]);

        follower["status"]["containerStatuses"] = json!([{"name": "tessera",
            "state": {"terminated": {"exitCode": 1,
                "message": "line 1\ntesserax: recipe needs 113.79 GB but only 113.49 GB is available\n\n"}}}]);
        let out = adv(&r, &[head.clone(), follower.clone()], &HashMap::new());
        assert_eq!(
            out.replicas[0]["message"],
            "a rank kept exiting: tesserax: recipe needs 113.79 GB but only 113.49 GB is available"
        );

        // Healthy for 10 minutes: attempts go back to 0 without recreating the pods.
        m["status"] = json!({"replicas": [{"index": 0, "startSeq": 1, "peerPort": 29500, "attempts": 2,
            "healthySince": ts(NOW - 601)}]});
        let r = run(&m, &c, &ns, NOW);
        let pods = [
            live(&r, 0, 0, 2, 2, 29500, "Running", true, 700),
            live(&r, 0, 1, 2, 2, 29500, "Running", true, 700),
        ];
        let out = adv(&r, &pods, &HashMap::new());
        assert!(out.delete.is_empty() && out.create.is_empty() && out.logs.is_empty());
        assert_eq!(out.replicas[0]["attempts"], 0);
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["endpoint"], "10.1.1.1:29600");
    }

    #[test]
    fn multi_box_follower_health_reports_per_rank_fetch_and_progress() {
        let (c, ns, mut m) = (cluster(), nodes(), multi_model());
        m["status"] =
            json!({"replicas": [{"index": 0, "startSeq": 1, "peerPort": 29500, "attempts": 0}]});
        let r = run(&m, &c, &ns, NOW);
        let head = live(&r, 0, 0, 2, 0, 29500, "Running", false, 100);
        // Followers have no readinessProbe so Kubernetes marks them Ready as soon as they start.
        let follower = live(&r, 0, 1, 2, 0, 29500, "Running", true, 100);
        let pods = [head.clone(), follower.clone()];

        // While the head is not Ready, both head and follower pods are eligible for /health probing.
        let ready_heads = ready_head_keys(&pods);
        assert!(should_probe_pod(&m, &head, &ready_heads));
        assert!(should_probe_pod(&m, &follower, &ready_heads));

        // Rank 0 already has weights cached and waits in join ranks, while rank 1 downloads weights.
        let step = "model-loader kindlingai--demo: the recipe's weights";
        let obs = HashMap::from([
            (
                "demo-0-0".into(),
                Obs {
                    health: Health::Loading(None, Some("join ranks".into())),
                    card: None,
                    tail: None,
                },
            ),
            (
                "demo-0-1".into(),
                Obs {
                    health: Health::Loading(Some(Progress(40, 100)), Some(step.into())),
                    card: None,
                    tail: None,
                },
            ),
        ]);
        let rep = &adv(&r, &pods, &obs).replicas[0];
        assert_eq!(rep["state"], "fetching");
        assert_eq!(rep["ranks"][0]["state"], "loading");
        assert_eq!(rep["ranks"][0]["step"], "join ranks");
        assert!(rep["ranks"][0].get("progress").is_none());
        assert_eq!(rep["ranks"][1]["state"], "fetching");
        assert_eq!(
            rep["ranks"][1]["progress"],
            json!({"done": 40, "total": 100})
        );
        assert_eq!(rep["ranks"][1]["step"], step);
        assert_eq!(rep["ranks"][1]["detail"], step);

        // Follower moves to kernel compilation / loading: both ranks and replica report loading.
        let obs_loading = HashMap::from([
            (
                "demo-0-0".into(),
                Obs {
                    health: Health::Loading(None, Some("join ranks".into())),
                    card: None,
                    tail: None,
                },
            ),
            (
                "demo-0-1".into(),
                Obs {
                    health: Health::Loading(Some(Progress(2, 4)), Some("compile".into())),
                    card: None,
                    tail: None,
                },
            ),
        ]);
        let rep = &adv(&r, &pods, &obs_loading).replicas[0];
        assert_eq!(rep["state"], "loading");
        assert_eq!(rep["ranks"][1]["state"], "loading");
        assert_eq!(rep["ranks"][1]["progress"], json!({"done": 2, "total": 4}));
        assert_eq!(rep["ranks"][1]["step"], "compile");

        // Once the follower closes its HTTP server after start_mentat (Health::Down), it falls back
        // to the head's loading state with stale progress/step cleared.
        let obs_down = HashMap::from([
            (
                "demo-0-0".into(),
                Obs {
                    health: Health::Loading(Some(Progress(3, 10)), Some("load demo".into())),
                    card: None,
                    tail: None,
                },
            ),
            (
                "demo-0-1".into(),
                Obs {
                    health: Health::Down,
                    card: None,
                    tail: None,
                },
            ),
        ]);
        let rep = &adv(&r, &pods, &obs_down).replicas[0];
        assert_eq!(rep["state"], "loading");
        assert_eq!(rep["ranks"][1]["state"], "loading");
        assert!(rep["ranks"][1].get("progress").is_none());
        assert!(rep["ranks"][1].get("step").is_none());

        // Once the head becomes Ready, follower probing stops and both ranks report running.
        let ready_head = live(&r, 0, 0, 2, 0, 29500, "Running", true, 100);
        let ready_pods = [ready_head.clone(), follower.clone()];
        let ready_heads = ready_head_keys(&ready_pods);
        assert!(!should_probe_pod(&m, &follower, &ready_heads));
        let rep = &adv(&r, &ready_pods, &obs).replicas[0];
        assert_eq!(rep["state"], "running");
        assert_eq!(rep["ranks"][0]["state"], "running");
        assert_eq!(rep["ranks"][1]["state"], "running");
        assert!(rep["ranks"][1].get("progress").is_none());
        assert!(rep["ranks"][1].get("step").is_none());
    }

    #[test]
    fn multi_box_lost_node_restarts_after_failover_window() {
        let (c, mut ns, mut m) = (cluster(), nodes(), multi_model());
        ns[1] = knode("b", "10.0.0.2", false);
        m["status"] = json!({"replicas": [{"index": 0, "startSeq": 1, "peerPort": 29500,
            "ranks": [{"rank": 0, "node": "a"}, {"rank": 1, "node": "b", "nodeNotReadySince": ts(NOW - 121)}]}]});
        let r = run(&m, &c, &ns, NOW);
        let pods = [
            live(&r, 0, 0, 2, 0, 29500, "Running", true, 700),
            live(&r, 0, 1, 2, 0, 29500, "Running", true, 700),
        ];
        let out = adv(&r, &pods, &HashMap::new());
        assert_eq!(out.replicas[0]["attempts"], 1);
        assert!(out.delete.contains(&("demo-0-1".to_string(), true)));
    }

    #[test]
    fn peer_ports_are_unique_and_exhaustion_fails_the_replica() {
        let (c, ns, m) = (cluster(), nodes(), multi_model());
        let r = run(&m, &c, &ns, NOW);
        let mut used: BTreeSet<u16> = (29500..29502).collect();
        assert_eq!(
            advance(&r, &[], &HashMap::new(), &mut used).replicas[0]["peerPort"],
            29502
        );
        let mut full: BTreeSet<u16> = (29500..29600).collect();
        let rep = &advance(&r, &[], &HashMap::new(), &mut full).replicas[0];
        assert_eq!(rep["reason"], "no_free_port");
    }

    #[test]
    fn withdrawal_on_rejected_model_only_removes_the_affected_owned_replica() {
        let model = json!({"metadata":{"uid":"mine"}});
        let pod = |id, owner, replica, node| {
            json!({"metadata":{"name":id,
            "ownerReferences":[{"controller":true,"uid":owner}],
            "labels":{mp::LABEL_REPLICA:replica},"annotations":{mp::ANN_NODE:node}}})
        };
        let pods = [
            pod("head", "mine", "0", "a"),
            pod("rank", "mine", "0", "b"),
            pod("other", "mine", "1", "c"),
            pod("foreign", "theirs", "0", "b"),
        ];
        assert_eq!(withdrawn(&model, &pods, &[json!("b")]), ["head", "rank"]);
        assert!(withdrawn(&model, &pods, &[json!("d")]).is_empty());
    }

    #[test]
    fn manual_replica_stops_when_its_node_leaves_and_resumes_when_it_rejoins() {
        let (c, ns) = (cluster(), nodes());
        let mut m = model(json!({}));
        m["status"] = json!({"replicas": [{"index": 0, "startSeq": 1, "state": "running",
            "endpoint": "10.1.1.1:8080", "ranks": [{"rank": 0, "node": "a", "instanceId": "keep"}]}]});
        let pod = live(&run(&m, &c, &ns, NOW), 0, 0, 1, 0, 0, "Running", true, 100);

        // `a` is revoked: the model stays valid, the pod is force-deleted and the status says why
        let left = ns[1..].to_vec();
        assert_eq!(validate(&m, &c, &left, &Value::Null).err(), None);
        let out = adv(&run(&m, &c, &left, NOW), &[pod], &HashMap::new());
        assert_eq!(out.delete, [("demo-0-0".to_string(), true)]);
        assert!(out.create.is_empty());
        let r = &out.replicas[0];
        assert_eq!(
            (r["state"].as_str(), r["reason"].as_str()),
            (Some("pending"), Some(NOT_JOINED))
        );
        assert!(r["endpoint"].is_null());
        assert_eq!(r["ranks"][0]["instanceId"], "keep");

        // consent returns: the pod is created again
        m["status"] = json!({"replicas": [out.replicas[0].clone()]});
        let out = adv(&run(&m, &c, &ns, NOW), &[], &HashMap::new());
        assert_eq!(out.create.len(), 1);

        // a node the model never ran on is still a typo
        let typo = model(json!({"placement": {"nodes": [["zzz"]]}}));
        assert_eq!(
            validate(&typo, &c, &left, &Value::Null).err(),
            Some("invalid_recipe")
        );
        let mut moved = model(json!({"placement": {"nodes": [["zzz"]]}}));
        moved["status"] = m["status"].clone();
        assert_eq!(
            validate(&moved, &c, &left, &Value::Null).err(),
            Some("invalid_recipe")
        );
    }

    #[test]
    fn multi_box_replica_stops_every_rank_when_one_node_leaves() {
        let (c, ns, mut m) = (cluster(), nodes(), multi_model());
        m["status"] = json!({"replicas": [{"index": 0, "startSeq": 1, "peerPort": 29500, "state": "running",
            "endpoint": "10.1.1.1:29600", "ranks": [{"rank": 0, "node": "a"}, {"rank": 1, "node": "b"}]}]});
        let full = run(&m, &c, &ns, NOW);
        let pods = [
            live(&full, 0, 0, 2, 0, 29500, "Running", true, 700),
            live(&full, 0, 1, 2, 0, 29500, "Running", true, 700),
        ];
        let left = vec![ns[0].clone(), ns[2].clone()];
        let out = adv(&run(&m, &c, &left, NOW), &pods, &HashMap::new());
        let mut deleted = out.delete.clone();
        deleted.sort();
        assert_eq!(
            deleted,
            [
                ("demo-0-0".to_string(), false),
                ("demo-0-1".to_string(), true)
            ]
        );
        assert!(out.create.is_empty());
        let r = &out.replicas[0];
        assert_eq!(
            (r["state"].as_str(), r["reason"].as_str()),
            (Some("pending"), Some(NOT_JOINED))
        );
        assert!(r["endpoint"].is_null());
        assert_eq!(
            r["attempts"], 0,
            "a revoked node does not spend restart attempts"
        );
    }

    #[test]
    fn cordoned_node_takes_no_new_pods_but_keeps_its_running_ones() {
        let (c, mut ns) = (cluster(), nodes());
        let m = model(json!({}));
        let pod = live(&run(&m, &c, &ns, NOW), 0, 0, 1, 0, 0, "Running", true, 700);
        ns[0]["spec"] = json!({"schedulable": false});

        let out = adv(&run(&m, &c, &ns, NOW), &[], &HashMap::new());
        assert!(out.create.is_empty());
        assert_eq!(out.replicas[0]["reason"], CORDONED);

        let out = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&pod),
            &HashMap::new(),
        );
        assert!(out.create.is_empty() && out.delete.is_empty());
        assert_eq!(out.replicas[0]["state"], "running");

        // an edited spec waits for the uncordon instead of taking the replica down
        let edited = model(json!({"extraArgs": ["--x"]}));
        let out = adv(
            &run(&edited, &c, &ns, NOW),
            std::slice::from_ref(&pod),
            &HashMap::new(),
        );
        assert!(out.delete.is_empty());
        assert_eq!(out.replicas[0]["state"], "running");
        assert!(
            out.replicas[0]["message"]
                .as_str()
                .unwrap()
                .contains("cordoned")
        );
        ns[0]["spec"] = json!({"schedulable": true});
        let out = adv(&run(&edited, &c, &ns, NOW), &[pod], &HashMap::new());
        assert_eq!(out.delete.len(), 1);
    }

    #[test]
    fn cordoned_rank_node_holds_a_multi_box_start_but_completes_started_ranks() {
        let (c, mut ns, mut m) = (cluster(), nodes(), multi_model());
        m["status"] = json!({"replicas": [{"index": 0, "startSeq": 1, "peerPort": 29500}]});
        ns[1]["spec"] = json!({"schedulable": false});
        let out = adv(&run(&m, &c, &ns, NOW), &[], &HashMap::new());
        assert!(out.create.is_empty());
        assert_eq!(out.replicas[0]["reason"], CORDONED);

        let head = live(
            &run(&m, &c, &nodes(), NOW),
            0,
            0,
            2,
            0,
            29500,
            "Pending",
            false,
            3,
        );
        let out = adv(&run(&m, &c, &ns, NOW), &[head], &HashMap::new());
        assert_eq!(
            out.create.len(),
            1,
            "the missing rank of a started replica is still created"
        );
    }

    #[test]
    fn edited_spec_rolls_one_replica_at_a_time() {
        let (c, ns) = (cluster(), nodes());
        let m0 = model(json!({"replicas": 2, "placement": {"nodes": [["a"], ["b"]]}}));
        let old = run(&m0, &c, &ns, NOW);
        let pods = [
            live(&old, 0, 0, 1, 0, 0, "Running", true, 700),
            live(&old, 1, 0, 1, 0, 0, "Running", true, 700),
        ];
        let m1 = model(
            json!({"replicas": 2, "placement": {"nodes": [["a"], ["b"]]}, "extraArgs": ["--x"]}),
        );
        let out = adv(&run(&m1, &c, &ns, NOW), &pods, &HashMap::new());
        assert_eq!(out.delete.len(), 1);
        assert_eq!(out.delete[0].0, "demo-0-0");
        let mut busy = m1.clone();
        busy["status"] = json!({"replicas": [{"index": 1, "startSeq": 1, "state": "loading"}]});
        assert!(
            adv(&run(&busy, &c, &ns, NOW), &pods, &HashMap::new())
                .delete
                .iter()
                .all(|(p, _)| p != "demo-0-0")
        );
    }

    #[test]
    fn shared_update_waits_for_the_first_model_to_serve_again() {
        let (c, ns) = (cluster(), nodes());
        let mut next = c.clone();
        next["spec"]["imagePullSecrets"] = json!([{"name":"registry"}]);
        let mut a = model(json!({}));
        let mut b = a.clone();
        b["metadata"]["name"] = json!("second");
        let pod = |m: &Value, cluster: &Value, ready| {
            live(
                &run(m, cluster, &ns, NOW),
                0,
                0,
                1,
                0,
                0,
                "Running",
                ready,
                700,
            )
        };
        let old_b = [pod(&b, &c, true)];
        let roll_b = |busy| {
            let mut r = run(&b, &next, &ns, NOW);
            r.rollout_busy = busy;
            adv(&r, &old_b, &HashMap::new()).delete
        };
        for pods in [vec![pod(&a, &c, true)], vec![], vec![pod(&a, &next, false)]] {
            let mut r = run(&a, &next, &ns, NOW);
            r.rollout_busy = updating(array(&a["status"]["replicas"]));
            let out = adv(&r, &pods, &HashMap::new());
            assert!(updating(&out.replicas));
            assert!(roll_b(updating(&out.replicas)).is_empty());
            a["status"]["replicas"] = Value::Array(out.replicas);
        }
        let mut r = run(&a, &next, &ns, NOW);
        r.rollout_busy = true;
        let out = adv(&r, &[pod(&a, &next, true)], &HashMap::new());
        assert_eq!(roll_b(updating(&out.replicas)).len(), 1);
    }

    fn pin(repo: &str) -> Pin {
        Pin {
            repo: repo.into(),
            revision: "a".repeat(40),
            hash: format!("hash-{repo}"),
        }
    }

    /// Node `name` reports a fresh catalog that lists `pins` (by hash).
    fn report(ns: &mut [Value], name: &str, pins: &[&str]) {
        let k = ns.iter_mut().find(|k| super::name(k) == name).unwrap();
        k["status"]["catalog"] = json!({"observedAt": ts(NOW - 5), "pins": pins});
    }

    fn gated<'a>(m: &'a Value, c: &'a Value, ns: &'a [Value]) -> Run<'a> {
        Run {
            pins: vec![pin("org/w")],
            ..run(m, c, ns, NOW)
        }
    }

    #[test]
    fn gaps_name_the_node_repo_phase_and_reason() {
        let (c, mut ns, m) = (cluster(), nodes(), model(json!({})));
        let reasons = |ns: &[Value]| -> Vec<(String, String, String)> {
            gated(&m, &c, ns)
                .gaps(&["a".into()])
                .iter()
                .map(|g| {
                    let f = |k: &str| g[k].as_str().unwrap_or_default().to_string();
                    (f("phase"), f("reason"), f("repo"))
                })
                .collect()
        };
        let one = |p: &str, r: &str, repo: &str| vec![(p.into(), r.into(), repo.into())];
        // An agent that never reported (older than the operator).
        assert_eq!(reasons(&ns), one("agent", "report_missing", ""));
        // The loader lacks the pin.
        report(&mut ns, "a", &[]);
        assert_eq!(reasons(&ns), one("catalog", "catalog_missing", "org/w"));
        let gaps = gated(&m, &c, &ns).gaps(&["a".into()]);
        let g = &gaps[0];
        assert!(
            g["message"]
                .as_str()
                .unwrap()
                .contains("org/w@aaaaaaaaaaaa")
        );
        assert_eq!(g["node"], "a");
        // The agent cannot reach the loader.
        ns[0]["status"]["catalog"] =
            json!({"observedAt": ts(NOW - 5), "error": "loader_unreachable"});
        assert_eq!(reasons(&ns), one("loader", "loader_unreachable", ""));
        // A report that stopped updating is not trusted.
        ns[0]["status"]["catalog"] = json!({"observedAt": ts(NOW - 91), "pins": ["hash-org/w"]});
        assert_eq!(reasons(&ns), one("agent", "report_stale", ""));
        report(&mut ns, "a", &["hash-org/w", "other"]);
        assert!(reasons(&ns).is_empty());
        // No pins, nothing to wait for.
        assert!(run(&m, &c, &nodes(), NOW).gaps(&["a".into()]).is_empty());
    }

    #[test]
    fn single_box_starts_only_after_its_loader_lists_the_pins() {
        let (c, mut ns, m) = (cluster(), nodes(), model(json!({})));
        report(&mut ns, "a", &[]);
        let out = adv(&gated(&m, &c, &ns), &[], &HashMap::new());
        assert!(out.create.is_empty() && out.delete.is_empty());
        let rep = &out.replicas[0];
        assert_eq!(
            (rep["state"].as_str(), rep["reason"].as_str()),
            (Some("pending"), Some(WAITING))
        );
        assert_eq!(rep["catalogWait"][0]["repo"], "org/w");
        assert!(rep["message"].as_str().unwrap().contains("node a"));
        report(&mut ns, "a", &["hash-org/w"]);
        let out = adv(&gated(&m, &c, &ns), &[], &HashMap::new());
        assert_eq!(out.create.len(), 1);
        assert!(out.replicas[0].get("catalogWait").is_none());
        assert_eq!(out.replicas[0]["state"], "fetching");
    }

    #[test]
    fn healthy_replica_keeps_running_while_its_update_waits_for_the_catalog() {
        let (c, mut ns) = (cluster(), nodes());
        let m0 = model(json!({}));
        let pod = live(&run(&m0, &c, &ns, NOW), 0, 0, 1, 0, 0, "Running", true, 700);
        let m1 = model(json!({"extraArgs": ["--x"]}));
        report(&mut ns, "a", &[]);
        let out = adv(
            &gated(&m1, &c, &ns),
            std::slice::from_ref(&pod),
            &HashMap::new(),
        );
        assert!(out.delete.is_empty() && out.create.is_empty());
        let rep = &out.replicas[0];
        assert_eq!(rep["state"], "running");
        assert!(rep["message"].as_str().unwrap().starts_with("update held"));
        assert_eq!(rep["catalogWait"][0]["reason"], "catalog_missing");
        // The same pod is left alone when the spec did not change, whatever the catalog says.
        let out = adv(
            &gated(&m0, &c, &ns),
            std::slice::from_ref(&pod),
            &HashMap::new(),
        );
        assert!(out.delete.is_empty() && out.replicas[0].get("message").is_none());
        // Once listed, the update rolls.
        report(&mut ns, "a", &["hash-org/w"]);
        let out = adv(&gated(&m1, &c, &ns), &[pod], &HashMap::new());
        assert_eq!(out.delete.len(), 1);
    }

    #[test]
    fn multi_box_creates_no_rank_until_every_loader_lists_the_pins() {
        let (c, mut ns, mut m) = (cluster(), nodes(), multi_model());
        m["status"] = json!({"replicas": [{"index": 0, "startSeq": 1, "peerPort": 29500,
            "attempts": 2, "retryAt": ts(NOW - 1)}]});
        report(&mut ns, "a", &["hash-org/w"]);
        report(&mut ns, "b", &[]);
        let out = adv(&gated(&m, &c, &ns), &[], &HashMap::new());
        assert!(out.create.is_empty() && out.delete.is_empty());
        let rep = &out.replicas[0];
        assert_eq!(rep["reason"], WAITING);
        // Waiting costs no restart attempt and names only the loader that lags.
        assert_eq!(rep["attempts"], 2);
        assert_eq!(rep["catalogWait"].as_array().unwrap().len(), 1);
        assert_eq!(rep["catalogWait"][0]["node"], "b");
        report(&mut ns, "b", &["hash-org/w"]);
        let out = adv(&gated(&m, &c, &ns), &[], &HashMap::new());
        assert_eq!(out.create.len(), 2);
        assert_eq!(out.replicas[0]["attempts"], 2);
    }

    #[test]
    fn multi_box_completes_ranks_it_already_started() {
        let (c, mut ns, mut m) = (cluster(), nodes(), multi_model());
        m["status"] = json!({"replicas": [{"index": 0, "startSeq": 1, "peerPort": 29500}]});
        report(&mut ns, "a", &["hash-org/w"]);
        report(&mut ns, "b", &[]);
        let r = gated(&m, &c, &ns);
        let head = live(&r, 0, 0, 2, 0, 29500, "Pending", false, 3);
        let out = adv(&r, &[head], &HashMap::new());
        assert_eq!((out.create.len(), out.delete.len()), (1, 0));
        assert_eq!(out.create[0]["metadata"]["name"], "demo-0-1");
        assert!(out.replicas[0].get("catalogWait").is_none());
    }

    #[test]
    fn catalog_ready_condition_reports_what_the_replicas_wait_for() {
        let m = model(json!({}));
        let wait =
            json!([{"node": "a", "reason": "catalog_missing", "message": "node a: lagging"}]);
        let st = finished(
            &m,
            "tessera:1",
            vec![json!({"state": "pending", "reason": WAITING, "catalogWait": wait, "ranks": []})],
            1,
            None,
        );
        let cond = |st: &Value, ty: &str| {
            array(&st["conditions"])
                .iter()
                .find(|c| c["type"] == ty)
                .cloned()
                .unwrap()
        };
        let c = cond(&st, "CatalogReady");
        assert_eq!(
            (c["status"].as_str(), c["reason"].as_str()),
            (Some("False"), Some("catalog_missing"))
        );
        assert!(c["message"].as_str().unwrap().contains("node a: lagging"));
        assert_eq!(cond(&st, "Ready")["reason"], WAITING);
        let st = finished(
            &m,
            "tessera:1",
            vec![json!({"state": "running", "ranks": []})],
            1,
            None,
        );
        assert_eq!(cond(&st, "CatalogReady")["status"], "True");
        // Rewriting the status does not duplicate the condition.
        let mut again = m.clone();
        again["status"] = st;
        let st = finished(&again, "tessera:1", vec![], 1, None);
        assert_eq!(
            array(&st["conditions"])
                .iter()
                .filter(|c| c["type"] == "CatalogReady")
                .count(),
            1
        );
    }

    #[test]
    fn detect_workload_with_weights_file_validates_cleanly() {
        let recipe = "name = \"yolo26m\"\n[weights]\nhf = \"Ultralytics/YOLO26@070ac3c51435984d992ba92eb3f234daf4e4500d\"\nfile = \"yolo26m.pt\"\n[serve]\ntask = \"detect\"\nserved_model_name = \"yolo26m\"\nimage_size = 640\n";
        let m = json!({
            "metadata": {"name": "yolo26m"},
            "spec": {
                "recipe": {"toml": recipe},
                "workload": "detect",
                "placement": {"mode": "Manual", "nodes": [["a"]]}
            }
        });
        let validated = validate(&m, &cluster(), &nodes(), &Value::Null)
            .expect("detect workload with weights.file must validate");
        assert_eq!(validated.repos, vec!["Ultralytics/YOLO26"]);
        assert_eq!(validated.served_model_name.as_deref(), Some("yolo26m"));
    }

    #[test]
    fn decide_workload_validates_and_pod_detail_surfaces_container_phases() {
        let recipe = "name = \"clef-2\"\n[weights]\nhf = \"kindlingai/clef-2@070ac3c51435984d992ba92eb3f234daf4e4500d\"\n[serve]\ntask = \"decide\"\n";
        let m = json!({
            "metadata": {"name": "clef-2"},
            "spec": {
                "recipe": {"toml": recipe},
                "workload": "decide",
                "placement": {"mode": "Manual", "nodes": [["a"]]}
            }
        });
        validate(&m, &cluster(), &nodes(), &Value::Null).expect("decide workload must validate");

        // Future workloads pass through without operator changes; invalid identifiers are rejected.
        let mut future = m.clone();
        future["spec"]["workload"] = json!("rerank");
        future["spec"]["recipe"]["toml"] = json!(
            "name = \"reranker\"\n[weights]\nhf = \"kindlingai/reranker@070ac3c51435984d992ba92eb3f234daf4e4500d\"\n[serve]\ntask = \"rerank\"\n"
        );
        validate(&future, &cluster(), &nodes(), &Value::Null)
            .expect("arbitrary valid lowercase workload must validate");
        future["spec"]["workload"] = json!("Bad Workload");
        assert_eq!(
            validate(&future, &cluster(), &nodes(), &Value::Null).unwrap_err(),
            "invalid_recipe"
        );

        let wait_init = json!({
            "status": {
                "phase": "Pending",
                "initContainerStatuses": [{"name": "wait-model", "state": {"running": {}}}]
            }
        });
        assert_eq!(
            pod_detail(&wait_init, "fetching", None, None).as_deref(),
            Some("Waiting for model weights (model-loader)")
        );

        let mut crash = json!({
            "status": {
                "phase": "Running",
                "containerStatuses": [{
                    "restartCount": 2,
                    "state": {"waiting": {"reason": "CrashLoopBackOff"}},
                    "lastState": {"terminated": {"reason": "OOMKilled", "exitCode": 137}}
                }]
            }
        });
        assert_eq!(
            pod_detail(&crash, "fetching", None, None).as_deref(),
            Some("CrashLoopBackOff (restart 2/6: OOMKilled, exit 137)")
        );
        crash["status"]["containerStatuses"][0]["lastState"]["terminated"]["message"] =
            json!("   \n\n  ");
        assert_eq!(
            pod_detail(&crash, "fetching", None, None).as_deref(),
            Some("CrashLoopBackOff (restart 2/6: OOMKilled, exit 137)")
        );
        crash["status"]["containerStatuses"][0]["lastState"]["terminated"] = json!({
            "reason": "Error",
            "exitCode": 1,
            "message": "loading recipe\n  tesserax: recipe needs 113.79 GB but only 113.49 GB is available  \n\n"
        });
        assert_eq!(
            pod_detail(&crash, "fetching", None, None).as_deref(),
            Some(
                "CrashLoopBackOff (restart 2/6: exit 1): tesserax: recipe needs 113.79 GB but only 113.49 GB is available"
            )
        );

        let mut terminated = json!({
            "status": {
                "phase": "Failed",
                "containerStatuses": [{
                    "name": "tessera",
                    "state": {"terminated": {"reason": "Error", "exitCode": 1}}
                }]
            }
        });
        assert_eq!(
            pod_detail(&terminated, "failed", None, None).as_deref(),
            Some("Container terminated (Error, exit 1)")
        );
        terminated["status"]["containerStatuses"][0]["state"]["terminated"]["message"] =
            json!("first line\n  tesserax: bad recipe  \n  \n");
        assert_eq!(
            pod_detail(&terminated, "failed", None, None).as_deref(),
            Some("Container terminated (Error, exit 1): tesserax: bad recipe")
        );
        terminated["status"]["containerStatuses"][0]["state"]["terminated"]["message"] =
            json!("x".repeat(300));
        let truncated = pod_detail(&terminated, "failed", None, None).unwrap();
        assert_eq!(truncated.chars().count(), 200);
        assert!(truncated.ends_with("..."));
        // Only the engine's latest exit counts, not an earlier one or a sidecar's.
        let ended = |message: &str| json!({"terminated": {"exitCode": 1, "message": message}});
        let engine = json!({"name": "tessera", "state": {"terminated": {"exitCode": 137}},
            "lastState": ended("tesserax: bad recipe")});
        let sidecar = json!({"name": "proxy", "state": ended("proxy: bye")});
        terminated["status"]["containerStatuses"] = json!([sidecar, engine]);
        assert_eq!(termination_line(&terminated), None);
        for (line, want) in [
            ("bad flag: --api-key abc", None),
            (
                "cannot read --api-key-file /key/api-key",
                Some("cannot read --api-key-file /key/api-key"),
            ),
        ] {
            terminated["status"]["containerStatuses"][1]["state"] = ended(line);
            assert_eq!(termination_line(&terminated), want);
        }

        let running_no_health = json!({
            "status": {
                "phase": "Running",
                "containerStatuses": [{"restartCount": 0, "state": {"running": {}}}]
            }
        });
        assert_eq!(
            pod_detail(
                &running_no_health,
                "fetching",
                None,
                Some("model-loader kindlingai--clef-2-exlr8: the recipe's weights")
            )
            .as_deref(),
            Some("model-loader kindlingai--clef-2-exlr8: the recipe's weights")
        );

        let health_body = json!({
            "progress": [
                {"name": "weights", "label": "Loading weights", "unit": "bytes", "done": 4, "total": 10, "parent": null}
            ]
        });
        let (pr, step) = parse_progress(&health_body);
        assert_eq!(pr.map(|Progress(a, b)| (a, b)), Some((4, 10)));
        assert_eq!(step.as_deref(), Some("Loading weights"));

        // Active kernel compilation surfaces its step and item progress even behind `load <model>`.
        let nested_compile = json!({
            "progress": [
                {"id": 11, "parent": null, "name": "load glm-5.3-flash", "unit": "items", "done": 0, "total": null},
                {"id": 12, "parent": 11, "name": "join ranks", "unit": "items", "done": 0, "total": null},
                {"id": 13, "parent": 12, "name": "compiling kernels", "unit": "items", "done": 14, "total": 71}
            ]
        });
        let (pr, step) = parse_progress(&nested_compile);
        assert_eq!(pr.map(|Progress(a, b)| (a, b)), Some((14, 71)));
        assert_eq!(step.as_deref(), Some("compiling kernels"));

        let root_compile = json!({
            "progress": [
                {"id": 11, "parent": null, "name": "load glm-5.3-flash", "unit": "items", "done": 0, "total": null},
                {"id": 15, "parent": null, "name": "compiling kernels (14 ready, arx 2 s)", "unit": "items", "done": 14, "total": 71}
            ]
        });
        let (pr, step) = parse_progress(&root_compile);
        assert_eq!(pr.map(|Progress(a, b)| (a, b)), Some((14, 71)));
        assert_eq!(
            step.as_deref(),
            Some("compiling kernels (14 ready, arx 2 s)")
        );

        // An indeterminate `compile` step surfaces its label with no progress bar.
        let indet_compile = json!({
            "progress": [
                {"id": 11, "parent": null, "name": "load demo", "unit": "items", "done": 0, "total": null},
                {"id": 12, "parent": 11, "name": "compile", "unit": "items", "done": 0, "total": null}
            ]
        });
        let (pr, step) = parse_progress(&indet_compile);
        assert!(pr.is_none());
        assert_eq!(step.as_deref(), Some("compile"));

        // A weight download is never masked by a compile step.
        let fetch_wins = json!({
            "progress": [
                {"id": 1, "parent": null, "name": "model-loader kindlingai--demo: the recipe's weights", "unit": "bytes", "done": 50, "total": 100},
                {"id": 2, "parent": null, "name": "compile", "unit": "items", "done": 0, "total": null}
            ]
        });
        let (pr, step) = parse_progress(&fetch_wins);
        assert_eq!(pr.map(|Progress(a, b)| (a, b)), Some((50, 100)));
        assert_eq!(
            step.as_deref(),
            Some("model-loader kindlingai--demo: the recipe's weights")
        );
    }

    #[test]
    fn operator_manages_sticky_sessions_for_horizontally_scaled_cache_sensitive_models() {
        let m_single = json!({"spec": {"workload": "llm", "replicas": 1}, "status": {}});
        assert!(!sticky_sessions_enabled(&m_single));
        let st_single = finished(&m_single, "", vec![], 1, Some(1));
        assert!(st_single.get("stickySessions").is_none());

        let m_scaled = json!({"spec": {"workload": "llm", "replicas": 2}, "status": {}});
        assert!(sticky_sessions_enabled(&m_scaled));
        let st_scaled = finished(&m_scaled, "", vec![], 1, Some(2));
        assert_eq!(st_scaled["stickySessions"], json!(true));

        // Scaling back down to 1 clears stickySessions from status.
        let m_down = json!({"spec": {"workload": "llm", "replicas": 1}, "status": st_scaled});
        let st_down = finished(&m_down, "", vec![], 1, Some(3));
        assert!(st_down.get("stickySessions").is_none());

        // Live models also serve multi-turn LLM chat and get sticky sessions when scaled.
        let m_live = json!({"spec": {"workload": "live", "replicas": 2}, "status": {}});
        assert!(sticky_sessions_enabled(&m_live));

        // Non-LLM workloads (embed, speech, detect, transcribe) stay unpinned even with replicas > 1.
        for workload in ["embed", "speech", "detect", "transcribe", "image"] {
            let m = json!({"spec": {"workload": workload, "replicas": 3}, "status": {}});
            assert!(
                !sticky_sessions_enabled(&m),
                "{workload} should not be sticky"
            );
            assert!(
                finished(&m, "", vec![], 1, Some(1))
                    .get("stickySessions")
                    .is_none()
            );
        }
    }

    #[test]
    fn maintenance_window_holds_stale_restarts_until_open_and_allows_updating_and_start_seq() {
        let next_start = "2026-06-20T02:00:00Z";
        let (mut closed, mut open, ns) = (cluster(), cluster(), nodes());
        closed["spec"]["_maintenance"] = json!({"open": false, "nextStart": next_start});
        open["spec"]["_maintenance"] = json!({"open": true, "nextStart": next_start});

        // Single-box: stale hash is held outside the window with the expected message.
        let m0 = model(json!({}));
        let pod = live(
            &run(&m0, &closed, &ns, NOW),
            0,
            0,
            1,
            0,
            0,
            "Running",
            true,
            700,
        );
        let m1 = model(json!({"extraArgs": ["--x"]}));
        let out = adv(
            &run(&m1, &closed, &ns, NOW),
            std::slice::from_ref(&pod),
            &HashMap::new(),
        );
        assert!(out.delete.is_empty() && out.create.is_empty());
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(
            out.replicas[0]["message"],
            format!("update held until the maintenance window opens ({next_start})")
        );
        assert!(out.replicas[0].get("updating").is_none());

        // Inside the window, the stale replica rolls.
        let out = adv(
            &run(&m1, &open, &ns, NOW),
            std::slice::from_ref(&pod),
            &HashMap::new(),
        );
        assert_eq!(out.delete.len(), 1);
        assert_eq!(out.replicas[0]["updating"], true);

        // Once updating, closing the window still lets the replica finish its roll (create replacement).
        let mut updating_m = m1.clone();
        updating_m["status"]["replicas"] = Value::Array(out.replicas);
        let out = adv(&run(&updating_m, &closed, &ns, NOW), &[], &HashMap::new());
        assert_eq!(out.create.len(), 1);
        assert_eq!(out.replicas[0]["updating"], true);
        // Even if the old pod was not deleted yet when the window closed, an updating replica finishes.
        let out = adv(
            &run(&updating_m, &closed, &ns, NOW),
            std::slice::from_ref(&pod),
            &HashMap::new(),
        );
        assert_eq!(out.delete.len(), 1);

        // A startSeq restart is never held outside the window.
        let mut restarted = m1.clone();
        restarted["spec"]["startSeq"] = json!(2);
        let out = adv(&run(&restarted, &closed, &ns, NOW), &[pod], &HashMap::new());
        assert_eq!(out.delete.len(), 1);

        // Multi-box: stale hash is held outside the window, rolls inside, and startSeq is never held.
        let mut mm0 = multi_model();
        mm0["status"] = json!({"replicas": [{"index": 0, "startSeq": 1, "peerPort": 29500}]});
        let r0 = run(&mm0, &closed, &ns, NOW);
        let mpods = [
            live(&r0, 0, 0, 2, 0, 29500, "Running", true, 700),
            live(&r0, 0, 1, 2, 0, 29500, "Running", true, 700),
        ];
        let mut mm1 = mm0.clone();
        mm1["spec"]["extraArgs"] = json!(["--x"]);
        let out = adv(&run(&mm1, &closed, &ns, NOW), &mpods, &HashMap::new());
        assert!(out.delete.is_empty());
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(
            out.replicas[0]["message"],
            format!("update held until the maintenance window opens ({next_start})")
        );

        let out = adv(&run(&mm1, &open, &ns, NOW), &mpods, &HashMap::new());
        assert_eq!(out.delete.len(), 2);

        let mut mm_seq = mm1.clone();
        mm_seq["spec"]["startSeq"] = json!(2);
        let out = adv(&run(&mm_seq, &closed, &ns, NOW), &mpods, &HashMap::new());
        assert_eq!(out.delete.len(), 2);
    }

    fn ha_auto_model(spec: Value) -> Value {
        let mut m = portal_model(json!({
            "memoryBytes": 40u64 << 30,
            "rollout": {"highAvailability": true},
        }));
        for (k, v) in spec.as_object().unwrap() {
            m["spec"][k] = v.clone();
        }
        m
    }

    fn auto_knode(name: &str, ip: &str, free_gib: u64) -> Value {
        const GIB: u64 = 1 << 30;
        json!({
            "metadata": {"name": name},
            "spec": {"schedulable": true},
            "status": {
                "nodeClass": "c",
                "address": ip,
                "inventory": {"deviceMemoryBytes": 128 * GIB, "sharesHostMemory": false,
                              "backend": "cuda", "device": "NVIDIA GB10", "deviceArch": "sm_121"},
                "live": {"deviceFreeBytes": free_gib * GIB, "hostAvailableBytes": 1000 * GIB},
                "conditions": [{"type": "Ready", "status": "True",
                                "lastTransitionTime": ts(NOW - 10_000)}],
            }
        })
    }

    fn live_named(
        r: &Run,
        node_name: &str,
        replica: u32,
        pod_name: Option<&str>,
        ip: &str,
        phase: &str,
        ok: bool,
    ) -> Value {
        let node = r.node(node_name).unwrap();
        let rhash = r.recipe_id(None, None);
        let mut p = mp::pod_named(
            &r.input(node, None, &rhash, replica, 0, 1, 0, 0, ""),
            pod_name,
        );
        p["metadata"]["creationTimestamp"] = json!(ts(r.now - 100));
        p["status"] = json!({"phase": phase, "podIP": ip,
            "conditions": [{"type": "Ready", "status": if ok {"True"} else {"False"}}]});
        p
    }

    #[test]
    fn ha_stale_update_opens_places_starts_swaps_and_retires_across_passes() {
        let mut c = cluster();
        c["spec"]["nodeClasses"][0]["gpu"] = json!({"access": "Runtime"});
        c["spec"]["nodeClasses"][0]["headroomBytes"] = json!(0);
        let mut ns = vec![
            auto_knode("a", "10.0.0.1", 80),
            auto_knode("b", "10.0.0.2", 80),
        ];
        let mut m = ha_auto_model(json!({}));
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "keepid123456",
                       "state": "running", "residentBytes": 30000, "loadSeconds": 11.5}]
        }]});
        let old_pod = live_named(
            &run(&m, &c, &ns, NOW),
            "a",
            0,
            None,
            "10.1.1.1",
            "Running",
            true,
        );

        // Spec changes -> stale hash.
        m["spec"]["extraArgs"] = json!(["--x"]);

        // Pass 1: eligible running replica opens `next`, deletes nothing, keeps serving old pod.
        let out = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert!(out.delete.is_empty() && out.create.is_empty());
        let rep = &out.replicas[0];
        assert_eq!(rep["state"], "running");
        assert_eq!(rep["endpoint"], "10.1.1.1:8080");
        assert_eq!(rep["updating"], true);
        assert_eq!(rep["next"]["reason"], "update");
        assert_eq!(rep["next"]["startSeq"], 1);
        assert_eq!(rep["next"]["state"], "pending");
        assert_eq!(rep["next"]["ranks"], json!([]));
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Pass 2: placement picks node a (prefers current node), then advance creates demo-0-0-b.
        let mut ms = vec![m.clone()];
        crate::placement::place(&c, &mut ns, &mut ms, &[], &[], NOW + 5);
        m = ms.pop().unwrap();
        assert_eq!(m["status"]["replicas"][0]["next"]["ranks"][0]["node"], "a");
        assert_eq!(
            m["status"]["replicas"][0]["next"]["ranks"][0]["pod"],
            "demo-0-0-b"
        );
        let out = adv(
            &run(&m, &c, &ns, NOW + 5),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert!(out.delete.is_empty());
        assert_eq!(out.create.len(), 1);
        assert_eq!(out.create[0]["metadata"]["name"], "demo-0-0-b");
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["endpoint"], "10.1.1.1:8080");
        assert_eq!(out.replicas[0]["updating"], true);
        assert_eq!(out.replicas[0]["next"]["state"], "fetching");
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Pass 3: successor pod is loading -> tracked in `next`, old pod still serves.
        let succ_loading = live_named(
            &run(&m, &c, &ns, NOW + 10),
            "a",
            0,
            Some("demo-0-0-b"),
            "10.1.1.2",
            "Running",
            false,
        );
        let obs = HashMap::from([(
            "demo-0-0-b".into(),
            Obs {
                health: Health::Loading(Some(Progress(4, 10)), Some("Loading weights".into())),
                card: None,
                tail: None,
            },
        )]);
        let out = adv(
            &run(&m, &c, &ns, NOW + 10),
            &[old_pod.clone(), succ_loading],
            &obs,
        );
        assert!(out.delete.is_empty() && out.create.is_empty());
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["endpoint"], "10.1.1.1:8080");
        assert_eq!(out.replicas[0]["next"]["state"], "loading");
        assert_eq!(
            out.replicas[0]["next"]["ranks"][0]["progress"],
            json!({"done": 4, "total": 10})
        );
        assert_eq!(
            out.replicas[0]["next"]["ranks"][0]["step"],
            "Loading weights"
        );
        assert_eq!(out.replicas[0]["updating"], true);
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Pass 4: successor is Ready -> swap keeps instanceId, moves endpoint, clears metrics,
        // drops next and updating, and deletes NOTHING yet.
        let succ_ready = live_named(
            &run(&m, &c, &ns, NOW + 20),
            "a",
            0,
            Some("demo-0-0-b"),
            "10.1.1.2",
            "Running",
            true,
        );
        let out = adv(
            &run(&m, &c, &ns, NOW + 20),
            &[old_pod.clone(), succ_ready.clone()],
            &HashMap::new(),
        );
        assert!(out.delete.is_empty() && out.create.is_empty());
        let rep = &out.replicas[0];
        assert_eq!(rep["state"], "running");
        assert_eq!(rep["endpoint"], "10.1.1.2:8080");
        assert_eq!(rep["placedAt"], ts(NOW + 20));
        assert_eq!(rep["ranks"][0]["node"], "a");
        assert_eq!(rep["ranks"][0]["pod"], "demo-0-0-b");
        assert_eq!(rep["ranks"][0]["instanceId"], "keepid123456");
        assert!(rep["ranks"][0].get("residentBytes").is_none());
        assert!(rep["ranks"][0].get("loadSeconds").is_none());
        assert!(rep.get("next").is_none());
        assert!(rep.get("updating").is_none());
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Pass 5: old pod is deleted on the following pass; new `-b` pod is NOT seen as stale.
        let out = adv(
            &run(&m, &c, &ns, NOW + 25),
            &[old_pod, succ_ready],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-0-0".to_string(), false)]);
        assert!(out.create.is_empty());
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["endpoint"], "10.1.1.2:8080");
        assert_eq!(out.replicas[0]["ranks"][0]["pod"], "demo-0-0-b");
        assert!(out.replicas[0].get("next").is_none());
    }

    #[test]
    fn ha_crashed_successor_marks_failed_node_while_old_pod_keeps_serving() {
        let mut c = cluster();
        c["spec"]["nodeClasses"][0]["gpu"] = json!({"access": "Runtime"});
        c["spec"]["nodeClasses"][0]["headroomBytes"] = json!(0);
        let mut ns = vec![
            auto_knode("a", "10.0.0.1", 80),
            auto_knode("b", "10.0.0.2", 80),
        ];
        let mut m = ha_auto_model(json!({}));
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "id0"}],
            "next": {"reason": "update", "startSeq": 1, "state": "fetching",
                     "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0-b"}]}
        }]});
        let old_pod = live_named(
            &run(&m, &c, &ns, NOW),
            "a",
            0,
            None,
            "10.1.1.1",
            "Running",
            true,
        );
        m["spec"]["extraArgs"] = json!(["--bad"]);
        let mut crashed_succ = live_named(
            &run(&m, &c, &ns, NOW),
            "a",
            0,
            Some("demo-0-0-b"),
            "10.1.1.2",
            "Running",
            false,
        );
        crashed_succ["status"]["containerStatuses"] = json!([{"restartCount": 6,
            "lastState": {"terminated": {"finishedAt": ts(NOW - 30)}}}]);

        // Without a termination message, the successor crash message stays unchanged.
        let out_plain = adv(
            &run(&m, &c, &ns, NOW),
            &[old_pod.clone(), crashed_succ.clone()],
            &HashMap::new(),
        );
        assert_eq!(
            out_plain.replicas[0]["next"]["message"],
            "the successor engine keeps crashing"
        );

        // Failed phase on successor also appends the termination line when present.
        let mut failed_succ = crashed_succ.clone();
        failed_succ["status"]["phase"] = json!("Failed");
        failed_succ["status"]["containerStatuses"] = json!([{
            "name": "tessera",
            "state": {"terminated": {"exitCode": 1, "message": "boot\ntesserax: unsupported gpu\n\n"}}
        }]);
        let out_failed = adv(
            &run(&m, &c, &ns, NOW),
            &[old_pod.clone(), failed_succ],
            &HashMap::new(),
        );
        assert_eq!(
            out_failed.replicas[0]["next"]["message"],
            "the successor pod failed: tesserax: unsupported gpu"
        );

        crashed_succ["status"]["containerStatuses"][0]["lastState"]["terminated"]["message"] =
            json!("loading\ntesserax: recipe needs 113.79 GB\n\n");

        // Successor crash deletes only the successor, adds node a to failedNodes, drops next.ranks,
        // and keeps serving old_pod.
        let out = adv(
            &run(&m, &c, &ns, NOW),
            &[old_pod.clone(), crashed_succ],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-0-0-b".to_string(), false)]);
        let rep = &out.replicas[0];
        assert_eq!(rep["state"], "running");
        assert_eq!(rep["endpoint"], "10.1.1.1:8080");
        assert_eq!(rep["failedNodes"], json!(["a"]));
        assert_eq!(rep["next"]["ranks"], json!([]));
        assert_eq!(rep["next"]["state"], "pending");
        assert_eq!(
            rep["next"]["message"],
            "the successor engine keeps crashing: tesserax: recipe needs 113.79 GB"
        );
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Next pass: placement skips failed node a and puts the successor on b instead.
        let mut ms = vec![m.clone()];
        crate::placement::place(&c, &mut ns, &mut ms, &[], &[], NOW + 5);
        m = ms.pop().unwrap();
        assert_eq!(m["status"]["replicas"][0]["next"]["ranks"][0]["node"], "b");
        assert_eq!(m["status"]["replicas"][0]["ranks"][0]["node"], "a");
        assert_eq!(m["status"]["replicas"][0]["state"], "running");
    }

    #[test]
    fn ha_old_pod_dying_mid_replacement_swaps_to_successor_at_once() {
        let c = cluster();
        let ns = nodes();
        let mut m = ha_auto_model(json!({"startSeq": 2}));
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "keepid000001"}],
            "next": {"reason": "restart", "startSeq": 2, "state": "loading",
                     "ranks": [{"rank": 0, "node": "b", "pod": "demo-0-0-b"}]}
        }]});
        let dead_old = live_named(
            &run(&m, &c, &ns, NOW),
            "a",
            0,
            Some("demo-0-0"),
            "10.1.1.1",
            "Failed",
            false,
        );
        let succ_loading = live_named(
            &run(&m, &c, &ns, NOW),
            "b",
            0,
            Some("demo-0-0-b"),
            "10.1.1.2",
            "Running",
            false,
        );
        let obs = HashMap::from([(
            "demo-0-0-b".into(),
            Obs {
                health: Health::Loading(Some(Progress(7, 10)), Some("Loading".into())),
                card: None,
                tail: None,
            },
        )]);

        let out = adv(&run(&m, &c, &ns, NOW), &[dead_old, succ_loading], &obs);
        assert_eq!(out.delete, [("demo-0-0".to_string(), false)]);
        assert!(out.create.is_empty());
        let rep = &out.replicas[0];
        assert!(rep.get("next").is_none());
        assert_eq!(rep["startSeq"], 2);
        assert_eq!(rep["state"], "loading");
        assert_eq!(rep["ranks"][0]["node"], "b");
        assert_eq!(rep["ranks"][0]["pod"], "demo-0-0-b");
        assert_eq!(rep["ranks"][0]["instanceId"], "keepid000001");
        assert_eq!(rep["ranks"][0]["progress"], json!({"done": 7, "total": 10}));
    }

    #[test]
    fn ha_start_seq_raise_opens_next_one_replica_at_a_time_without_resetting_entry() {
        let mut c = cluster();
        c["spec"]["nodeClasses"][0]["gpu"] = json!({"access": "Runtime"});
        c["spec"]["nodeClasses"][0]["headroomBytes"] = json!(0);
        // Maintenance window closed: startSeq restart must still open next.
        c["spec"]["_maintenance"] = json!({"open": false, "nextStart": "2026-06-20T02:00:00Z"});
        let mut ns = vec![
            auto_knode("a", "10.0.0.1", 100),
            auto_knode("b", "10.0.0.2", 100),
        ];
        let mut m = ha_auto_model(json!({"replicas": 2, "startSeq": 1}));
        m["status"] = json!({"replicas": [
            {
                "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
                "failedNodes": ["c"],
                "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "id0"}]
            },
            {
                "index": 1, "startSeq": 1, "state": "running", "endpoint": "10.1.1.2:8080",
                "ranks": [{"rank": 0, "node": "b", "pod": "demo-1-0", "instanceId": "id1"}]
            }
        ]});
        let p0 = live_named(
            &run(&m, &c, &ns, NOW),
            "a",
            0,
            None,
            "10.1.1.1",
            "Running",
            true,
        );
        let p1 = live_named(
            &run(&m, &c, &ns, NOW),
            "b",
            1,
            None,
            "10.1.1.2",
            "Running",
            true,
        );

        // Pass 1: raise startSeq to 2 -> replica 0 opens next (keeping old state/endpoint/startSeq
        // and clearing failedNodes); replica 1 waits because Roll::allow serializes them.
        m["spec"]["startSeq"] = json!(2);
        let mut ms = vec![m.clone()];
        crate::placement::place(&c, &mut ns, &mut ms, &[], &[p0.clone(), p1.clone()], NOW);
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW),
            &[p0.clone(), p1.clone()],
            &HashMap::new(),
        );
        assert!(out.delete.is_empty() && out.create.is_empty());
        let r0 = &out.replicas[0];
        assert_eq!(r0["state"], "running");
        assert_eq!(r0["startSeq"], 1);
        assert_eq!(r0["endpoint"], "10.1.1.1:8080");
        assert!(r0.get("failedNodes").is_none());
        assert_eq!(r0["updating"], true);
        assert_eq!(r0["next"]["reason"], "restart");
        assert_eq!(r0["next"]["startSeq"], 2);
        assert_eq!(r0["next"]["ranks"], json!([]));
        let r1 = &out.replicas[1];
        assert_eq!(r1["state"], "running");
        assert_eq!(r1["startSeq"], 1);
        assert!(r1.get("next").is_none());
        assert!(r1.get("updating").is_none());
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Pass 2: place picks node a for replica 0's successor; advance creates demo-0-0-b;
        // replica 1 still waits.
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[p0.clone(), p1.clone()],
            NOW + 5,
        );
        m = ms.pop().unwrap();
        assert_eq!(m["status"]["replicas"][0]["next"]["ranks"][0]["node"], "a");
        let out = adv(
            &run(&m, &c, &ns, NOW + 5),
            &[p0.clone(), p1.clone()],
            &HashMap::new(),
        );
        assert!(out.delete.is_empty());
        assert_eq!(out.create.len(), 1);
        assert_eq!(out.create[0]["metadata"]["name"], "demo-0-0-b");
        assert_eq!(ann(&out.create[0], mp::ANN_START_SEQ), Some("2"));
        assert!(out.replicas[0]["next"].is_object());
        assert!(out.replicas[1].get("next").is_none());
        let mut p0_b = out.create[0].clone();
        p0_b["metadata"]["creationTimestamp"] = json!(ts(NOW + 5));
        p0_b["status"] = json!({"phase": "Running", "podIP": "10.1.1.3",
            "conditions": [{"type": "Ready", "status": "True"}]});
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Pass 3: demo-0-0-b turns Ready -> replica 0 swaps (startSeq 2, keeps id0, deletes
        // nothing yet); replica 1 still waits on this pass because replica 0 was busy in prev.
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[p0.clone(), p0_b.clone(), p1.clone()],
            NOW + 15,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 15),
            &[p0.clone(), p0_b.clone(), p1.clone()],
            &HashMap::new(),
        );
        assert!(out.delete.is_empty() && out.create.is_empty());
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["startSeq"], 2);
        assert_eq!(out.replicas[0]["endpoint"], "10.1.1.3:8080");
        assert_eq!(out.replicas[0]["ranks"][0]["pod"], "demo-0-0-b");
        assert_eq!(out.replicas[0]["ranks"][0]["instanceId"], "id0");
        assert!(out.replicas[0].get("next").is_none());
        assert!(out.replicas[0].get("updating").is_none());
        assert!(out.replicas[1].get("next").is_none());
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Pass 4: replica 0 retires demo-0-0, and replica 1 now opens its successor.
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[p0.clone(), p0_b.clone(), p1.clone()],
            NOW + 20,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 20),
            &[p0, p0_b.clone(), p1.clone()],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-0-0".to_string(), false)]);
        assert!(out.create.is_empty());
        assert_eq!(out.replicas[1]["state"], "running");
        assert_eq!(out.replicas[1]["startSeq"], 1);
        assert_eq!(out.replicas[1]["endpoint"], "10.1.1.2:8080");
        assert_eq!(out.replicas[1]["updating"], true);
        assert_eq!(out.replicas[1]["next"]["reason"], "restart");
        assert_eq!(out.replicas[1]["next"]["startSeq"], 2);
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Pass 5: demo-0-0 is gone; place picks node b for replica 1's successor; advance creates
        // demo-1-0-b.
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[p0_b.clone(), p1.clone()],
            NOW + 25,
        );
        m = ms.pop().unwrap();
        assert_eq!(m["status"]["replicas"][1]["next"]["ranks"][0]["node"], "b");
        let out = adv(
            &run(&m, &c, &ns, NOW + 25),
            &[p0_b.clone(), p1.clone()],
            &HashMap::new(),
        );
        assert!(out.delete.is_empty());
        assert_eq!(out.create.len(), 1);
        assert_eq!(out.create[0]["metadata"]["name"], "demo-1-0-b");
        assert_eq!(ann(&out.create[0], mp::ANN_START_SEQ), Some("2"));
        let mut p1_b = out.create[0].clone();
        p1_b["metadata"]["creationTimestamp"] = json!(ts(NOW + 25));
        p1_b["status"] = json!({"phase": "Running", "podIP": "10.1.1.4",
            "conditions": [{"type": "Ready", "status": "True"}]});
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Pass 6: demo-1-0-b turns Ready -> replica 1 swaps (startSeq 2, keeps id1, deletes
        // nothing yet).
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[p0_b.clone(), p1.clone(), p1_b.clone()],
            NOW + 35,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 35),
            &[p0_b.clone(), p1.clone(), p1_b.clone()],
            &HashMap::new(),
        );
        assert!(out.delete.is_empty() && out.create.is_empty());
        assert_eq!(out.replicas[1]["state"], "running");
        assert_eq!(out.replicas[1]["startSeq"], 2);
        assert_eq!(out.replicas[1]["endpoint"], "10.1.1.4:8080");
        assert_eq!(out.replicas[1]["ranks"][0]["pod"], "demo-1-0-b");
        assert_eq!(out.replicas[1]["ranks"][0]["instanceId"], "id1");
        assert!(out.replicas[1].get("next").is_none());
        assert!(out.replicas[1].get("updating").is_none());
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Pass 7: replica 1 retires demo-1-0; both replicas now serve at startSeq 2.
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[p0_b.clone(), p1.clone(), p1_b.clone()],
            NOW + 40,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 40),
            &[p0_b, p1, p1_b],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-1-0".to_string(), false)]);
        assert!(out.create.is_empty());
        assert_eq!(out.replicas[0]["startSeq"], 2);
        assert_eq!(out.replicas[1]["startSeq"], 2);
        assert!(!updating(&out.replicas));
    }

    #[test]
    fn ha_does_not_apply_to_manual_multi_node_or_ha_off_and_respects_maintenance_window() {
        let mut c = cluster();
        let ns = nodes();

        // 1. Manual model with rollout.highAvailability: true still deletes in place.
        let manual = model(json!({"rollout": {"highAvailability": true}}));
        let pod = live(
            &run(&manual, &c, &ns, NOW),
            0,
            0,
            1,
            0,
            0,
            "Running",
            true,
            100,
        );
        let mut manual_edit = manual.clone();
        manual_edit["spec"]["extraArgs"] = json!(["--x"]);
        let out = adv(
            &run(&manual_edit, &c, &ns, NOW),
            std::slice::from_ref(&pod),
            &HashMap::new(),
        );
        assert_eq!(out.delete.len(), 1);
        assert!(out.replicas[0].get("next").is_none());

        // 2. Multi-node Auto model with rollout.highAvailability: true still deletes as a unit.
        let mut multi_auto = ha_auto_model(json!({"ranks": 2}));
        multi_auto["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "peerPort": 29500, "state": "running",
            "ranks": [{"rank": 0, "node": "a"}, {"rank": 1, "node": "b"}]
        }]});
        let r0 = run(&multi_auto, &c, &ns, NOW);
        let rhash = r0.recipe_id(None, None);
        let head = {
            let mut p = mp::pod(&r0.input(&ns[0], None, &rhash, 0, 0, 2, 0, 29500, "10.0.0.1"));
            p["status"] = json!({"phase": "Running", "podIP": "10.1.1.1",
                "conditions": [{"type": "Ready", "status": "True"}]});
            p
        };
        let follower = {
            let mut p = mp::pod(&r0.input(&ns[1], None, &rhash, 0, 1, 2, 0, 29500, "10.0.0.1"));
            p["status"] = json!({"phase": "Running", "podIP": "10.1.1.2",
                "conditions": [{"type": "Ready", "status": "True"}]});
            p
        };
        let mut multi_edit = multi_auto.clone();
        multi_edit["spec"]["extraArgs"] = json!(["--x"]);
        let out = adv(
            &run(&multi_edit, &c, &ns, NOW),
            &[head, follower],
            &HashMap::new(),
        );
        assert_eq!(out.delete.len(), 2);
        assert!(out.replicas[0].get("next").is_none());

        // 3. Auto single-node with HA off (default) still deletes in place.
        let mut off = ha_auto_model(json!({"rollout": {"highAvailability": false}}));
        off["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "id0"}]
        }]});
        let off_pod = live_named(
            &run(&off, &c, &ns, NOW),
            "a",
            0,
            None,
            "10.1.1.1",
            "Running",
            true,
        );
        let mut off_edit = off.clone();
        off_edit["spec"]["extraArgs"] = json!(["--x"]);
        let out = adv(
            &run(&off_edit, &c, &ns, NOW),
            std::slice::from_ref(&off_pod),
            &HashMap::new(),
        );
        assert_eq!(out.delete.len(), 1);
        assert!(out.replicas[0].get("next").is_none());

        // 4. Maintenance window closed still holds HA update trigger (opens no next).
        c["spec"]["_maintenance"] = json!({"open": false, "nextStart": "2026-06-20T02:00:00Z"});
        let mut ha_m = off.clone();
        ha_m["spec"]["rollout"] = json!({"highAvailability": true});
        ha_m["spec"]["extraArgs"] = json!(["--x"]);
        let out = adv(&run(&ha_m, &c, &ns, NOW), &[off_pod], &HashMap::new());
        assert!(out.delete.is_empty() && out.create.is_empty());
        assert!(out.replicas[0].get("next").is_none());
        assert!(
            out.replicas[0]["message"]
                .as_str()
                .unwrap()
                .contains("maintenance window")
        );
    }

    #[test]
    fn ha_successor_waits_for_catalog_fails_on_cordoned_node_and_cancels_when_ha_turned_off() {
        let c = cluster();
        let mut ns = nodes();
        let mut m = ha_auto_model(json!({}));
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "id0"}],
            "next": {"reason": "update", "startSeq": 1, "state": "pending",
                     "ranks": [{"rank": 0, "node": "b", "pod": "demo-0-0-b"}]}
        }]});
        let old_pod = live_named(
            &run(&m, &c, &ns, NOW),
            "a",
            0,
            None,
            "10.1.1.1",
            "Running",
            true,
        );
        m["spec"]["extraArgs"] = json!(["--x"]);

        // 1. Loader catalog gap on node b holds creating the successor pod.
        report(&mut ns, "b", &[]);
        let out = adv(
            &gated(&m, &c, &ns),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert!(out.create.is_empty() && out.delete.is_empty());
        assert_eq!(out.replicas[0]["next"]["state"], "pending");
        assert!(
            out.replicas[0]["next"]["message"]
                .as_str()
                .unwrap()
                .contains("node b")
        );

        // Once listed, successor pod is created.
        report(&mut ns, "b", &["hash-org/w"]);
        let out = adv(
            &gated(&m, &c, &ns),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert_eq!(out.create.len(), 1);
        assert_eq!(out.create[0]["metadata"]["name"], "demo-0-0-b");
        m["status"]["replicas"] = Value::Array(out.replicas);

        // 2. If node b is cordoned before the successor runs, going through `place` first must
        // record b in failedNodes, clear next.ranks, delete the successor pod, keep old_pod
        // serving, and never retry b at the same startSeq once b is uncordoned.
        let mut c_auto = cluster();
        c_auto["spec"]["nodeClasses"][0]["gpu"] = json!({"access": "Runtime"});
        c_auto["spec"]["nodeClasses"][0]["headroomBytes"] = json!(0);
        let mut auto_ns = vec![
            auto_knode("a", "10.0.0.1", 10),
            auto_knode("b", "10.0.0.2", 80),
        ];
        let succ_loading = live_named(
            &run(&m, &c_auto, &auto_ns, NOW),
            "b",
            0,
            Some("demo-0-0-b"),
            "10.1.1.2",
            "Running",
            false,
        );
        auto_ns[1]["spec"]["schedulable"] = json!(false);
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c_auto,
            &mut auto_ns,
            &mut ms,
            &[],
            &[old_pod.clone(), succ_loading.clone()],
            NOW,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c_auto, &auto_ns, NOW),
            &[old_pod.clone(), succ_loading.clone()],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-0-0-b".to_string(), false)]);
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["failedNodes"], json!(["b"]));
        assert_eq!(out.replicas[0]["next"]["ranks"], json!([]));
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Once b is uncordoned, placement must remember b failed at this startSeq and not retry it.
        auto_ns[1]["spec"]["schedulable"] = json!(true);
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c_auto,
            &mut auto_ns,
            &mut ms,
            &[],
            std::slice::from_ref(&old_pod),
            NOW + 5,
        );
        m = ms.pop().unwrap();
        assert_eq!(m["status"]["replicas"][0]["next"]["ranks"], json!([]));
        assert!(
            m["status"]["replicas"][0]["next"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("b: previous start failed"),
            "{:?}",
            m["status"]["replicas"][0]["next"]
        );

        // 3. Turning HA off mid-replacement drops next, deletes the successor pod, and falls back
        // to restarting the old pod in place.
        m["spec"]["rollout"] = json!({"highAvailability": false});
        let out = adv(
            &run(&m, &c_auto, &auto_ns, NOW + 10),
            &[old_pod, succ_loading],
            &HashMap::new(),
        );
        assert!(out.replicas[0].get("next").is_none());
        let deleted: Vec<&str> = out.delete.iter().map(|(n, _)| n.as_str()).collect();
        assert!(deleted.contains(&"demo-0-0-b"));
        assert!(deleted.contains(&"demo-0-0"));
    }

    #[test]
    fn ha_transient_not_ready_blip_keeps_serving_pod_until_failover() {
        let mut c = cluster();
        c["spec"]["nodeClasses"] = json!([
            {"name": "c", "gpu": {"access": "Runtime"}, "headroomBytes": 0},
            {"name": "d", "gpu": {"access": "Runtime"}, "headroomBytes": 0},
        ]);
        let mut ns = vec![
            auto_knode("a", "10.0.0.1", 80),
            auto_knode("b", "10.0.0.2", 80),
        ];
        let mut m = ha_auto_model(json!({}));
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "id0"}],
            "next": {"reason": "move", "startSeq": 1, "state": "loading",
                     "ranks": [{"rank": 0, "node": "b", "pod": "demo-0-0-b"}]}
        }]});
        let old_pod = live_named(
            &run(&m, &c, &ns, NOW),
            "a",
            0,
            None,
            "10.1.1.1",
            "Running",
            true,
        );
        let succ_loading = live_named(
            &run(&m, &c, &ns, NOW),
            "b",
            0,
            Some("demo-0-0-b"),
            "10.1.1.2",
            "Running",
            false,
        );

        // Node a is cordoned and has a 5 s NotReady blip (inside failoverAfterSeconds = 120).
        ns[0]["spec"]["schedulable"] = json!(false);
        ns[0]["status"]["conditions"] =
            json!([{"type": "Ready", "status": "False", "lastTransitionTime": ts(NOW - 5)}]);
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[old_pod.clone(), succ_loading.clone()],
            NOW,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW),
            &[old_pod.clone(), succ_loading.clone()],
            &HashMap::new(),
        );
        assert!(
            out.delete.is_empty(),
            "serving pod must not be deleted on a brief NotReady blip: {:?}",
            out.delete
        );
        let rep = &out.replicas[0];
        assert_eq!(rep["state"], "running");
        assert_eq!(rep["endpoint"], "10.1.1.1:8080");
        assert_eq!(rep["ranks"][0]["node"], "a");
        assert_eq!(rep["next"]["ranks"][0]["node"], "b");
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Wrong-class node briefly NotReady also keeps serving pod and successor.
        ns[0]["spec"]["schedulable"] = json!(true);
        ns[1]["status"]["nodeClass"] = json!("d");
        m["spec"]["placement"]["nodeClass"] = json!("d");
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[old_pod.clone(), succ_loading.clone()],
            NOW + 5,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 5),
            &[old_pod.clone(), succ_loading.clone()],
            &HashMap::new(),
        );
        assert!(out.delete.is_empty());
        assert_eq!(out.replicas[0]["ranks"][0]["node"], "a");
        assert_eq!(out.replicas[0]["next"]["ranks"][0]["node"], "b");
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Once node a stays NotReady past failoverAfterSeconds, placement adopts b and force-deletes a.
        ns[0]["status"]["conditions"] =
            json!([{"type": "Ready", "status": "False", "lastTransitionTime": ts(NOW - 125)}]);
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[old_pod.clone(), succ_loading.clone()],
            NOW + 10,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 10),
            &[old_pod, succ_loading],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-0-0".to_string(), true)]);
        assert_eq!(out.replicas[0]["ranks"][0]["node"], "b");
        assert!(out.replicas[0].get("next").is_none());
    }

    #[test]
    fn ha_ready_successor_with_stale_start_seq_or_spec_hash_is_never_promoted() {
        let mut c = cluster();
        c["spec"]["nodeClasses"][0]["gpu"] = json!({"access": "Runtime"});
        c["spec"]["nodeClasses"][0]["headroomBytes"] = json!(0);
        let mut ns = vec![
            auto_knode("a", "10.0.0.1", 10),
            auto_knode("b", "10.0.0.2", 80),
        ];
        let mut m = ha_auto_model(json!({"startSeq": 1}));
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "id0"}],
            "next": {"reason": "update", "startSeq": 1, "state": "loading",
                     "ranks": [{"rank": 0, "node": "b", "pod": "demo-0-0-b"}]}
        }]});
        let old_pod = live_named(
            &run(&m, &c, &ns, NOW),
            "a",
            0,
            None,
            "10.1.1.1",
            "Running",
            true,
        );
        // Successor started for startSeq 1 with --v1.
        m["spec"]["extraArgs"] = json!(["--v1"]);
        let old_succ_loading = live_named(
            &run(&m, &c, &ns, NOW),
            "b",
            0,
            Some("demo-0-0-b"),
            "10.1.1.2",
            "Running",
            false,
        );
        let old_succ_ready = live_named(
            &run(&m, &c, &ns, NOW),
            "b",
            0,
            Some("demo-0-0-b"),
            "10.1.1.2",
            "Running",
            true,
        );

        // User raises startSeq to 2 while old_succ_loading is loading.
        m["spec"]["startSeq"] = json!(2);
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[old_pod.clone(), old_succ_loading.clone()],
            NOW,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW),
            &[old_pod.clone(), old_succ_loading],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-0-0-b".to_string(), false)]);
        assert_eq!(out.replicas[0]["next"]["startSeq"], 2);
        assert_eq!(out.replicas[0]["next"]["ranks"], json!([]));
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Delete fails/lags: old_succ_ready (still startSeq 1!) turns Ready while placement picks
        // node b and name demo-0-0-b again. It must NOT be promoted!
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[old_pod.clone(), old_succ_ready.clone()],
            NOW + 5,
        );
        m = ms.pop().unwrap();
        assert_eq!(m["status"]["replicas"][0]["next"]["ranks"][0]["node"], "b");
        let out = adv(
            &run(&m, &c, &ns, NOW + 5),
            &[old_pod.clone(), old_succ_ready],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-0-0-b".to_string(), false)]);
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["startSeq"], 1);
        assert_eq!(out.replicas[0]["endpoint"], "10.1.1.1:8080");
        assert_eq!(out.replicas[0]["next"]["startSeq"], 2);
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Once deleted, advance creates a matching startSeq-2 pod; then spec changes again to --v2
        // right as that startSeq-2/--v1 pod turns Ready.
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            std::slice::from_ref(&old_pod),
            NOW + 10,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 10),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert_eq!(out.create.len(), 1);
        let mut v1_seq2_ready = out.create[0].clone();
        v1_seq2_ready["metadata"]["creationTimestamp"] = json!(ts(NOW + 10));
        v1_seq2_ready["status"] = json!({"phase": "Running", "podIP": "10.1.1.3",
            "conditions": [{"type": "Ready", "status": "True"}]});
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Spec changes to --v2 just as v1_seq2_ready turns Ready -> must delete, not promote!
        m["spec"]["extraArgs"] = json!(["--v2"]);
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[old_pod.clone(), v1_seq2_ready.clone()],
            NOW + 15,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 15),
            &[old_pod.clone(), v1_seq2_ready],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-0-0-b".to_string(), false)]);
        assert_eq!(out.replicas[0]["startSeq"], 1);
        assert_eq!(out.replicas[0]["endpoint"], "10.1.1.1:8080");
        assert!(out.replicas[0]["next"].is_object());
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Recreate with --v2 and startSeq 2, turn Ready -> now promotes cleanly.
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            std::slice::from_ref(&old_pod),
            NOW + 20,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 20),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert_eq!(out.create.len(), 1);
        let mut v2_seq2_ready = out.create[0].clone();
        v2_seq2_ready["metadata"]["creationTimestamp"] = json!(ts(NOW + 20));
        v2_seq2_ready["status"] = json!({"phase": "Running", "podIP": "10.1.1.4",
            "conditions": [{"type": "Ready", "status": "True"}]});
        m["status"]["replicas"] = Value::Array(out.replicas);

        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[old_pod.clone(), v2_seq2_ready.clone()],
            NOW + 25,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 25),
            &[old_pod, v2_seq2_ready],
            &HashMap::new(),
        );
        assert!(out.delete.is_empty());
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["startSeq"], 2);
        assert_eq!(out.replicas[0]["endpoint"], "10.1.1.4:8080");
        assert!(out.replicas[0].get("next").is_none());
    }

    #[test]
    fn ha_reverted_update_and_undone_move_cancel_next_and_free_rollout_budget() {
        let mut c = cluster();
        c["spec"]["nodeClasses"] = json!([
            {"name": "c", "gpu": {"access": "Runtime"}, "headroomBytes": 0},
            {"name": "d", "gpu": {"access": "Runtime"}, "headroomBytes": 0},
        ]);
        // Only node a exists with 10 GiB free -> no room for a 40 GiB successor.
        let mut ns = vec![auto_knode("a", "10.0.0.1", 10)];
        let mut m = ha_auto_model(json!({}));
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "id0"}]
        }]});
        let old_pod = live_named(
            &run(&m, &c, &ns, NOW),
            "a",
            0,
            None,
            "10.1.1.1",
            "Running",
            true,
        );

        // Spec changes -> opens update next; placement finds no room -> next.ranks stays empty.
        m["spec"]["extraArgs"] = json!(["--x"]);
        let out = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert_eq!(out.replicas[0]["updating"], true);
        assert_eq!(out.replicas[0]["next"]["reason"], "update");
        m["status"]["replicas"] = Value::Array(out.replicas);

        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            std::slice::from_ref(&old_pod),
            NOW + 5,
        );
        m = ms.pop().unwrap();
        assert_eq!(m["status"]["replicas"][0]["next"]["ranks"], json!([]));
        assert!(updating(array(&m["status"]["replicas"])));

        // User reverts spec so serving pod matches again -> cancels next & frees rollout budget!
        m["spec"]["extraArgs"] = json!([]);
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            std::slice::from_ref(&old_pod),
            NOW + 10,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 10),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert!(out.delete.is_empty() && out.create.is_empty());
        assert!(out.replicas[0].get("next").is_none());
        assert!(out.replicas[0].get("updating").is_none());
        assert!(!updating(&out.replicas));
        m["status"]["replicas"] = Value::Array(out.replicas);

        // A second model in the cluster is now unblocked to roll because rollout_busy is false.
        let mut other = ha_auto_model(json!({}));
        other["metadata"]["name"] = json!("other");
        other["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.9:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "other-0-0", "instanceId": "id9"}]
        }]});
        let other_pod = live_named(
            &run(&other, &c, &ns, NOW + 10),
            "a",
            0,
            None,
            "10.1.1.9",
            "Running",
            true,
        );
        other["spec"]["extraArgs"] = json!(["--y"]);
        let mut other_run = run(&other, &c, &ns, NOW + 10);
        other_run.rollout_busy = updating(array(&m["status"]["replicas"]));
        let other_out = adv(&other_run, &[other_pod], &HashMap::new());
        assert_eq!(other_out.replicas[0]["next"]["reason"], "update");

        // Reverted update when a successor pod is already loading deletes it and clears updating.
        ns.push(auto_knode("b", "10.0.0.2", 80));
        m["spec"]["extraArgs"] = json!(["--x"]);
        let out = adv(
            &run(&m, &c, &ns, NOW + 11),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        m["status"]["replicas"] = Value::Array(out.replicas);
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            std::slice::from_ref(&old_pod),
            NOW + 12,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 12),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert_eq!(out.create.len(), 1);
        let mut upd_succ = out.create[0].clone();
        upd_succ["metadata"]["creationTimestamp"] = json!(ts(NOW + 12));
        upd_succ["status"] = json!({"phase": "Running", "podIP": "10.1.1.4",
            "conditions": [{"type": "Ready", "status": "False"}]});
        m["status"]["replicas"] = Value::Array(out.replicas);

        m["spec"]["extraArgs"] = json!([]);
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[old_pod.clone(), upd_succ.clone()],
            NOW + 13,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 13),
            &[old_pod.clone(), upd_succ],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-0-0-b".to_string(), false)]);
        assert!(out.replicas[0].get("next").is_none());
        assert!(out.replicas[0].get("updating").is_none());
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Move cancellation when node a is uncordoned while successor pod is loading on b.
        ns[0]["spec"]["schedulable"] = json!(false);
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            std::slice::from_ref(&old_pod),
            NOW + 15,
        );
        m = ms.pop().unwrap();
        assert_eq!(m["status"]["replicas"][0]["next"]["reason"], "move");
        assert_eq!(m["status"]["replicas"][0]["next"]["ranks"][0]["node"], "b");
        let out = adv(
            &run(&m, &c, &ns, NOW + 15),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert_eq!(out.create.len(), 1);
        let mut succ_loading = out.create[0].clone();
        succ_loading["metadata"]["creationTimestamp"] = json!(ts(NOW + 15));
        succ_loading["status"] = json!({"phase": "Running", "podIP": "10.1.1.2",
            "conditions": [{"type": "Ready", "status": "False"}]});
        assert_eq!(out.replicas[0]["updating"], true);
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Uncordon a -> cancels move, deletes successor pod, clears updating, keeps serving pod.
        ns[0]["spec"]["schedulable"] = json!(true);
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[old_pod.clone(), succ_loading.clone()],
            NOW + 20,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 20),
            &[old_pod.clone(), succ_loading],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-0-0-b".to_string(), false)]);
        assert!(out.create.is_empty());
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["endpoint"], "10.1.1.1:8080");
        assert!(out.replicas[0].get("next").is_none());
        assert!(out.replicas[0].get("updating").is_none());
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Wrong-class move also cancels once nodeClass matches again.
        ns[1]["status"]["nodeClass"] = json!("d");
        m["spec"]["placement"]["nodeClass"] = json!("d");
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            std::slice::from_ref(&old_pod),
            NOW + 25,
        );
        m = ms.pop().unwrap();
        assert_eq!(m["status"]["replicas"][0]["next"]["reason"], "move");
        let out = adv(
            &run(&m, &c, &ns, NOW + 25),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert_eq!(out.create.len(), 1);
        let mut class_succ = out.create[0].clone();
        class_succ["metadata"]["creationTimestamp"] = json!(ts(NOW + 25));
        class_succ["status"] = json!({"phase": "Running", "podIP": "10.1.1.3",
            "conditions": [{"type": "Ready", "status": "False"}]});
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Empty placement.nodeClass means unrestricted in both placement.rs and models.rs.
        m["spec"]["placement"]["nodeClass"] = json!("");
        let mut ms = vec![m.clone()];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            &[old_pod.clone(), class_succ.clone()],
            NOW + 30,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW + 30),
            &[old_pod, class_succ],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-0-0-b".to_string(), false)]);
        assert!(out.replicas[0].get("next").is_none());
        assert!(out.replicas[0].get("updating").is_none());
    }

    #[test]
    fn ha_rebalance_successor_swaps_without_canceling_and_clears_on_failure() {
        let mut c = cluster();
        c["spec"]["nodeClasses"][0]["gpu"] = json!({"access": "Runtime"});
        c["spec"]["nodeClasses"][0]["headroomBytes"] = json!(0);
        let ns = vec![
            auto_knode("a", "10.0.0.1", 80),
            auto_knode("b", "10.0.0.2", 80),
        ];
        let mut m = ha_auto_model(json!({}));
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "id0"}],
            "next": {
                "reason": "rebalance", "startSeq": 1, "state": "pending",
                "ranks": [{"rank": 0, "node": "b", "pod": "demo-0-0-b"}]
            }
        }]});
        let old_pod = live_named(
            &run(&m, &c, &ns, NOW),
            "a",
            0,
            None,
            "10.1.1.1",
            "Running",
            true,
        );

        // Even though `a` is healthy and schedulable, `advance_next` must NOT cancel `rebalance`.
        let out = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert_eq!(out.create.len(), 1);
        assert_eq!(name(&out.create[0]), "demo-0-0-b");
        assert!(out.delete.is_empty());
        assert_eq!(out.replicas[0]["next"]["reason"], "rebalance");

        // When the successor fails on `b`, `next` is cleared (not left pending) and `b` is
        // recorded in `failedNodes` while `demo-0-0` keeps serving on `a`.
        let mut failed_succ = out.create[0].clone();
        failed_succ["metadata"]["creationTimestamp"] = json!(ts(NOW + 2));
        failed_succ["status"] = json!({"phase": "Failed"});
        let mut m_fail = m.clone();
        m_fail["status"]["replicas"] = Value::Array(out.replicas.clone());
        let out_fail = adv(
            &run(&m_fail, &c, &ns, NOW + 5),
            &[old_pod.clone(), failed_succ],
            &HashMap::new(),
        );
        assert_eq!(out_fail.delete, [("demo-0-0-b".to_string(), false)]);
        assert!(out_fail.replicas[0].get("next").is_none());
        assert_eq!(out_fail.replicas[0]["failedNodes"], json!(["b"]));
        assert_eq!(out_fail.replicas[0]["ranks"][0]["node"], "a");

        // When the successor becomes Ready on `b`, it swaps cleanly while preserving `instanceId`
        // and keeping `demo-0-0` alive until the next pass.
        let mut ready_succ = out.create[0].clone();
        ready_succ["metadata"]["creationTimestamp"] = json!(ts(NOW + 2));
        ready_succ["status"] = json!({"phase": "Running", "podIP": "10.1.1.2",
            "conditions": [{"type": "Ready", "status": "True"}]});
        m["status"]["replicas"] = Value::Array(out.replicas);
        let out_swap = adv(
            &run(&m, &c, &ns, NOW + 10),
            &[old_pod.clone(), ready_succ.clone()],
            &HashMap::new(),
        );
        assert!(out_swap.delete.is_empty());
        assert!(out_swap.replicas[0].get("next").is_none());
        assert_eq!(out_swap.replicas[0]["ranks"][0]["node"], "b");
        assert_eq!(out_swap.replicas[0]["ranks"][0]["pod"], "demo-0-0-b");
        assert_eq!(out_swap.replicas[0]["ranks"][0]["instanceId"], "id0");

        // Following pass retires the old pod on `a`.
        m["status"]["replicas"] = Value::Array(out_swap.replicas);
        let out_retire = adv(
            &run(&m, &c, &ns, NOW + 15),
            &[old_pod, ready_succ],
            &HashMap::new(),
        );
        assert_eq!(out_retire.delete, [("demo-0-0".to_string(), false)]);
    }

    #[test]
    fn ha_uncordon_after_old_pod_disappears_swaps_to_ready_successor() {
        let mut c = cluster();
        c["spec"]["nodeClasses"][0]["gpu"] = json!({"access": "Runtime"});
        c["spec"]["nodeClasses"][0]["headroomBytes"] = json!(0);
        let mut ns = vec![
            auto_knode("a", "10.0.0.1", 80),
            auto_knode("b", "10.0.0.2", 80),
        ];
        let mut m = ha_auto_model(json!({}));
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "id0"}]
        }]});
        let old_pod = live_named(
            &run(&m, &c, &ns, NOW),
            "a",
            0,
            None,
            "10.1.1.1",
            "Running",
            true,
        );

        // Pass 1: cordon a -> place opens move to b, advance creates demo-0-0-b on b.
        ns[0]["spec"]["schedulable"] = json!(false);
        let mut ms = vec![m];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            std::slice::from_ref(&old_pod),
            NOW,
        );
        m = ms.pop().unwrap();
        let out = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert_eq!(out.create.len(), 1);
        let mut succ_ready = out.create[0].clone();
        succ_ready["metadata"]["creationTimestamp"] = json!(ts(NOW + 2));
        succ_ready["status"] = json!({"phase": "Running", "podIP": "10.1.1.2",
            "conditions": [{"type": "Ready", "status": "True"}]});
        m["status"]["replicas"] = Value::Array(out.replicas);

        // Before Pass 2: a's pod disappears, b's pod turns Ready, a is uncordoned and b cordoned.
        // Placement must leave the Ready successor to `advance`.
        ns[0]["spec"]["schedulable"] = json!(true);
        ns[1]["spec"]["schedulable"] = json!(false);
        let mut ms = vec![m];
        crate::placement::place(
            &c,
            &mut ns,
            &mut ms,
            &[],
            std::slice::from_ref(&succ_ready),
            NOW + 5,
        );
        m = ms.pop().unwrap();
        assert_eq!(m["status"]["replicas"][0]["next"]["reason"], "move");

        let out = adv(
            &run(&m, &c, &ns, NOW + 5),
            std::slice::from_ref(&succ_ready),
            &HashMap::new(),
        );
        assert!(out.delete.is_empty() && out.create.is_empty());
        let r = &out.replicas[0];
        assert_eq!(
            (&r["state"], &r["endpoint"]),
            (&json!("running"), &json!("10.1.1.2:8080"))
        );
        assert_eq!(
            (&r["ranks"][0]["node"], &r["ranks"][0]["pod"]),
            (&json!("b"), &json!("demo-0-0-b"))
        );
        assert_eq!(r["ranks"][0]["instanceId"], "id0");
        assert!(r.get("next").is_none() && r.get("updating").is_none());
    }

    #[test]
    fn ha_successor_on_a_name_conflict_node_gives_up_the_node_not_the_model() {
        // An older hand-written model serves the same name on b, where the successor was placed.
        let mut manual = model(json!({"placement": {"nodes": [["b"]]}}));
        manual["metadata"]["name"] = json!("manual");
        manual["metadata"]["creationTimestamp"] = json!("2026-01-01T00:00:00Z");
        let mut ha = ha_auto_model(json!({}));
        ha["metadata"]["creationTimestamp"] = json!("2026-02-01T00:00:00Z");
        ha["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "id0"}],
            "next": {"reason": "update", "startSeq": 1, "state": "fetching",
                     "ranks": [{"rank": 0, "node": "b", "pod": "demo-0-0-b"}]}
        }]});
        let mut models = vec![manual, ha];
        let served = vec![Some("demo".to_string()); 2];

        assert!(name_conflicts(&mut models, &served).is_empty());
        let r = &models[1]["status"]["replicas"][0];
        assert_eq!(
            (&r["state"], &r["ranks"][0]["node"]),
            (&json!("running"), &json!("a"))
        );
        assert_eq!(
            (&r["next"]["ranks"], &r["failedNodes"]),
            (&json!([]), &json!(["b"]))
        );

        // Two models serving one name on one node still reject the later one.
        models[1]["status"]["replicas"][0]["ranks"][0]["node"] = json!("b");
        assert_eq!(name_conflicts(&mut models, &served), BTreeSet::from([1]));
    }

    #[test]
    fn ha_successor_on_a_node_that_left_the_required_class_is_failed_off_it() {
        let mut c = cluster();
        c["spec"]["nodeClasses"] = json!([
            {"name": "c", "gpu": {"access": "Runtime"}},
            {"name": "d", "gpu": {"access": "Runtime"}}
        ]);
        let mut ns = vec![
            auto_knode("a", "10.0.0.1", 80),
            auto_knode("b", "10.0.0.2", 80),
        ];
        let mut m = ha_auto_model(json!({"placement": {"mode": "Auto", "nodeClass": "c"}}));
        m["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "id0"}],
            "next": {"reason": "update", "startSeq": 1, "state": "fetching",
                     "ranks": [{"rank": 0, "node": "b", "pod": "demo-0-0-b"}]}
        }]});
        let old_pod = live_named(
            &run(&m, &c, &ns, NOW),
            "a",
            0,
            None,
            "10.1.1.1",
            "Running",
            true,
        );
        m["spec"]["extraArgs"] = json!(["--x"]);
        let succ = live_named(
            &run(&m, &c, &ns, NOW),
            "b",
            0,
            Some("demo-0-0-b"),
            "10.1.1.2",
            "Running",
            false,
        );

        // b leaves class c while the successor loads. A second pass covers a re-rendered pod.
        ns[1]["status"]["nodeClass"] = json!("d");
        let out = adv(
            &run(&m, &c, &ns, NOW),
            &[old_pod.clone(), succ],
            &HashMap::new(),
        );
        assert_eq!(out.delete, [("demo-0-0-b".to_string(), false)]);
        m["status"]["replicas"] = Value::Array(out.replicas);
        let out = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&old_pod),
            &HashMap::new(),
        );
        assert!(out.delete.is_empty() && out.create.is_empty());
        let r = &out.replicas[0];
        assert_eq!(
            (&r["state"], &r["endpoint"]),
            (&json!("running"), &json!("10.1.1.1:8080"))
        );
        assert_eq!(
            (&r["next"]["ranks"], &r["failedNodes"]),
            (&json!([]), &json!(["b"]))
        );
    }

    #[test]
    fn variants_reject_multi_rank_and_live_workload_with_invalid_recipe() {
        let variants = json!([
            {
                "name": "clef-spark",
                "recipe": {"toml": RECIPE},
                "memoryBytes": 20_000_000_000u64,
                "match": {"backend": "cuda"},
            },
            {
                "name": "clef-strix",
                "recipe": {"toml": RECIPE},
                "memoryBytes": 25_000_000_000u64,
                "match": {"backend": "rocm"},
            }
        ]);
        let c = cluster();
        let desired = json!({"deployments": [{"deployment_id": "d1"}]});
        let auto_model = |spec: Value| {
            let mut m = model(spec);
            m["metadata"]["labels"] = json!({LABEL_OWNER: OWNER_PORTAL, LABEL_DEPLOYMENT_ID: "d1"});
            m["metadata"]["ownerReferences"] = json!([{"controller": true, "uid": "cluster"}]);
            m["spec"]["placement"] = json!({"mode": "Auto"});
            m["spec"]["memoryBytes"] = json!(20_000_000_000u64);
            m
        };

        // Manual placement rejects non-empty variants.
        let manual = model(json!({"variants": variants}));
        assert_eq!(
            validate(&manual, &c, &nodes(), &Value::Null).err(),
            Some("invalid_recipe")
        );

        // Auto placement accepts single-rank, multi-rank, canonical v2 variant IDs, and live.
        let ok = auto_model(json!({"variants": variants}));
        assert_eq!(validate(&ok, &c, &nodes(), &desired).err(), None);

        let multi = auto_model(json!({
            "ranks": 2,
            "variants": [
                {"name": "clef/cuda-sm_121:v2", "recipe": {"toml": RECIPE}, "memoryBytes": 20_000_000_000u64},
                {"name": "clef/rocm-gfx1151:v2", "recipe": {"toml": RECIPE}, "memoryBytes": 25_000_000_000u64},
            ],
        }));
        assert_eq!(validate(&multi, &c, &nodes(), &desired).err(), None);

        let live_recipe = format!(
            "name = \"talk\"\n[weights]\nhf = \"org/llm@{}\"\n[weights.extra]\nasr = \"org/asr@{}\"\n[serve]\ntask = \"live\"\n",
            "a".repeat(40),
            "b".repeat(40)
        );
        let live_m = auto_model(json!({
            "workload": "live",
            "realtime": true,
            "image": "tessera:0.8.0",
            "recipe": {"toml": live_recipe},
            "variants": [{
                "name": "talk/cuda:v2",
                "recipe": {"toml": live_recipe},
                "memoryBytes": 20_000_000_000u64,
            }],
        }));
        assert_eq!(validate(&live_m, &c, &nodes(), &desired).err(), None);

        // Live still rejects ranks > 1 even with variants.
        let mut live_multi = live_m.clone();
        live_multi["spec"]["ranks"] = json!(2);
        assert_eq!(
            validate(&live_multi, &c, &nodes(), &desired).err(),
            Some("invalid_recipe")
        );
    }

    #[test]
    fn editing_one_variant_restarts_only_replicas_running_that_variant() {
        let c = cluster();
        let ns = nodes();
        let spark_toml = format!(
            "name = \"clef\"\n[weights]\nhf = \"org/a@{}\"\n",
            "a".repeat(40)
        );
        let strix_v1 = format!(
            "name = \"clef\"\n[weights]\nhf = \"org/b@{}\"\n",
            "b".repeat(40)
        );
        let strix_v2 = format!(
            "name = \"clef\"\n[weights]\nhf = \"org/c@{}\"\n",
            "c".repeat(40)
        );

        let mut m = json!({
            "metadata": {"name": "clef", "namespace": "ns", "labels": {}},
            "spec": {
                "recipe": {"toml": spark_toml},
                "memoryBytes": 20_000_000_000u64,
                "replicas": 2,
                "ranks": 1,
                "startSeq": 1,
                "placement": {"mode": "Auto"},
                "variants": [
                    {"name": "clef-spark", "recipe": {"toml": spark_toml}, "memoryBytes": 20_000_000_000u64},
                    {"name": "clef-strix", "recipe": {"toml": strix_v1}, "memoryBytes": 25_000_000_000u64},
                ]
            },
            "status": {
                "replicas": [
                    {"index": 0, "startSeq": 1, "state": "running", "variant": "clef-spark",
                     "ranks": [{"rank": 0, "node": "a", "pod": "clef-0-0", "instanceId": "id0"}]},
                    {"index": 1, "startSeq": 1, "state": "running", "variant": "clef-strix",
                     "ranks": [{"rank": 0, "node": "b", "pod": "clef-1-0", "instanceId": "id1"}]},
                ]
            }
        });
        let r0 = run(&m, &c, &ns, NOW);
        let mk_live = |r: &Run, idx: u32, node_i: usize, rep_status: &Value| {
            let rhash = r.recipe_id(Some(rep_status), None);
            let mut p =
                mp::pod(&r.input(&ns[node_i], Some(rep_status), &rhash, idx, 0, 1, 0, 0, ""));
            p["metadata"]["creationTimestamp"] = json!(ts(NOW - 100));
            p["status"] = json!({"phase": "Running", "podIP": format!("10.1.1.{}", idx + 1),
                "conditions": [{"type": "Ready", "status": "True"}]});
            p
        };
        let p_spark = mk_live(&r0, 0, 0, &m["status"]["replicas"][0]);
        let p_strix = mk_live(&r0, 1, 1, &m["status"]["replicas"][1]);

        // Edit only the Strix variant recipe -> Spark replica stays running, only Strix restarts.
        m["spec"]["variants"][1]["recipe"]["toml"] = json!(strix_v2);
        let out = adv(&run(&m, &c, &ns, NOW), &[p_spark, p_strix], &HashMap::new());
        assert_eq!(out.delete, vec![("clef-1-0".to_string(), false)]);
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["variant"], "clef-spark");
    }

    /// The pod after the operator patched in what `out.record` asks for.
    fn recorded(pod: &Value, out: &Out) -> Value {
        let mut pod = pod.clone();
        if let Some((_, _, a)) = out.record.iter().find(|(n, ..)| n == name(&pod)) {
            pod["metadata"]["annotations"][mp::ANN_RECIPE] = json!(a);
        }
        pod
    }

    fn untouched(out: &Out) {
        assert!(out.create.is_empty() && out.delete.is_empty() && out.record.is_empty());
    }

    /// The same recipe as TOML, as TOML with JSON, then as JSON alone: the running pod keeps its
    /// place, and every real change still replaces it.
    #[test]
    fn sending_the_recipe_as_json_never_rolls_a_running_pod() {
        let (c, ns) = (cluster(), nodes());
        let json_of = |hf: &str| format!("{{\"model\":{{\"id\":\"demo\"}},\"hf\":\"{hf}\"}}");
        let with = |recipe: Value| model(json!({"recipe": recipe, "profile": "fast"}));
        let old = with(json!({"toml": RECIPE}));
        let pod = live(
            &run(&old, &c, &ns, NOW),
            0,
            0,
            1,
            0,
            0,
            "Running",
            true,
            100,
        );
        let adv_on = |m: &Value, pod: &Value| {
            adv(
                &run(m, &c, &ns, NOW),
                std::slice::from_ref(pod),
                &HashMap::new(),
            )
        };

        // (a) The operator upgrade alone.
        untouched(&adv_on(&old, &pod));

        // (b) Portal adds the JSON: nothing rolls, and the pod learns the JSON hash.
        let both = with(json!({"toml": RECIPE, "json": json_of("a")}));
        let out = adv_on(&both, &pod);
        assert!(out.create.is_empty() && out.delete.is_empty());
        assert_eq!(out.record.len(), 1);
        let pod = recorded(&pod, &out);
        untouched(&adv_on(&both, &pod));

        // (c) Portal stops sending the TOML, and the `profile` that JSON has applied already.
        let only = model(json!({"recipe": {"json": json_of("a")}}));
        untouched(&adv_on(&only, &pod));

        // Real changes roll in each state.
        let changed_toml = format!("{RECIPE}[serve]\nslots = 2\n");
        for m in [
            with(json!({"toml": changed_toml})),
            with(json!({"toml": changed_toml, "json": json_of("b")})),
            model(json!({"recipe": {"json": json_of("b")}})),
        ] {
            assert_eq!(adv_on(&m, &pod).delete.len(), 1, "{}", m["spec"]["recipe"]);
        }
    }

    /// Portal writes the JSON at send time: its bytes may change with no change to the recipe.
    #[test]
    fn json_only_recipes_are_compared_by_what_they_say_not_their_bytes() {
        let (c, ns) = (cluster(), nodes());
        let hf = "kindlingai/demo@0123456789abcdef0123456789abcdef01234567";
        let plain = |slots: u32| {
            format!(
                r#"{{"schema":"2.0.1","kind":"model","model":{{"id":"demo","title":"demo"}},
                "variants":[{{"name":"k","weights":{{"hf":"{hf}"}},"serve":{{"slots":{slots}}}}}]}}"#
            )
        };
        // Other key order, spacing, title and note; the same recipe.
        let reformatted = |slots: u32| {
            format!(
                r#"{{ "variants": [ {{ "note": "n", "serve": {{ "slots": {slots} }}, "name": "k",
                "weights": {{ "hf": "{hf}" }} }} ], "model": {{ "title": "Demo 2", "id": "demo" }},
                "kind": "model", "schema": "2.0.1" }}"#
            )
        };
        assert_ne!(plain(2), reformatted(2));
        let only = |json: String| model(json!({"recipe": {"json": json}}));
        let adv_on = |m: &Value, pod: &Value| {
            adv(
                &run(m, &c, &ns, NOW),
                std::slice::from_ref(pod),
                &HashMap::new(),
            )
        };

        // A pod made from the TOML, which learned the JSON while both were sent, and one made
        // from the JSON alone.
        let toml_model = model(json!({}));
        let from_toml = live(
            &run(&toml_model, &c, &ns, NOW),
            0,
            0,
            1,
            0,
            0,
            "Running",
            true,
            100,
        );
        let both = model(json!({"recipe": {"toml": RECIPE, "json": plain(2)}}));
        let from_toml = recorded(&from_toml, &adv_on(&both, &from_toml));
        let m = only(plain(2));
        let from_json = live(&run(&m, &c, &ns, NOW), 0, 0, 1, 0, 0, "Running", true, 100);

        for pod in [&from_toml, &from_json] {
            untouched(&adv_on(&only(plain(2)), pod));
            untouched(&adv_on(&only(reformatted(2)), pod));
            assert_eq!(adv_on(&only(plain(3)), pod).delete.len(), 1);
            assert_eq!(adv_on(&only(reformatted(3)), pod).delete.len(), 1);
        }
        // Beside the TOML, the JSON's bytes are recorded without rolling anything.
        let reformatted_both = model(json!({"recipe": {"toml": RECIPE, "json": reformatted(2)}}));
        let out = adv_on(&reformatted_both, &from_toml);
        assert!(out.create.is_empty() && out.delete.is_empty());
        let json_hash = mp::json_hash(&plain(2));
        assert_eq!(json_hash, mp::json_hash(&reformatted(2)));
        assert_ne!(json_hash, mp::json_hash(&plain(3)));
    }

    #[test]
    fn a_pod_started_from_json_alone_keeps_its_place_and_rolls_on_change() {
        let (c, ns) = (cluster(), nodes());
        let only = |hf: &str| model(json!({"recipe": {"json": format!("{{\"hf\":\"{hf}\"}}")}}));
        let (m, changed) = (only("a"), only("b"));
        let pod = live(&run(&m, &c, &ns, NOW), 0, 0, 1, 0, 0, "Running", true, 100);
        assert!(pod["metadata"]["annotations"][mp::ANN_RECIPE].is_string());
        untouched(&adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&pod),
            &HashMap::new(),
        ));
        let out = adv(&run(&changed, &c, &ns, NOW), &[pod], &HashMap::new());
        assert_eq!(out.delete.len(), 1);
    }

    #[test]
    fn variants_follow_the_recipe_to_json_without_rolling() {
        let (c, ns) = (cluster(), nodes());
        let (a, b, b2) = ("a".repeat(40), "b".repeat(40), "c".repeat(40));
        let toml = |hf: &str| format!("name = \"clef\"\n[weights]\nhf = \"org/{hf}@{hf}\"\n");
        let json = |hf: &str| format!("{{\"hf\":\"org/{hf}\"}}");
        let spec = |with_toml: bool, with_json: bool, strix: &str| {
            let recipe = |hf: &str| {
                let mut r = json!({});
                if with_toml {
                    r["toml"] = json!(toml(hf));
                }
                if with_json {
                    r["json"] = json!(json(hf));
                }
                r
            };
            json!({
                "metadata": {"name": "clef", "namespace": "ns", "labels": {}},
                "spec": {
                    "recipe": recipe(&a), "memoryBytes": 20_000_000_000u64, "replicas": 2,
                    "placement": {"mode": "Auto"},
                    "variants": [
                        {"name": "clef-spark", "recipe": recipe(&a), "memoryBytes": 20_000_000_000u64},
                        {"name": "clef-strix", "recipe": recipe(strix), "memoryBytes": 25_000_000_000u64},
                    ]
                },
                "status": {"replicas": [
                    {"index": 0, "startSeq": 1, "state": "running", "variant": "clef-spark",
                     "ranks": [{"rank": 0, "node": "a", "pod": "clef-0-0", "instanceId": "id0"}]},
                    {"index": 1, "startSeq": 1, "state": "running", "variant": "clef-strix",
                     "ranks": [{"rank": 0, "node": "b", "pod": "clef-1-0", "instanceId": "id1"}]},
                ]}
            })
        };
        let pods = |m: &Value| -> Vec<Value> {
            let r = run(m, &c, &ns, NOW);
            (0..2)
                .map(|i| {
                    let rep = &m["status"]["replicas"][i];
                    let id = r.recipe_id(Some(rep), None);
                    let mut p = mp::pod(&r.input(&ns[i], Some(rep), &id, i as u32, 0, 1, 0, 0, ""));
                    p["metadata"]["creationTimestamp"] = json!(ts(NOW - 100));
                    p["status"] = json!({"phase": "Running", "podIP": "10.1.1.1",
                        "conditions": [{"type": "Ready", "status": "True"}]});
                    p
                })
                .collect()
        };
        let adv_on = |m: &Value, pods: &[Value]| adv(&run(m, &c, &ns, NOW), pods, &HashMap::new());
        let old = pods(&spec(true, false, &b));

        let out = adv_on(&spec(true, true, &b), &old);
        assert!(out.create.is_empty() && out.delete.is_empty());
        assert_eq!(out.record.len(), 2);
        let old: Vec<Value> = old.iter().map(|p| recorded(p, &out)).collect();
        untouched(&adv_on(&spec(true, true, &b), &old));
        untouched(&adv_on(&spec(false, true, &b), &old));

        // Only the variant whose recipe changed rolls, in either state.
        for m in [spec(true, true, &b2), spec(false, true, &b2)] {
            assert_eq!(
                adv_on(&m, &old).delete,
                vec![("clef-1-0".to_string(), false)]
            );
        }
    }

    #[test]
    fn ha_swap_preserves_successor_variant() {
        let mut c = cluster();
        c["spec"]["rollout"] = json!({"highAvailability": true});
        let ns = nodes();
        let spark_toml = format!(
            "name = \"clef\"\n[weights]\nhf = \"org/a@{}\"\n",
            "a".repeat(40)
        );
        let strix_toml = format!(
            "name = \"clef\"\n[weights]\nhf = \"org/b@{}\"\n",
            "b".repeat(40)
        );
        let mut m = json!({
            "metadata": {"name": "clef", "namespace": "ns", "labels": {}},
            "haEligible": true,
            "spec": {
                "recipe": {"toml": spark_toml},
                "memoryBytes": 20_000_000_000u64,
                "replicas": 1,
                "ranks": 1,
                "startSeq": 1,
                "placement": {"mode": "Auto"},
                "variants": [
                    {"name": "clef-spark", "recipe": {"toml": spark_toml}, "memoryBytes": 20_000_000_000u64},
                    {"name": "clef-strix", "recipe": {"toml": strix_toml}, "memoryBytes": 25_000_000_000u64},
                ]
            },
            "status": {
                "replicas": [{
                    "index": 0, "startSeq": 1, "state": "running", "variant": "clef-spark",
                    "ranks": [{"rank": 0, "node": "a", "pod": "clef-0-0", "instanceId": "id0"}],
                    "next": {
                        "reason": "move", "startSeq": 1, "state": "loading", "variant": "clef-strix",
                        "ranks": [{"rank": 0, "node": "b", "pod": "clef-0-0-b"}]
                    }
                }]
            }
        });
        let r0 = run(&m, &c, &ns, NOW);
        let old_hash = r0.recipe_id(Some(&m["status"]["replicas"][0]), None);
        let mut old_pod = mp::pod(&r0.input(
            &ns[0],
            Some(&m["status"]["replicas"][0]),
            &old_hash,
            0,
            0,
            1,
            0,
            0,
            "",
        ));
        old_pod["status"] = json!({"phase": "Running", "podIP": "10.1.1.1",
            "conditions": [{"type": "Ready", "status": "True"}]});

        let succ_hash = r0.recipe_id(Some(&m["status"]["replicas"][0]["next"]), None);
        let mut succ_pod = mp::pod_named(
            &r0.input(
                &ns[1],
                Some(&m["status"]["replicas"][0]["next"]),
                &succ_hash,
                0,
                0,
                1,
                0,
                0,
                "",
            ),
            Some("clef-0-0-b"),
        );
        succ_pod["status"] = json!({"phase": "Running", "podIP": "10.1.1.2",
            "conditions": [{"type": "Ready", "status": "True"}]});

        // Node a is cordoned so the move is not cancelled.
        let mut ns_cordoned = ns.clone();
        ns_cordoned[0]["spec"] = json!({"schedulable": false});
        let out = adv(
            &run(&m, &c, &ns_cordoned, NOW),
            &[old_pod, succ_pod.clone()],
            &HashMap::new(),
        );
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["variant"], "clef-strix");
        assert_eq!(out.replicas[0]["ranks"][0]["node"], "b");
        assert_eq!(out.replicas[0]["ranks"][0]["pod"], "clef-0-0-b");
        assert!(out.replicas[0]["next"].is_null());
        // Silence unused mut warning if any.
        m["status"]["replicas"] = json!(out.replicas);
        assert_eq!(m["status"]["replicas"][0]["variant"], "clef-strix");

        // Removing the serving replica's variant keeps an HA move alive on a schedulable node.
        let mut move_m = m.clone();
        move_m["spec"]["variants"] = json!([
            {"name": "clef-spark", "recipe": {"toml": spark_toml}, "memoryBytes": 20_000_000_000u64},
        ]);
        move_m["status"]["replicas"][0]["next"] = json!({
            "reason": "move", "startSeq": 1, "state": "pending", "variant": "clef-spark",
            "ranks": [{"rank": 0, "node": "a", "pod": "clef-0-0"}]
        });
        let out = adv(
            &run(&move_m, &c, &ns, NOW + 10),
            &[succ_pod],
            &HashMap::new(),
        );
        assert_eq!(out.create.len(), 1);
        assert_eq!(out.create[0]["metadata"]["name"], "clef-0-0");
        assert_eq!(out.replicas[0]["next"]["variant"], "clef-spark");
    }

    #[test]
    fn ha_fallback_never_recreates_missing_primary_violating_min_tesserax() {
        let mut c = cluster();
        c["spec"]["engine"]["image"] = json!("ghcr.io/kindlingai/tessera:0.8.2");
        let n_a = knode("a", "10.0.0.1", true);
        let mut m = json!({
            "metadata": {
                "name": "m",
                "namespace": "ns",
                "annotations": {"kindlingai.dev/min-tesserax": ">=0.8.5"}
            },
            "spec": {
                "recipe": {"toml": "name = \"m\"\n"},
                "memoryBytes": 20_000_000_000u64,
                "replicas": 1,
                "placement": {"mode": "Auto"},
                "rollout": {"highAvailability": true}
            },
            "status": {
                "replicas": [{
                    "index": 0,
                    "startSeq": 1,
                    "state": "running",
                    "endpoint": "10.1.1.1:8080",
                    "ranks": [{"rank": 0, "node": "a", "pod": "m-0-0", "instanceId": "id0"}]
                }]
            }
        });
        let mut nodes = vec![n_a.clone()];
        let mut models = vec![m.clone()];
        // Placement pass sees stale running status and opens an unplaced HA move successor.
        crate::placement::place(&c, &mut nodes, &mut models, &[], &[], NOW);
        m = models.pop().unwrap();
        assert!(m["status"]["replicas"][0]["next"].is_object());
        assert_eq!(m["status"]["replicas"][0]["next"]["ranks"], json!([]));

        // Reconciliation sees missing primary pod and unplaced next -> must NOT recreate incompatible pod.
        let out = adv(
            &run(&m, &c, std::slice::from_ref(&n_a), NOW),
            &[],
            &HashMap::new(),
        );
        assert!(
            out.create.is_empty(),
            "must not recreate pod violating min_tesserax"
        );
        assert_eq!(out.replicas[0]["state"], "pending");
        assert!(out.replicas[0]["next"].is_null());

        // Subsequent placement pass sees pending state and unplaces the incompatible assignment.
        m["status"]["replicas"] = json!(out.replicas);
        let mut nodes2 = vec![n_a];
        let mut models2 = vec![m];
        crate::placement::place(&c, &mut nodes2, &mut models2, &[], &[], NOW + 1);
        assert_eq!(models2[0]["status"]["replicas"][0]["ranks"], json!([]));
    }

    #[test]
    fn model_card_probe_records_live_companion_ids() {
        let raw = json!({
            "object": "list",
            "data": [
                {
                    "id": "qwen4-35b-a3b-live",
                    "root": "qwen4-35b-a3b-live",
                    "realtime": true,
                    "speech": true,
                    "resident": true,
                    "bytes": 43_000_000_000u64,
                    "load_seconds": 12.5
                },
                {"id": "qwen4-35b-a3b", "root": "qwen4-35b-a3b-live"},
                {"id": "nemotron-3.5-asr-0.6b", "root": "qwen4-35b-a3b-live"},
                {"id": "drama-3", "root": "qwen4-35b-a3b-live"},
                {"id": "drama-3", "root": "qwen4-35b-a3b-live"},
                {"id": "qwen4-35b-a3b-live", "root": "qwen4-35b-a3b-live"},
                {"id": "", "root": "qwen4-35b-a3b-live"},
                {"id": "missing-root"},
                {"id": "bad-root", "root": 123},
                {"id": "other-model", "root": "other-root"}
            ]
        });
        let parsed = parse_model_card(&raw, MAX_MODEL_CARD_BYTES).expect("parsed live card");
        let card = parsed.card.as_ref().expect("non-empty card");
        assert_eq!(
            card["companion_models"],
            json!(["qwen4-35b-a3b", "nemotron-3.5-asr-0.6b", "drama-3"])
        );
        assert!(card.get("resident").is_none());

        let volatile_only = json!({
            "object": "list",
            "data": [
                {"resident": true, "bytes": 1234u64, "load_seconds": 1.0},
                {"id": "stray", "root": "demo"}
            ]
        });
        let parsed_volatile =
            parse_model_card(&volatile_only, MAX_MODEL_CARD_BYTES).expect("metrics preserved");
        assert!(parsed_volatile.card.is_none());
        assert_eq!(parsed_volatile.bytes, 1234);

        let single = json!({"object": "list", "data": [{"id": "demo", "max_model_len": 8192}]});
        let card = parse_model_card(&single, MAX_MODEL_CARD_BYTES)
            .expect("parsed single card")
            .card
            .expect("non-empty card");
        assert!(card.get("companion_models").is_none());
    }

    #[test]
    fn model_card_probe_extracts_persists_sanitized_and_clears_when_not_running() {
        let raw = json!({
            "object": "list",
            "data": [{
                "id": "demo",
                "object": "model",
                "owned_by": "tessera",
                "max_model_len": 32768,
                "context_length": 32768,
                "vision": true,
                "default_sampling": {"temperature": 0.7},
                "resident": true,
                "bytes": 4_200_000_000u64,
                "load_seconds": 3.25,
                "loads": 1
            }]
        });
        let parsed = parse_model_card(&raw, MAX_MODEL_CARD_BYTES).expect("parsed card");
        assert_eq!(parsed.load_seconds, Some(3.25));
        assert_eq!(parsed.bytes, 4_200_000_000);
        let card = parsed.card.as_ref().expect("non-empty card");
        assert_eq!(card["max_model_len"], 32768);
        assert_eq!(card["context_length"], 32768);
        assert_eq!(card["vision"], true);
        assert_eq!(card["default_sampling"]["temperature"], 0.7);
        for stripped in ["resident", "bytes", "load_seconds", "loads"] {
            assert!(
                card.get(stripped).is_none(),
                "{stripped} should be stripped"
            );
        }

        let (c, ns, mut m) = (cluster(), nodes(), model(json!({})));
        let r = run(&m, &c, &ns, NOW);
        let pod = live(&r, 0, 0, 1, 0, 0, "Running", true, 100);

        // Fresh running pod: persists loadSeconds, residentBytes, sanitized modelCard and source.
        let obs = HashMap::from([(
            "demo-0-0".into(),
            Obs {
                health: Health::Ok,
                card: Some(parsed),
                tail: None,
            },
        )]);
        let out = adv(&r, std::slice::from_ref(&pod), &obs);
        let rep = &out.replicas[0];
        assert_eq!(rep["state"], "running");
        assert_eq!(rep["ranks"][0]["residentBytes"], 4_200_000_000u64);
        assert_eq!(rep["ranks"][0]["loadSeconds"], 3.25);
        assert_eq!(rep["modelCard"]["max_model_len"], 32768);
        assert_eq!(rep["modelCardSource"], pod_card_key(&pod));
        assert!(rep["modelCard"].get("resident").is_none());
        assert!(rep["modelCard"].get("bytes").is_none());
        assert!(rep["modelCard"].get("load_seconds").is_none());
        assert!(rep["modelCard"].get("loads").is_none());

        // Smooth upgrade: already-running pod with loadSeconds but missing modelCard is probed once.
        let mut upgraded = m.clone();
        upgraded["status"] = json!({"replicas": [{
            "index": 0, "startSeq": 1, "state": "running", "endpoint": "10.1.1.1:8080",
            "ranks": [{"rank": 0, "node": "a", "pod": "demo-0-0", "instanceId": "keep12345678",
                       "state": "running", "residentBytes": 1234, "loadSeconds": 1.5}]
        }]});
        assert!(!card_recorded(&upgraded, &pod));
        let upgraded_out = adv(
            &run(&upgraded, &c, &ns, NOW),
            std::slice::from_ref(&pod),
            &obs,
        );
        assert_eq!(upgraded_out.replicas[0]["ranks"][0]["loadSeconds"], 1.5);
        assert_eq!(
            upgraded_out.replicas[0]["modelCard"]["max_model_len"],
            32768
        );
        assert_eq!(
            upgraded_out.replicas[0]["modelCardSource"],
            pod_card_key(&pod)
        );
        upgraded["status"]["replicas"] = Value::Array(upgraded_out.replicas);
        assert!(card_recorded(&upgraded, &pod));

        // Subsequent running pass without a new probe preserves modelCard and modelCardSource.
        m["status"] = json!({"replicas": out.replicas});
        assert!(card_recorded(&m, &pod));
        let kept = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&pod),
            &HashMap::new(),
        );
        assert_eq!(kept.replicas[0]["modelCard"]["max_model_len"], 32768);
        assert_eq!(kept.replicas[0]["modelCardSource"], pod_card_key(&pod));

        // Transitioning out of running clears modelCard and modelCardSource alongside load metrics.
        let mut loading = pod.clone();
        loading["status"]["conditions"][0]["status"] = json!("False");
        let cleared = adv(&run(&m, &c, &ns, NOW), &[loading], &HashMap::new());
        assert_eq!(cleared.replicas[0]["state"], "fetching");
        assert!(cleared.replicas[0].get("modelCard").is_none());
        assert!(cleared.replicas[0].get("modelCardSource").is_none());
        assert!(
            cleared.replicas[0]["ranks"][0]
                .get("residentBytes")
                .is_none()
        );
        assert!(cleared.replicas[0]["ranks"][0].get("loadSeconds").is_none());
    }

    #[test]
    fn model_card_rejects_oversized_and_empty_cards_while_preserving_load_metrics() {
        let (c, ns, m) = (cluster(), nodes(), model(json!({})));
        let r = run(&m, &c, &ns, NOW);
        let pod = live(&r, 0, 0, 1, 0, 0, "Running", true, 100);

        // 1. Oversized card is rejected while load_seconds and bytes are preserved.
        assert_eq!(max_model_card_bytes(1), MAX_MODEL_CARD_BYTES);
        assert_eq!(max_model_card_bytes(16), 8 * 1024);
        let huge = json!({
            "object": "list",
            "data": [{
                "id": "demo",
                "blob": "x".repeat(MAX_MODEL_CARD_BYTES + 128),
                "resident": true,
                "bytes": 9_876_543_210u64,
                "load_seconds": 4.75,
                "loads": 1
            }]
        });
        let oversized = parse_model_card(&huge, MAX_MODEL_CARD_BYTES).expect("metrics preserved");
        assert_eq!(oversized.load_seconds, Some(4.75));
        assert_eq!(oversized.bytes, 9_876_543_210);
        assert!(oversized.card.is_none());

        let obs = HashMap::from([(
            "demo-0-0".into(),
            Obs {
                health: Health::Ok,
                card: Some(oversized),
                tail: None,
            },
        )]);
        let out = adv(&r, std::slice::from_ref(&pod), &obs);
        let rep = &out.replicas[0];
        assert_eq!(rep["ranks"][0]["residentBytes"], 9_876_543_210u64);
        assert_eq!(rep["ranks"][0]["loadSeconds"], 4.75);
        assert!(rep.get("modelCard").is_none());
        assert_eq!(
            rep["modelCardSource"],
            rejected_card_source(&pod_card_key(&pod), MAX_MODEL_CARD_BYTES)
        );
        // Oversized rejection records the pod incarnation + cap so probes do not loop.
        let mut m_over = m.clone();
        m_over["status"] = json!({"replicas": out.replicas});
        assert!(card_recorded(&m_over, &pod));
        // A container restart after an oversized rejection still invalidates stale load metrics.
        let mut restarted_over = pod.clone();
        restarted_over["status"]["containerStatuses"] = json!([{
            "name": "tessera",
            "containerID": "containerd://restarted-after-over",
            "restartCount": 1
        }]);
        assert!(!card_recorded(&m_over, &restarted_over));
        let cleared_over = adv(
            &run(&m_over, &c, &ns, NOW),
            &[restarted_over],
            &HashMap::new(),
        );
        assert!(
            cleared_over.replicas[0]["ranks"][0]
                .get("loadSeconds")
                .is_none()
        );
        assert!(cleared_over.replicas[0].get("modelCardSource").is_none());

        // 2. Empty sanitized card `{}` is treated as None (not persisted) while preserving metrics
        // and recording the pod incarnation so probes do not repeat every reconcile.
        let empty_raw = json!({
            "object": "list",
            "data": [{
                "resident": true,
                "bytes": 1_234_567u64,
                "load_seconds": 1.25,
                "loads": 1
            }]
        });
        let empty_parsed = parse_model_card(&empty_raw, MAX_MODEL_CARD_BYTES).expect("metrics");
        assert_eq!(empty_parsed.load_seconds, Some(1.25));
        assert_eq!(empty_parsed.bytes, 1_234_567);
        assert!(empty_parsed.card.is_none());

        let obs_empty = HashMap::from([(
            "demo-0-0".into(),
            Obs {
                health: Health::Ok,
                card: Some(empty_parsed),
                tail: None,
            },
        )]);
        let out_empty = adv(&r, std::slice::from_ref(&pod), &obs_empty);
        assert_eq!(
            out_empty.replicas[0]["ranks"][0]["residentBytes"],
            1_234_567u64
        );
        assert_eq!(out_empty.replicas[0]["ranks"][0]["loadSeconds"], 1.25);
        assert!(out_empty.replicas[0].get("modelCard").is_none());
        assert_eq!(out_empty.replicas[0]["modelCardSource"], pod_card_key(&pod));

        let mut m_empty = m.clone();
        m_empty["status"] = json!({"replicas": out_empty.replicas});
        assert!(card_recorded(&m_empty, &pod));

        // 3. Scale-up from 8 -> 16 replicas prunes retained 12 KiB cards exceeding the new 8 KiB
        // budget even with no probe observation; scaling back down to 8 re-enables probing.
        let medium = parse_model_card(
            &json!({"object": "list", "data": [{"blob": "y".repeat(12 * 1024)}]}),
            max_model_card_bytes(8),
        )
        .expect("fits at 8 replicas");
        assert!(medium.card.is_some());
        let mut m_scale = model(json!({"spec": {"replicas": 8}}));
        let out_8 = adv(
            &run(&m_scale, &c, &ns, NOW),
            std::slice::from_ref(&pod),
            &HashMap::from([(
                "demo-0-0".into(),
                Obs {
                    health: Health::Ok,
                    card: Some(medium),
                    tail: None,
                },
            )]),
        );
        assert!(out_8.replicas[0].get("modelCard").is_some());
        m_scale["spec"]["replicas"] = json!(16);
        m_scale["status"] = json!({"replicas": out_8.replicas});
        let out_16 = adv(
            &run(&m_scale, &c, &ns, NOW),
            std::slice::from_ref(&pod),
            &HashMap::new(),
        );
        assert!(out_16.replicas[0].get("modelCard").is_none());
        assert_eq!(
            out_16.replicas[0]["modelCardSource"],
            rejected_card_source(&pod_card_key(&pod), max_model_card_bytes(16))
        );
        m_scale["status"] = json!({"replicas": out_16.replicas});
        assert!(card_recorded(&m_scale, &pod));
        m_scale["spec"]["replicas"] = json!(8);
        assert!(!card_recorded(&m_scale, &pod));

        // 4. Valid non-empty card without load_seconds still marks card_recorded so probing stops.
        let no_metrics = parse_model_card(
            &json!({"object": "list", "data": [{"max_model_len": 8192}]}),
            MAX_MODEL_CARD_BYTES,
        )
        .expect("card");
        assert_eq!(no_metrics.load_seconds, None);
        assert!(no_metrics.card.is_some());
        let obs_no_metrics = HashMap::from([(
            "demo-0-0".into(),
            Obs {
                health: Health::Ok,
                card: Some(no_metrics),
                tail: None,
            },
        )]);
        let out_no_metrics = adv(&r, std::slice::from_ref(&pod), &obs_no_metrics);
        assert!(
            out_no_metrics.replicas[0]["ranks"][0]
                .get("loadSeconds")
                .is_none()
        );
        assert_eq!(
            out_no_metrics.replicas[0]["modelCard"]["max_model_len"],
            8192
        );
        let mut m_no_metrics = m;
        m_no_metrics["status"] = json!({"replicas": out_no_metrics.replicas});
        assert!(card_recorded(&m_no_metrics, &pod));
    }

    #[test]
    fn model_card_reprobes_and_replaces_stale_card_on_uid_change_or_container_restart() {
        let (c, ns, mut m) = (cluster(), nodes(), model(json!({})));
        let r = run(&m, &c, &ns, NOW);
        let mut pod = live(&r, 0, 0, 1, 0, 0, "Running", true, 100);
        pod["metadata"]["uid"] = json!("pod-uid-1");
        pod["status"]["containerStatuses"] = json!([{
            "name": "tessera",
            "containerID": "containerd://cid-1",
            "restartCount": 0
        }]);

        let first = parse_model_card(
            &json!({"data": [{"max_model_len": 32768, "vision": true, "bytes": 1000, "load_seconds": 2.0}]}),
            MAX_MODEL_CARD_BYTES,
        )
        .unwrap();
        let out1 = adv(
            &r,
            std::slice::from_ref(&pod),
            &HashMap::from([(
                "demo-0-0".into(),
                Obs {
                    health: Health::Ok,
                    card: Some(first),
                    tail: None,
                },
            )]),
        );
        m["status"] = json!({"replicas": out1.replicas});
        assert!(card_recorded(&m, &pod));
        assert_eq!(m["status"]["replicas"][0]["modelCard"]["vision"], true);

        // 1. In-place tessera container restart invalidates card_recorded and replaces stale fields.
        let mut restarted = pod.clone();
        restarted["status"]["containerStatuses"][0]["restartCount"] = json!(1);
        restarted["status"]["containerStatuses"][0]["containerID"] = json!("containerd://cid-2");
        assert!(!card_recorded(&m, &restarted));

        let second = parse_model_card(
            &json!({"data": [{"max_model_len": 16384, "bytes": 2000, "load_seconds": 3.5}]}),
            MAX_MODEL_CARD_BYTES,
        )
        .unwrap();
        let out2 = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&restarted),
            &HashMap::from([(
                "demo-0-0".into(),
                Obs {
                    health: Health::Ok,
                    card: Some(second),
                    tail: None,
                },
            )]),
        );
        let rep2 = &out2.replicas[0];
        assert_eq!(rep2["modelCard"]["max_model_len"], 16384);
        assert!(rep2["modelCard"].get("vision").is_none());
        assert_eq!(rep2["modelCardSource"], pod_card_key(&restarted));
        assert_eq!(rep2["ranks"][0]["residentBytes"], 2000);
        assert_eq!(rep2["ranks"][0]["loadSeconds"], 3.5);
        m["status"] = json!({"replicas": out2.replicas});
        assert!(card_recorded(&m, &restarted));

        // 2. Same-name pod recreation (new UID) invalidates card_recorded; a failed probe clears
        // stale fields instead of keeping the old incarnation's card.
        let mut recreated = restarted.clone();
        recreated["metadata"]["uid"] = json!("pod-uid-2");
        recreated["status"]["containerStatuses"][0]["restartCount"] = json!(0);
        recreated["status"]["containerStatuses"][0]["containerID"] = json!("containerd://cid-3");
        assert!(!card_recorded(&m, &recreated));

        let out_failed = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&recreated),
            &HashMap::new(),
        );
        assert!(out_failed.replicas[0].get("modelCard").is_none());
        assert!(out_failed.replicas[0].get("modelCardSource").is_none());
        assert!(
            out_failed.replicas[0]["ranks"][0]
                .get("loadSeconds")
                .is_none()
        );

        // Subsequent successful probe records the recreated pod's card.
        let third = parse_model_card(
            &json!({"data": [{"max_model_len": 65536, "bytes": 3000, "load_seconds": 4.0}]}),
            MAX_MODEL_CARD_BYTES,
        )
        .unwrap();
        let out3 = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&recreated),
            &HashMap::from([(
                "demo-0-0".into(),
                Obs {
                    health: Health::Ok,
                    card: Some(third),
                    tail: None,
                },
            )]),
        );
        assert_eq!(out3.replicas[0]["modelCard"]["max_model_len"], 65536);
        assert_eq!(
            out3.replicas[0]["modelCardSource"],
            pod_card_key(&recreated)
        );
        m["status"] = json!({"replicas": out3.replicas});
        assert!(card_recorded(&m, &recreated));
    }

    #[tokio::test]
    async fn read_bounded_json_enforces_response_size_cap() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn serve_once(body: String, send_content_length: bool) -> String {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut req_buf = [0u8; 512];
                let _ = sock.read(&mut req_buf).await;
                let resp = if send_content_length {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{}",
                        body
                    )
                };
                let _ = sock.write_all(resp.as_bytes()).await;
            });
            format!("http://{addr}/v1/models")
        }

        let client = reqwest::Client::new();
        let small = json!({"data": [{"id": "ok"}]}).to_string();
        let url_ok = serve_once(small, true).await;
        let resp_ok = client.get(url_ok).send().await.unwrap();
        let parsed = read_bounded_json(resp_ok, 1024).await;
        assert_eq!(parsed.unwrap()["data"][0]["id"], "ok");

        let huge = json!({"data": [{"blob": "a".repeat(2048)}]}).to_string();
        // Rejected via Content-Length header.
        let url_cl = serve_once(huge.clone(), true).await;
        let resp_cl = client.get(url_cl).send().await.unwrap();
        assert!(read_bounded_json(resp_cl, 1024).await.is_none());

        // Rejected via streaming chunk cap when Content-Length is omitted.
        let url_stream = serve_once(huge, false).await;
        let resp_stream = client.get(url_stream).send().await.unwrap();
        assert!(read_bounded_json(resp_stream, 1024).await.is_none());
    }

    fn make_crashed(p: &mut Value, line: &str) {
        p["status"] = json!({
            "phase": "Running",
            "podIP": "10.1.1.1",
            "conditions": [{"type": "Ready", "status": "False"}],
            "containerStatuses": [{
                "name": "tessera",
                "restartCount": CRASH_RESTARTS,
                "lastState": {"terminated": {
                    "finishedAt": ts(NOW - 10),
                    "message": format!("booting\n{line}\n")
                }}
            }]
        });
    }

    fn make_running(p: &mut Value) {
        p["metadata"]["creationTimestamp"] = json!(ts(NOW - 100));
        p["status"] = json!({
            "phase": "Running",
            "podIP": "10.1.1.1",
            "conditions": [{"type": "Ready", "status": "True"}]
        });
    }

    #[test]
    fn single_node_falls_back_to_good_image_and_retries_on_new_image_or_start_seq() {
        let (mut c, ns, mut m) = (cluster(), nodes(), model(json!({})));
        c["spec"]["engine"]["image"] = json!("tessera:a");

        // 1. Running on A records goodImage from the pod.
        let pod_a = live(&run(&m, &c, &ns, NOW), 0, 0, 1, 0, 0, "Running", true, 100);
        let out = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&pod_a),
            &HashMap::new(),
        );
        assert_eq!(out.replicas[0]["state"], "running");
        assert_eq!(out.replicas[0]["goodImage"], "tessera:a");
        assert!(out.replicas[0].get("blocked").is_none());
        m["status"] = finished(&m, &mp::image(&m, &c), out.replicas, 1, None);
        assert!(
            array(&m["status"]["conditions"])
                .iter()
                .all(|x| x["type"] != "RolloutBlocked")
        );

        // 2. Image changes to B while held by a closed maintenance window: goodImage stays A (pod, not spec).
        c["spec"]["engine"]["image"] = json!("tessera:b");
        c["spec"]["_maintenance"] = json!({"open": false, "nextStart": "2026-06-20T02:00:00Z"});
        let held_out = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&pod_a),
            &HashMap::new(),
        );
        assert_eq!(held_out.replicas[0]["goodImage"], "tessera:a");
        assert!(held_out.delete.is_empty());

        // 3. Window opens: pod A is deleted to roll to B, then pod B is created and crashes.
        c["spec"]["_maintenance"] = json!({"open": true, "nextStart": "2026-06-20T02:00:00Z"});
        let roll_out = adv(&run(&m, &c, &ns, NOW), &[pod_a], &HashMap::new());
        assert_eq!(roll_out.delete, vec![("demo-0-0".into(), false)]);
        m["status"] = finished(&m, &mp::image(&m, &c), roll_out.replicas, 1, None);

        let create_b = adv(&run(&m, &c, &ns, NOW), &[], &HashMap::new());
        assert_eq!(create_b.create.len(), 1);
        let mut pod_b = create_b.create[0].clone();
        assert_eq!(pod_b["spec"]["containers"][0]["image"], "tessera:b");
        m["status"] = finished(&m, &mp::image(&m, &c), create_b.replicas, 1, None);

        make_crashed(&mut pod_b, "unsupported kernel");
        let blocked_out = adv(&run(&m, &c, &ns, NOW), &[pod_b], &HashMap::new());
        let rep = &blocked_out.replicas[0];
        assert_eq!(rep["state"], "pending");
        assert!(rep.get("reason").is_none());
        assert_eq!(rep["attempts"], 0);
        assert!(rep.get("retryAt").is_none());
        assert_eq!(rep["goodImage"], "tessera:a");
        assert_eq!(rep["blocked"]["image"], "tessera:b");
        assert_eq!(
            rep["blocked"]["message"],
            "the engine keeps crashing: unsupported kernel"
        );
        assert_eq!(blocked_out.delete, vec![("demo-0-0".into(), false)]);
        assert!(blocked_out.create.is_empty());
        let msg = rep["message"].as_str().unwrap();
        assert!(
            msg.contains("tessera:a")
                && msg.contains("tessera:b")
                && msg.contains("unsupported kernel"),
            "unexpected message: {msg}"
        );

        m["status"] = finished(&m, &mp::image(&m, &c), blocked_out.replicas, 1, None);
        let cond = array(&m["status"]["conditions"])
            .iter()
            .find(|x| x["type"] == "RolloutBlocked")
            .cloned()
            .expect("RolloutBlocked condition must appear");
        assert_eq!(cond["status"], "True");
        assert!(cond["message"].as_str().unwrap().contains("tessera:b"));

        // 4. Next pass creates a pod with image A.
        let fallback_out = adv(&run(&m, &c, &ns, NOW), &[], &HashMap::new());
        assert_eq!(fallback_out.create.len(), 1);
        let mut pod_a_back = fallback_out.create[0].clone();
        assert_eq!(pod_a_back["spec"]["containers"][0]["image"], "tessera:a");
        m["status"] = finished(&m, &mp::image(&m, &c), fallback_out.replicas, 1, None);

        // 5. Once running on A, further passes keep A without treating it as outdated.
        make_running(&mut pod_a_back);
        for _ in 0..3 {
            let steady = adv(
                &run(&m, &c, &ns, NOW),
                std::slice::from_ref(&pod_a_back),
                &HashMap::new(),
            );
            assert!(steady.delete.is_empty() && steady.create.is_empty());
            assert_eq!(steady.replicas[0]["state"], "running");
            assert_eq!(steady.replicas[0]["goodImage"], "tessera:a");
            let msg = steady.replicas[0]["message"].as_str().unwrap();
            assert!(
                msg.contains("tessera:a")
                    && msg.contains("tessera:b")
                    && msg.contains("unsupported kernel")
            );
            m["status"] = finished(&m, &mp::image(&m, &c), steady.replicas, 1, None);
            assert!(
                array(&m["status"]["conditions"])
                    .iter()
                    .any(|x| x["type"] == "RolloutBlocked" && x["status"] == "True")
            );
        }

        // 6a. Changing the wanted image to C clears the block and rolls to C.
        let mut m_c = m.clone();
        let mut c_c = c.clone();
        c_c["spec"]["engine"]["image"] = json!("tessera:c");
        let roll_c = adv(
            &run(&m_c, &c_c, &ns, NOW),
            std::slice::from_ref(&pod_a_back),
            &HashMap::new(),
        );
        assert_eq!(roll_c.delete, vec![("demo-0-0".into(), false)]);
        m_c["status"] = finished(&m_c, &mp::image(&m_c, &c_c), roll_c.replicas, 1, None);
        assert!(
            array(&m_c["status"]["conditions"])
                .iter()
                .all(|x| x["type"] != "RolloutBlocked")
        );
        let create_c = adv(&run(&m_c, &c_c, &ns, NOW), &[], &HashMap::new());
        assert_eq!(create_c.create.len(), 1);
        assert_eq!(
            create_c.create[0]["spec"]["containers"][0]["image"],
            "tessera:c"
        );
        let mut pod_c = create_c.create[0].clone();
        make_running(&mut pod_c);
        m_c["status"] = finished(&m_c, &mp::image(&m_c, &c_c), create_c.replicas, 1, None);
        let run_c = adv(&run(&m_c, &c_c, &ns, NOW), &[pod_c], &HashMap::new());
        assert_eq!(run_c.replicas[0]["goodImage"], "tessera:c");
        assert!(run_c.replicas[0].get("blocked").is_none());
        assert!(run_c.replicas[0].get("message").is_none());

        // 6b. Raising startSeq clears blocked (keeping goodImage) and tries B again.
        m["spec"]["startSeq"] = json!(2);
        let retry_seq = adv(&run(&m, &c, &ns, NOW), &[pod_a_back], &HashMap::new());
        assert_eq!(retry_seq.delete, vec![("demo-0-0".into(), false)]);
        assert_eq!(retry_seq.replicas[0]["goodImage"], "tessera:a");
        assert!(retry_seq.replicas[0].get("blocked").is_none());
        m["status"] = finished(&m, &mp::image(&m, &c), retry_seq.replicas, 1, None);
        assert!(
            array(&m["status"]["conditions"])
                .iter()
                .all(|x| x["type"] != "RolloutBlocked")
        );
        let retry_create = adv(&run(&m, &c, &ns, NOW), &[], &HashMap::new());
        assert_eq!(retry_create.create.len(), 1);
        assert_eq!(
            retry_create.create[0]["spec"]["containers"][0]["image"],
            "tessera:b"
        );
    }

    #[test]
    fn multi_node_falls_back_to_good_image_after_max_attempts() {
        let (mut c, ns) = (cluster(), nodes());
        c["spec"]["engine"]["image"] = json!("tessera:a");
        let mut m = model(json!({"ranks": 2, "placement": {"nodes": [["a", "b"]]}}));

        // Running on A records goodImage.
        let r_a = run(&m, &c, &ns, NOW);
        let p0_a = live(&r_a, 0, 0, 2, 0, 29500, "Running", true, 100);
        let p1_a = live(&r_a, 0, 1, 2, 0, 29500, "Running", true, 100);
        let out_a = adv(&r_a, &[p0_a, p1_a], &HashMap::new());
        assert_eq!(out_a.replicas[0]["state"], "running");
        assert_eq!(out_a.replicas[0]["goodImage"], "tessera:a");
        m["status"] = finished(&m, &mp::image(&m, &c), out_a.replicas, 2, None);

        // Roll to B; after MAX_ATTEMPTS, rank 1 exits -> blocked, attempts & retryAt reset, pods deleted.
        c["spec"]["engine"]["image"] = json!("tessera:b");
        m["status"]["replicas"][0]["attempts"] = json!(MAX_ATTEMPTS);
        m["status"]["replicas"][0]["retryAt"] = json!(ts(NOW - 5));
        let r_b = run(&m, &c, &ns, NOW);
        let p0_b = live(&r_b, 0, 0, 2, MAX_ATTEMPTS, 29500, "Running", false, 30);
        let mut p1_b = live(&r_b, 0, 1, 2, MAX_ATTEMPTS, 29500, "Failed", false, 30);
        p1_b["status"]["containerStatuses"] = json!([{
            "name": "tessera",
            "state": {"terminated": {
                "finishedAt": ts(NOW - 2),
                "message": "rdma handshake failed\n"
            }}
        }]);
        let blocked_out = adv(&r_b, &[p0_b, p1_b], &HashMap::new());
        let rep = &blocked_out.replicas[0];
        assert_eq!(rep["state"], "pending");
        assert!(rep.get("reason").is_none());
        assert_eq!(rep["attempts"], 0);
        assert!(rep.get("retryAt").is_none());
        assert_eq!(rep["goodImage"], "tessera:a");
        assert_eq!(rep["blocked"]["image"], "tessera:b");
        assert_eq!(
            rep["blocked"]["message"],
            "a rank kept exiting: rdma handshake failed"
        );
        assert_eq!(blocked_out.delete.len(), 2);
        assert!(blocked_out.create.is_empty());
        m["status"] = finished(&m, &mp::image(&m, &c), blocked_out.replicas, 2, None);
        assert!(
            array(&m["status"]["conditions"])
                .iter()
                .any(|x| x["type"] == "RolloutBlocked" && x["status"] == "True")
        );

        // Next pass immediately creates both rank pods with image A and attempt 0.
        let create_a = adv(&run(&m, &c, &ns, NOW), &[], &HashMap::new());
        assert_eq!(create_a.create.len(), 2);
        for p in &create_a.create {
            assert_eq!(p["spec"]["containers"][0]["image"], "tessera:a");
            assert_eq!(ann(p, mp::ANN_ATTEMPT), Some("0"));
        }
        let mut back_pods = create_a.create;
        for p in &mut back_pods {
            make_running(p);
        }
        m["status"] = finished(&m, &mp::image(&m, &c), create_a.replicas, 2, None);

        // Further passes keep the multi-node replica running on A without treating it as outdated.
        let steady = adv(&run(&m, &c, &ns, NOW), &back_pods, &HashMap::new());
        assert!(steady.delete.is_empty() && steady.create.is_empty());
        assert_eq!(steady.replicas[0]["state"], "running");
        assert_eq!(steady.replicas[0]["goodImage"], "tessera:a");
        assert!(
            steady.replicas[0]["message"]
                .as_str()
                .unwrap()
                .contains("rdma handshake failed")
        );
    }

    #[test]
    fn blocked_replica_keeps_sibling_replicas_from_rolling_into_bad_image() {
        let (mut c, ns) = (cluster(), nodes());
        c["spec"]["engine"]["image"] = json!("tessera:a");
        let mut m = model(json!({"replicas": 2, "placement": {"nodes": [["a"], ["b"]]}}));

        // Both replicas running on A.
        let r_a = run(&m, &c, &ns, NOW);
        let p0_a = live(&r_a, 0, 0, 1, 0, 0, "Running", true, 100);
        let p1_a = live(&r_a, 1, 0, 1, 0, 0, "Running", true, 100);
        let out_a = adv(&r_a, &[p0_a.clone(), p1_a.clone()], &HashMap::new());
        assert_eq!(out_a.replicas[0]["goodImage"], "tessera:a");
        assert_eq!(out_a.replicas[1]["goodImage"], "tessera:a");
        m["status"] = finished(&m, &mp::image(&m, &c), out_a.replicas, 1, None);

        // Image changes to B: replica 0 rolls first, replica 1 stays running on A.
        c["spec"]["engine"]["image"] = json!("tessera:b");
        let roll0 = adv(
            &run(&m, &c, &ns, NOW),
            &[p0_a, p1_a.clone()],
            &HashMap::new(),
        );
        assert_eq!(roll0.delete, vec![("demo-0-0".into(), false)]);
        m["status"] = finished(&m, &mp::image(&m, &c), roll0.replicas, 1, None);

        let create_b = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&p1_a),
            &HashMap::new(),
        );
        assert_eq!(create_b.create.len(), 1);
        let mut p0_b = create_b.create[0].clone();
        assert_eq!(p0_b["spec"]["containers"][0]["image"], "tessera:b");
        m["status"] = finished(&m, &mp::image(&m, &c), create_b.replicas, 1, None);

        // Replica 0 crashes on B -> blocked; replica 1 is untouched.
        make_crashed(&mut p0_b, "bad weights");
        let blocked = adv(
            &run(&m, &c, &ns, NOW),
            &[p0_b, p1_a.clone()],
            &HashMap::new(),
        );
        assert_eq!(blocked.delete, vec![("demo-0-0".into(), false)]);
        assert_eq!(blocked.replicas[0]["blocked"]["image"], "tessera:b");
        assert_eq!(blocked.replicas[1]["state"], "running");
        m["status"] = finished(&m, &mp::image(&m, &c), blocked.replicas, 1, None);

        // Replica 0 recreates on A and becomes running; replica 1 is NEVER rolled into B.
        let back0 = adv(
            &run(&m, &c, &ns, NOW),
            std::slice::from_ref(&p1_a),
            &HashMap::new(),
        );
        assert!(back0.delete.is_empty());
        assert_eq!(back0.create.len(), 1);
        let mut p0_back = back0.create[0].clone();
        assert_eq!(p0_back["spec"]["containers"][0]["image"], "tessera:a");
        make_running(&mut p0_back);
        m["status"] = finished(&m, &mp::image(&m, &c), back0.replicas, 1, None);

        for _ in 0..3 {
            let steady = adv(
                &run(&m, &c, &ns, NOW),
                &[p0_back.clone(), p1_a.clone()],
                &HashMap::new(),
            );
            assert!(steady.delete.is_empty() && steady.create.is_empty());
            assert_eq!(steady.replicas[0]["state"], "running");
            assert_eq!(steady.replicas[1]["state"], "running");
            assert!(
                steady.replicas[1]["message"]
                    .as_str()
                    .unwrap()
                    .contains("tessera:a")
            );
            m["status"] = finished(&m, &mp::image(&m, &c), steady.replicas, 1, None);
        }

        // Another update still reaches every replica while the block applies.
        c["spec"]["imagePullSecrets"] = json!([{"name": "registry"}]);
        let mut pods = vec![p0_back, p1_a];
        let mut rolled = vec![];
        for _ in 0..8 {
            let out = adv(&run(&m, &c, &ns, NOW), &pods, &HashMap::new());
            pods.retain(|p| out.delete.iter().all(|(gone, _)| gone != name(p)));
            rolled.extend(out.delete.into_iter().map(|(gone, _)| gone));
            for mut p in out.create {
                assert_eq!(p["spec"]["containers"][0]["image"], "tessera:a");
                make_running(&mut p);
                pods.push(p);
            }
            m["status"] = finished(&m, &mp::image(&m, &c), out.replicas, 1, None);
        }
        assert_eq!(rolled, ["demo-0-0", "demo-1-0"]);
    }

    #[test]
    fn an_update_falls_back_from_an_image_that_cannot_be_pulled() {
        for ranks in [1, 2] {
            // The status is from an operator that did not record images, and the update is already wanted.
            let (mut c, ns) = (cluster(), nodes());
            let on = &["a", "b"][..ranks as usize];
            let mut m = model(json!({"ranks": ranks, "placement": {"nodes": [on]}}));
            let old = |k| {
                let mut p = live(
                    &run(&m, &c, &ns, NOW),
                    0,
                    k,
                    ranks,
                    0,
                    29500,
                    "Running",
                    true,
                    100,
                );
                p["metadata"]["annotations"]
                    .as_object_mut()
                    .unwrap()
                    .remove(mp::ANN_IMAGE);
                p
            };
            let mut pods: Vec<Value> = (0..ranks).map(old).collect();
            c["spec"]["engine"]["image"] = json!("tessera:2");
            for _ in 0..2 {
                let out = adv(&run(&m, &c, &ns, NOW), &pods, &HashMap::new());
                assert_eq!(out.replicas[0]["goodImage"], "tessera:1");
                pods = out.create;
                m["status"] = finished(&m, "tessera:2", out.replicas, ranks, None);
            }
            assert_eq!(pods.len(), ranks as usize);
            for p in &mut pods {
                p["spec"]["containers"][0]["image"] = json!("mirror/tessera@sha256:2");
                p["metadata"]["creationTimestamp"] = json!(ts(NOW));
                p["status"] = json!({"phase": "Pending", "containerStatuses": [{"name": "tessera",
                    "state": {"waiting": {"reason": "ImagePullBackOff", "message": "not found"}}}]});
            }
            let early = adv(&run(&m, &c, &ns, NOW + 60), &pods, &HashMap::new());
            assert!(early.delete.is_empty() && early.replicas[0].get("blocked").is_none());
            m["status"] = finished(&m, "tessera:2", early.replicas, ranks, None);

            let late = adv(
                &run(&m, &c, &ns, NOW + PULL_FAIL_SECS),
                &pods,
                &HashMap::new(),
            );
            assert_eq!(late.delete.len(), ranks as usize);
            assert_eq!(late.replicas[0]["blocked"]["image"], "tessera:2");
            assert_eq!(
                late.replicas[0]["message"],
                "tessera:2 failed to start, using tessera:1: Image pull failed (ImagePullBackOff): not found"
            );
            m["status"] = finished(&m, "tessera:2", late.replicas, ranks, None);
            let back = adv(
                &run(&m, &c, &ns, NOW + PULL_FAIL_SECS),
                &[],
                &HashMap::new(),
            );
            assert_eq!(back.create.len(), ranks as usize);
            assert_eq!(
                back.create[0]["spec"]["containers"][0]["image"],
                "tessera:1"
            );
        }
    }

    #[test]
    fn crash_without_good_image_or_on_good_image_fails_as_today() {
        let (mut c, ns) = (cluster(), nodes());
        c["spec"]["engine"]["image"] = json!("tessera:a");

        // 1. Single-node crash with no goodImage fails.
        let m_fresh = model(json!({}));
        let mut pod_fresh = live(
            &run(&m_fresh, &c, &ns, NOW),
            0,
            0,
            1,
            0,
            0,
            "Running",
            false,
            30,
        );
        make_crashed(&mut pod_fresh, "oom");
        let out_fresh = adv(&run(&m_fresh, &c, &ns, NOW), &[pod_fresh], &HashMap::new());
        assert_eq!(out_fresh.replicas[0]["state"], "failed");
        assert_eq!(out_fresh.replicas[0]["reason"], "crashed");
        assert!(out_fresh.replicas[0].get("blocked").is_none());

        // 2. Single-node crash on goodImage itself fails.
        let mut m_same = model(json!({}));
        m_same["status"] = json!({"replicas": [
            {"index": 0, "startSeq": 1, "goodImage": "tessera:a"}
        ]});
        let mut pod_same = live(
            &run(&m_same, &c, &ns, NOW),
            0,
            0,
            1,
            0,
            0,
            "Running",
            false,
            30,
        );
        make_crashed(&mut pod_same, "gpu fault");
        let out_same = adv(&run(&m_same, &c, &ns, NOW), &[pod_same], &HashMap::new());
        assert_eq!(out_same.replicas[0]["state"], "failed");
        assert_eq!(out_same.replicas[0]["reason"], "crashed");
        assert_eq!(
            out_same.replicas[0]["message"],
            "the engine keeps crashing: gpu fault"
        );
        assert!(out_same.replicas[0].get("blocked").is_none());

        // 3. Multi-node failure on goodImage itself after MAX_ATTEMPTS fails.
        let mut m_multi = model(json!({"ranks": 2, "placement": {"nodes": [["a", "b"]]}}));
        m_multi["status"] = json!({"replicas": [
            {"index": 0, "startSeq": 1, "peerPort": 29500, "attempts": MAX_ATTEMPTS,
             "goodImage": "tessera:a"}
        ]});
        let r_m = run(&m_multi, &c, &ns, NOW);
        let p0 = live(&r_m, 0, 0, 2, MAX_ATTEMPTS, 29500, "Running", false, 30);
        let p1 = live(&r_m, 0, 1, 2, MAX_ATTEMPTS, 29500, "Failed", false, 30);
        let out_multi = adv(&r_m, &[p0, p1], &HashMap::new());
        assert_eq!(out_multi.replicas[0]["state"], "failed");
        assert_eq!(out_multi.replicas[0]["reason"], "rank_exit");
        assert!(out_multi.replicas[0].get("blocked").is_none());
    }
}
