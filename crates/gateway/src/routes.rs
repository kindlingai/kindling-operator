//! The gateway's view of the cluster: the replicas it may route to and the API keys it accepts.
//!
//! Everything comes from three reflector stores (portal-managed `KindlingModel`s and two named
//! Secrets), so a request never waits on the API server.

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use futures::future::BoxFuture;
use k8s_openapi::api::core::v1::Secret;
use kindling_api::{KindlingModel, LABEL_DEPLOYMENT_ID, LABEL_OWNER, ModelStatus, OWNER_PORTAL};
use kindling_core::{
    proto::{
        ApiKeyEntry, DecodedApiKey, DesiredSettings, HealthInstance, InstanceState, RouterSpec,
        decode_api_keys,
    },
    recipe::{parse_recipe, resolve_weights, validate_recipe},
};
use kindling_proxy::{RouteTable, Upstream};
use kube::{ResourceExt, runtime::reflector::Store};
use tokio::sync::watch;
use tracing::{info, warn};

/// JSON array of `{id, sha256}` under key `keys.json`; written by the operator from the portal.
pub const GATEWAY_KEYS_SECRET: &str = "kindling-gateway-keys";
/// Bearer the portal-managed model pods accept, under key `api-key`.
pub const INTERNAL_KEY_SECRET: &str = "kindling-internal-key";
const KEYS_FIELD: &str = "keys.json";
const INTERNAL_KEY_FIELD: &str = "api-key";

/// One replica of a routable model, keyed by its head rank.
struct Replica {
    model: String,
    /// Reported `/v1/models` card merged with streaming capability flags, or streaming fallback.
    card: Option<serde_json::Value>,
    workload: String,
    instance_id: String,
    state: String,
    endpoint: Option<String>,
    sticky: bool,
}

struct ModelCache {
    generation: Option<i64>,
    name: String,
    card: Option<serde_json::Value>,
    variant_cards: HashMap<String, Option<serde_json::Value>>,
}

#[derive(Default)]
struct State {
    /// Persistent per instance so least-in-flight balancing sees requests across calls.
    in_flight: HashMap<String, Arc<AtomicUsize>>,
    /// Parse the name and streaming capabilities once per model generation.
    names: HashMap<String, ModelCache>,
    /// Raw `keys.json` -> decoded keys.
    keys: Option<(String, Vec<DecodedApiKey>)>,
}

pub struct KubeRouteTable {
    models: Store<KindlingModel>,
    keys: Store<Secret>,
    internal: Store<Secret>,
    settings: watch::Sender<DesiredSettings>,
    state: Mutex<State>,
    synced: AtomicBool,
    bound: AtomicBool,
}

impl KubeRouteTable {
    pub fn new(models: Store<KindlingModel>, keys: Store<Secret>, internal: Store<Secret>) -> Self {
        let settings = DesiredSettings {
            bind: "0.0.0.0".into(),
            port: crate::PROXY_PORT,
            realtime: true,
            playground: false,
            ..Default::default()
        };
        Self {
            models,
            keys,
            internal,
            settings: watch::channel(settings).0,
            state: Mutex::default(),
            synced: AtomicBool::new(false),
            bound: AtomicBool::new(false),
        }
    }

    /// Called once all three stores have completed their first list.
    pub fn mark_synced(&self) {
        self.synced.store(true, Ordering::Relaxed);
    }

    /// The stores have synced and the proxy listener is bound.
    pub fn ready(&self) -> bool {
        self.synced.load(Ordering::Relaxed) && self.bound.load(Ordering::Relaxed)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Every replica of every legitimate portal-managed model that has a head instance id.
    fn replicas(&self) -> Vec<Replica> {
        let mut st = self.lock();
        let mut names = HashMap::new();
        let mut out = vec![];
        for m in self.models.state() {
            let Some(status) = routable(&m) else { continue };
            let uid = m.uid().unwrap_or_default();
            let generation = m.metadata.generation;
            let entry = match st.names.remove(&uid) {
                Some(cached) if cached.generation == generation => cached,
                _ => ModelCache {
                    generation,
                    name: served_name(&m),
                    card: realtime_card_for(
                        m.spec.workload.as_str(),
                        m.spec.realtime,
                        m.spec.recipe.text(),
                        m.spec.profile.as_deref(),
                    ),
                    variant_cards: m
                        .spec
                        .variants
                        .iter()
                        .map(|v| {
                            (
                                v.name.clone(),
                                realtime_card_for(
                                    m.spec.workload.as_str(),
                                    m.spec.realtime,
                                    v.recipe.text(),
                                    v.profile.as_deref(),
                                ),
                            )
                        })
                        .collect(),
                },
            };
            let workload = m.spec.workload.as_str().to_owned();
            let sticky = status.sticky_sessions;
            for r in &status.replicas {
                let Some(instance_id) = r
                    .ranks
                    .iter()
                    .find(|k| k.rank == 0)
                    .and_then(|k| k.instance_id.clone())
                else {
                    continue;
                };
                let fallback = r
                    .variant
                    .as_deref()
                    .and_then(|v| entry.variant_cards.get(v))
                    .cloned()
                    .unwrap_or_else(|| entry.card.clone());
                let card = merge_model_card(r.model_card.as_ref(), fallback);
                out.push(Replica {
                    model: entry.name.clone(),
                    card,
                    workload: workload.clone(),
                    instance_id,
                    state: r.state.clone().unwrap_or_default(),
                    endpoint: r.endpoint.clone(),
                    sticky,
                });
            }
            names.insert(uid, entry);
        }
        st.names = names;
        out
    }

    fn upstreams(&self) -> Vec<Upstream> {
        let replicas = self.replicas();
        let mut st = self.lock();
        st.in_flight
            .retain(|id, _| replicas.iter().any(|r| &r.instance_id == id));
        let Some(bearer) = secret_value(&self.internal, INTERNAL_KEY_SECRET, INTERNAL_KEY_FIELD)
        else {
            return vec![];
        };
        let mut out = vec![];
        for r in replicas {
            // The status is written by the operator; still never dial anything but ip:port.
            let Some(authority) = r
                .endpoint
                .filter(|e| r.state == "running" && e.parse::<SocketAddr>().is_ok())
            else {
                continue;
            };
            out.push(Upstream {
                in_flight: Arc::clone(st.in_flight.entry(r.instance_id.clone()).or_default()),
                instance_id: r.instance_id,
                model_name: r.model,
                workload: r.workload,
                authority,
                bearer: bearer.clone(),
                model_card: r.card,
                meter: true,
                sticky: r.sticky,
            });
        }
        // `/v1/models` takes the first upstream per model name; put capable running replicas first
        // while preserving each replica's own `model_card` for per-endpoint routing.
        let capable = |u: &Upstream| {
            u.model_card.as_ref().is_some_and(|c| {
                c.get("speech").and_then(serde_json::Value::as_bool) == Some(true)
                    || c.get("diarize").and_then(serde_json::Value::as_bool) == Some(true)
            })
        };
        let mut first_of: HashMap<String, usize> = HashMap::new();
        for i in 0..out.len() {
            let first = *first_of.entry(out[i].model_name.clone()).or_insert(i);
            if i != first && capable(&out[i]) && !capable(&out[first]) {
                out.swap(first, i);
            }
        }
        out
    }

    fn keys(&self) -> Vec<DecodedApiKey> {
        let Some(raw) = secret_value(&self.keys, GATEWAY_KEYS_SECRET, KEYS_FIELD) else {
            return vec![];
        };
        let mut st = self.lock();
        if let Some((cached, keys)) = &st.keys
            && *cached == raw
        {
            return keys.clone();
        }
        let keys = serde_json::from_str::<Vec<ApiKeyEntry>>(&raw)
            .map(|entries| decode_api_keys(&entries))
            .unwrap_or_else(|e| {
                warn!("{GATEWAY_KEYS_SECRET}/{KEYS_FIELD} is not a key list: {e}");
                vec![]
            });
        info!(keys = keys.len(), "loaded gateway API keys");
        st.keys = Some((raw, keys.clone()));
        keys
    }
}

impl RouteTable for KubeRouteTable {
    fn settings(&self) -> BoxFuture<'_, DesiredSettings> {
        Box::pin(async { self.settings.borrow().clone() })
    }

    fn subscribe_settings(&self) -> watch::Receiver<DesiredSettings> {
        self.settings.subscribe()
    }

    fn decoded_api_keys(&self) -> BoxFuture<'_, Vec<DecodedApiKey>> {
        Box::pin(async { self.keys() })
    }

    fn endpoints(&self) -> BoxFuture<'_, Vec<Upstream>> {
        Box::pin(async { self.upstreams() })
    }

    fn router(&self) -> BoxFuture<'_, Option<RouterSpec>> {
        Box::pin(async { None })
    }

    fn health_instances(&self) -> BoxFuture<'_, Vec<HealthInstance>> {
        Box::pin(async {
            self.replicas()
                .into_iter()
                .map(|r| HealthInstance {
                    model: r.model,
                    state: serde_json::from_value(r.state.into()).unwrap_or(InstanceState::Pending),
                })
                .collect()
        })
    }

    fn set_proxy_error(&self, err: Option<String>) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.bound.store(err.is_none(), Ordering::Relaxed);
            match err {
                Some(e) => warn!("proxy listener: {e}"),
                None => info!("proxy listening"),
            }
        })
    }
}

/// Status of a model the gateway may route to. A model qualifies only when it carries the
/// portal's labels, authenticates with the internal key (the only credential the gateway
/// holds), and the operator has not marked it as unknown to the portal or in conflict.
fn routable(m: &KindlingModel) -> Option<&ModelStatus> {
    let labels = m.labels();
    let portal = labels.get(LABEL_OWNER).map(String::as_str) == Some(OWNER_PORTAL)
        && labels.contains_key(LABEL_DEPLOYMENT_ID);
    let internal_key = m
        .spec
        .api_key_secret_ref
        .as_ref()
        .is_some_and(|r| r.name == INTERNAL_KEY_SECRET);
    let status = m.status.as_ref()?;
    let blocked = status
        .conditions
        .iter()
        .any(|c| matches!(c.r#type.as_str(), "NotInPortal" | "Conflict") && c.status == "True");
    (portal && internal_key && !blocked).then_some(status)
}

/// Combines a replica's persisted engine `/v1/models` card with any missing streaming capability
/// flags from `realtime_card_for`, falling back to `fallback` when no non-empty card object was
/// reported. Ensures partial reported cards always include default `object` and `owned_by`.
fn merge_model_card(
    reported: Option<&serde_json::Value>,
    fallback: Option<serde_json::Value>,
) -> Option<serde_json::Value> {
    let Some(serde_json::Value::Object(obj)) =
        reported.filter(|v| v.as_object().is_some_and(|m| !m.is_empty()))
    else {
        return fallback;
    };
    let mut merged = obj.clone();
    if let Some(serde_json::Value::Object(rt)) = fallback {
        for (k, v) in rt {
            merged.entry(k).or_insert(v);
        }
    }
    merged
        .entry("object".to_string())
        .or_insert_with(|| serde_json::Value::String("model".into()));
    merged
        .entry("owned_by".to_string())
        .or_insert_with(|| serde_json::Value::String("kindling".into()));
    Some(serde_json::Value::Object(merged))
}

/// The card of a streaming model, from its active profile (`spec.profile`, else `default_profile`,
/// else base — never inactive optional profiles): transcription may add a diarizer, live voice is
/// a conversation and speaks when it has a speech model. File-only models have none.
fn realtime_card_for(
    workload: &str,
    realtime: bool,
    recipe: &str,
    profile: Option<&str>,
) -> Option<serde_json::Value> {
    if !realtime
        || !matches!(
            workload,
            kindling_api::Workload::TRANSCRIBE | kindling_api::Workload::LIVE
        )
    {
        return None;
    }
    let recipe = parse_recipe(recipe).ok()?;
    let active_profile = profile.filter(|p| !p.is_empty()).or_else(|| {
        recipe
            .get("default_profile")?
            .as_str()
            .filter(|p| !p.is_empty())
    });
    let resolved = resolve_weights(&recipe, active_profile);
    let has_extra =
        |key: &str| resolved.extra.contains_key(key) || resolved.extra_magnets.contains_key(key);
    let mut card = serde_json::json!({"object": "model", "owned_by": "kindling", "realtime": true, "transcribe": true});
    if workload == kindling_api::Workload::LIVE {
        card["conversation"] = true.into();
        card["speech"] = has_extra("tts").into();
    } else {
        card["diarize"] = has_extra("diarizer").into();
    }
    Some(card)
}

/// Same precedence as the operator: spec, recipe `served_model_name`, recipe `name`, object name.
fn served_name(m: &KindlingModel) -> String {
    Some(m.spec.served_model_name.clone())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            let r = validate_recipe(m.spec.recipe.text()).ok()?;
            r.served_model_name.or(r.name)
        })
        .unwrap_or_else(|| m.name_any())
}

fn secret_value(store: &Store<Secret>, name: &str, key: &str) -> Option<String> {
    let secret = store.state().into_iter().find(|s| s.name_any() == name)?;
    let bytes = &secret.data.as_ref()?.get(key)?.0;
    let value = String::from_utf8_lossy(bytes).trim().to_owned();
    (!value.is_empty()).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use k8s_openapi::ByteString;
    use kube::runtime::{reflector, watcher::Event};
    use serde_json::{Value, json};

    const RECIPE: &str = "name = \"demo\"\n[weights]\nhf = \"kindlingai/demo@0123456789abcdef0123456789abcdef01234567\"\n";

    fn model(name: &str, patch: Value) -> KindlingModel {
        let mut v = json!({
            "apiVersion": "kindlingai.dev/v1alpha1", "kind": "KindlingModel",
            "metadata": {"name": name, "uid": format!("uid-{name}"), "generation": 1,
                "labels": {LABEL_OWNER: "portal", LABEL_DEPLOYMENT_ID: "d1"}},
            "spec": {"recipe": {"toml": RECIPE}, "placement": {"mode": "Auto"},
                "apiKeySecretRef": {"name": INTERNAL_KEY_SECRET, "key": "api-key"}},
            "status": {"replicas": [{"index": 0, "state": "running", "endpoint": "10.0.0.5:8080",
                "ranks": [{"rank": 0, "instanceId": format!("{name}-i0")}]}]},
        });
        merge(&mut v, patch);
        serde_json::from_value(v).unwrap()
    }

    fn merge(into: &mut Value, patch: Value) {
        match (into, patch) {
            (Value::Object(a), Value::Object(b)) => {
                for (k, v) in b {
                    if v.is_null() {
                        a.remove(&k);
                    } else {
                        merge(a.entry(k).or_insert(Value::Null), v);
                    }
                }
            }
            (a, b) => *a = b,
        }
    }

    fn secret(name: &str, key: &str, value: &str) -> Secret {
        Secret {
            metadata: kube::api::ObjectMeta {
                name: Some(name.into()),
                ..Default::default()
            },
            data: Some([(key.to_string(), ByteString(value.as_bytes().to_vec()))].into()),
            ..Default::default()
        }
    }

    fn fill<K>(objs: Vec<K>) -> Store<K>
    where
        K: kube::Resource + Clone + 'static,
        K::DynamicType: Default + Eq + std::hash::Hash + Clone,
    {
        let (store, mut w) = reflector::store::<K>();
        w.apply_watcher_event(&Event::Init);
        for o in objs {
            w.apply_watcher_event(&Event::InitApply(o));
        }
        w.apply_watcher_event(&Event::InitDone);
        store
    }

    fn table(models: Vec<KindlingModel>) -> KubeRouteTable {
        KubeRouteTable::new(
            fill(models),
            fill(vec![secret(
                GATEWAY_KEYS_SECRET,
                KEYS_FIELD,
                r#"[{"id":"key_a","sha256":"00000000000000000000000000000000000000000000000000000000000000ff"},{"id":"bad","sha256":"zz"}]"#,
            )]),
            fill(vec![secret(
                INTERNAL_KEY_SECRET,
                INTERNAL_KEY_FIELD,
                "internal\n",
            )]),
        )
    }

    #[tokio::test]
    async fn routes_running_head_of_portal_models() {
        let t = table(vec![model(
            "a",
            json!({"status": {"replicas": [
                {"index": 0, "state": "running", "endpoint": "10.0.0.5:8080",
                 "ranks": [{"rank": 1, "instanceId": "follower"}, {"rank": 0, "instanceId": "head0"}]},
                {"index": 1, "state": "loading", "endpoint": "10.0.0.6:8080",
                 "ranks": [{"rank": 0, "instanceId": "head1"}]},
                {"index": 2, "state": "running", "endpoint": "10.0.0.7:8080", "ranks": []},
            ]}}),
        )]);
        let up = t.endpoints().await;
        assert_eq!(up.len(), 1);
        let u = &up[0];
        assert_eq!(
            (
                u.instance_id.as_str(),
                u.model_name.as_str(),
                u.workload.as_str()
            ),
            ("head0", "demo", "llm")
        );
        assert_eq!(
            (u.authority.as_str(), u.bearer.as_str()),
            ("10.0.0.5:8080", "internal")
        );
        assert!(u.meter);
        // /health sees every replica with a head, whatever its state.
        let health = t.health_instances().await;
        assert_eq!(health.len(), 2);
        assert!(health.iter().any(|h| h.state == InstanceState::Loading));
    }

    #[tokio::test]
    async fn skips_models_that_are_not_legitimate_portal_deployments() {
        let t = table(vec![
            model(
                "handwritten",
                json!({"metadata": {"labels": {LABEL_OWNER: null, LABEL_DEPLOYMENT_ID: null}}}),
            ),
            model(
                "no-id",
                json!({"metadata": {"labels": {LABEL_DEPLOYMENT_ID: null}}}),
            ),
            model(
                "other-key",
                json!({"spec": {"apiKeySecretRef": {"name": "elsewhere"}}}),
            ),
            model("no-key", json!({"spec": {"apiKeySecretRef": null}})),
            model(
                "not-in-portal",
                json!({"status": {"conditions": [
                {"type": "NotInPortal", "status": "True"}]}}),
            ),
            model(
                "conflict",
                json!({"status": {"conditions": [{"type": "Conflict", "status": "True"}]}}),
            ),
            model(
                "bad-endpoint",
                json!({"status": {"replicas": [{"state": "running",
                "endpoint": "evil.example:80", "ranks": [{"rank": 0, "instanceId": "x"}]}]}}),
            ),
            model(
                "ok",
                json!({"status": {"conditions": [{"type": "Conflict", "status": "False"}]}}),
            ),
        ]);
        let names: Vec<_> = t
            .endpoints()
            .await
            .into_iter()
            .map(|u| u.instance_id)
            .collect();
        assert_eq!(names, ["ok-i0"]);
    }

    #[tokio::test]
    async fn no_internal_key_means_no_endpoints() {
        let t = KubeRouteTable::new(
            fill(vec![model("a", json!({}))]),
            fill(vec![]),
            fill(vec![]),
        );
        assert!(t.endpoints().await.is_empty());
        assert!(t.decoded_api_keys().await.is_empty());
    }

    #[tokio::test]
    async fn only_streaming_asr_advertises_its_configured_capabilities() {
        let combined = format!(
            "{RECIPE}[weights.extra]\ndiarizer = \"demo/diar@0123456789abcdef0123456789abcdef01234567\"\n"
        );
        let t = table(vec![
            model("file", json!({"spec":{"workload":"transcribe"}})),
            model(
                "stream",
                json!({"spec":{"workload":"transcribe","realtime":true}}),
            ),
            model(
                "both",
                json!({"spec":{"workload":"transcribe","realtime":true,"recipe":{"toml":combined}}}),
            ),
        ]);
        let cards: HashMap<_, _> = t
            .endpoints()
            .await
            .into_iter()
            .map(|u| (u.instance_id, u.model_card.unwrap_or_default()))
            .collect();
        assert!(cards["file-i0"].is_null());
        assert_eq!(cards["stream-i0"]["realtime"], true);
        assert_eq!(cards["stream-i0"]["diarize"], false);
        assert_eq!(cards["both-i0"]["diarize"], true);
    }

    #[tokio::test]
    async fn live_voice_advertises_conversation_and_speech_only_with_its_speech_model() {
        let with = |extra: &str| {
            format!(
                "{RECIPE}[weights.extra]\nasr = \"demo/asr@0123456789abcdef0123456789abcdef01234567\"\n{extra}"
            )
        };
        let tts = "tts = \"demo/tts@0123456789abcdef0123456789abcdef01234567\"\n";
        let live = |toml: String, realtime: bool| json!({"spec":{"workload":"live","realtime":realtime,"recipe":{"toml":toml}}});
        let t = table(vec![
            model("voice", live(with(tts), true)),
            model("text", live(with(""), true)),
            // Without `realtime` the replica still serves chat but is no conversation.
            model("off", live(with(tts), false)),
            // A profile's own speech model counts only for the profile that is chosen.
            model(
                "picked",
                json!({"spec":{"workload":"live","realtime":true,"profile":"talk","recipe":{"toml":
                    format!("{}[profile.talk.weights.extra]\n{tts}", with(""))}}}),
            ),
            // Transcription does not claim a conversation.
            model(
                "asr",
                json!({"spec":{"workload":"transcribe","realtime":true}}),
            ),
        ]);
        let cards: HashMap<_, _> = t
            .endpoints()
            .await
            .into_iter()
            .map(|u| {
                (
                    u.instance_id,
                    (u.workload, u.model_card.unwrap_or_default()),
                )
            })
            .collect();
        let flags = |id: &str| {
            let (workload, card) = &cards[id];
            let flag = |k: &str| card.get(k).and_then(Value::as_bool);
            (
                workload.as_str(),
                flag("realtime"),
                flag("conversation"),
                flag("transcribe"),
                flag("speech"),
            )
        };
        assert_eq!(
            flags("voice-i0"),
            ("live", Some(true), Some(true), Some(true), Some(true))
        );
        assert_eq!(
            flags("text-i0"),
            ("live", Some(true), Some(true), Some(true), Some(false))
        );
        assert_eq!(flags("off-i0"), ("live", None, None, None, None));
        assert_eq!(
            flags("picked-i0"),
            ("live", Some(true), Some(true), Some(true), Some(true))
        );
        assert_eq!(
            flags("asr-i0"),
            ("transcribe", Some(true), None, Some(true), None)
        );
    }

    #[tokio::test]
    async fn served_name_follows_spec_then_recipe_then_object() {
        let t = table(vec![
            model("spec", json!({"spec": {"servedModelName": "chosen"}})),
            model(
                "bare",
                json!({"spec": {"recipe": {"toml": "[weights]\nhf = \"kindlingai/demo@0123456789abcdef0123456789abcdef01234567\"\n"}}}),
            ),
        ]);
        let mut names: Vec<_> = t
            .endpoints()
            .await
            .into_iter()
            .map(|u| u.model_name)
            .collect();
        names.sort();
        assert_eq!(names, ["bare", "chosen"]);
    }

    #[tokio::test]
    async fn in_flight_counters_persist_and_drop_with_the_replica() {
        let (store, mut w) = reflector::store::<KindlingModel>();
        w.apply_watcher_event(&Event::Apply(model("a", json!({}))));
        let t = KubeRouteTable::new(
            store,
            fill(vec![]),
            fill(vec![secret(INTERNAL_KEY_SECRET, INTERNAL_KEY_FIELD, "k")]),
        );
        let first = t.endpoints().await.remove(0);
        first.in_flight.fetch_add(3, Ordering::SeqCst);
        assert_eq!(t.endpoints().await[0].in_flight.load(Ordering::SeqCst), 3);
        w.apply_watcher_event(&Event::Delete(model("a", json!({}))));
        assert!(t.endpoints().await.is_empty());
        assert!(t.lock().in_flight.is_empty());
    }

    #[tokio::test]
    async fn keys_decode_and_skip_malformed_entries() {
        let t = table(vec![]);
        let keys = t.decoded_api_keys().await;
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].id, "key_a");
        assert_eq!(keys[0].sha256[31], 0xff);
        // The cached copy answers the second call.
        assert_eq!(t.decoded_api_keys().await, keys);
    }

    #[tokio::test]
    async fn ready_needs_sync_and_bound_listener() {
        let t = table(vec![]);
        assert!(!t.ready());
        t.mark_synced();
        assert!(!t.ready());
        t.set_proxy_error(None).await;
        assert!(t.ready());
        t.set_proxy_error(Some("port_in_use".into())).await;
        assert!(!t.ready());
    }

    /// A loopback mock Tessera pod that answers every request with its model, path and whether
    /// the internal bearer arrived (HTTP/1.1 keep-alive).
    async fn mock_pod(
        model: &'static str,
    ) -> (SocketAddr, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::{
            Request, Response, StatusCode, body::Incoming, server::conn::http1, service::service_fn,
        };
        use hyper_util::rt::TokioIo;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let io = TokioIo::new(stream);
                let hits_conn = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let hits_req = Arc::clone(&hits_conn);
                        async move {
                            hits_req.fetch_add(1, Ordering::SeqCst);
                            let path = req.uri().path().to_owned();
                            let auth = req
                                .headers()
                                .get("authorization")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("")
                                .to_owned();
                            let _ = req.into_body().collect().await;
                            let body = json!({
                                "model": model,
                                "path": path,
                                "auth_ok": auth == "Bearer internal",
                                "detections": []
                            });
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(body.to_string())))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(io, svc).await;
                });
            }
        });
        (addr, hits, task)
    }

    #[tokio::test]
    async fn gateway_routes_detect_workload_over_multipart_json_and_query() {
        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::{Method, Request, StatusCode};
        use kindling_core::{idle::IdleTracker, metrics::MetricsStore};
        use kindling_proxy::{ProxyContext, handle_request};

        let (addr, hits, backend) = mock_pod("yolo26m").await;

        let yolo_recipe = "name = \"yolo26m\"\n[weights]\nhf = \"Ultralytics/YOLO26@070ac3c51435984d992ba92eb3f234daf4e4500d\"\nfile = \"yolo26m.pt\"\n[serve]\ntask = \"detect\"\nserved_model_name = \"yolo26m\"\n";
        let m = model(
            "yolo26m",
            json!({
                "spec": {"workload": "detect", "recipe": {"toml": yolo_recipe}},
                "status": {"replicas": [{"index": 0, "state": "running", "endpoint": addr.to_string(),
                    "ranks": [{"rank": 0, "instanceId": "yolo-i0"}]}]}
            }),
        );
        let t = Arc::new(table(vec![m]));
        let eps = t.endpoints().await;
        assert_eq!(eps.len(), 1);
        assert_eq!(eps[0].workload, "detect");
        assert_eq!(eps[0].model_name, "yolo26m");

        // Switch settings to loopback bind so we test full proxy dispatch without hardcoding a sha256.
        t.settings.send_modify(|s| s.bind = "127.0.0.1".into());
        let metrics = MetricsStore::new();
        let ctx = ProxyContext::with_route_table(
            Arc::clone(&t) as Arc<dyn RouteTable>,
            None,
            Arc::clone(&metrics),
            IdleTracker::new(),
        );
        let peer: SocketAddr = "127.0.0.1:40000".parse().unwrap();

        // 1. Multipart POST /v1/detect
        let boundary = "----GwDetect";
        let mp = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nyolo26m\r\n\
             --{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.jpg\"\r\nContent-Type: image/jpeg\r\n\r\nJPG\r\n\
             --{boundary}--\r\n"
        );
        let req = Request::builder()
            .method(Method::POST)
            .uri("/v1/detect")
            .header(
                "content-type",
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(Full::new(Bytes::from(mp)).map_err(|e| match e {}).boxed())
            .unwrap();
        let resp = handle_request(ctx.clone(), peer, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["model"], "yolo26m");
        assert_eq!(body["path"], "/v1/detect");
        assert_eq!(body["auth_ok"], true);

        // 2. JSON POST /v1/detect
        let req = Request::builder()
            .method(Method::POST)
            .uri("/v1/detect")
            .header("content-type", "application/json")
            .body(
                Full::new(Bytes::from(r#"{"model":"yolo26m","image":"AA=="}"#))
                    .map_err(|e| match e {})
                    .boxed(),
            )
            .unwrap();
        let resp = handle_request(ctx.clone(), peer, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        // 3. Raw image/jpeg POST /v1/detect?model=yolo26m
        let req = Request::builder()
            .method(Method::POST)
            .uri("/v1/detect?model=yolo26m")
            .header("content-type", "image/jpeg")
            .body(
                Full::new(Bytes::from_static(b"\xff\xd8\xff"))
                    .map_err(|e| match e {})
                    .boxed(),
            )
            .unwrap();
        let resp = handle_request(ctx, peer, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        assert_eq!(hits.load(Ordering::SeqCst), 3);
        backend.abort();
    }
    #[tokio::test]
    async fn gateway_selects_conversation_and_voices_by_model_card_behind_an_api_key() {
        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::{Method, Request, StatusCode};
        use kindling_core::{idle::IdleTracker, metrics::MetricsStore};
        use kindling_proxy::{ProxyContext, handle_request};

        let (addr, hits, backend) = mock_pod("voice").await;
        let weights = |extra: &str| {
            format!(
                "{RECIPE}[weights.extra]\nasr = \"demo/asr@0123456789abcdef0123456789abcdef01234567\"\n{extra}"
            )
        };
        let tts = "tts = \"demo/tts@0123456789abcdef0123456789abcdef01234567\"\n";
        let running = |id: &str| {
            json!({"status": {"replicas": [{"index": 0, "state": "running",
                "endpoint": addr.to_string(), "ranks": [{"rank": 0, "instanceId": id}]}]}})
        };
        let served = |name: &str, workload: &str, toml: String, id: &str| {
            let mut m = model(name, running(id));
            m.spec.workload = serde_json::from_value(json!(workload)).unwrap();
            m.spec.realtime = true;
            m.spec.served_model_name = name.into();
            m.spec.recipe.toml = Some(toml);
            m
        };
        let t = Arc::new(KubeRouteTable::new(
            fill(vec![
                served("voice", "live", weights(tts), "voice-i0"),
                served("also", "live", weights(tts), "also-i0"),
                served("text", "live", weights(""), "text-i0"),
                served("asr", "transcribe", RECIPE.into(), "asr-i0"),
            ]),
            fill(vec![secret(
                GATEWAY_KEYS_SECRET,
                KEYS_FIELD,
                // sha256("voice-key")
                r#"[{"id":"k","sha256":"167396264e420ea2bde3583b380953c061abf43c0614e1253107aab644eb7a18"}]"#,
            )]),
            fill(vec![secret(
                INTERNAL_KEY_SECRET,
                INTERNAL_KEY_FIELD,
                "internal",
            )]),
        ));
        // The default bind is not loopback: every route needs a key.
        let ctx = ProxyContext::with_route_table(
            Arc::clone(&t) as Arc<dyn RouteTable>,
            None,
            MetricsStore::new(),
            IdleTracker::new(),
        );
        let peer: SocketAddr = "10.1.2.3:40000".parse().unwrap();
        let get = |uri: &str, key: bool, upgrade: bool| {
            let mut r = Request::builder().method(Method::GET).uri(uri);
            if key {
                r = r.header("authorization", "Bearer voice-key");
            }
            if upgrade {
                r = r
                    .header("upgrade", "websocket")
                    .header("connection", "upgrade")
                    .header("sec-websocket-version", "13")
                    .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==");
            }
            r.body(Full::new(Bytes::new()).map_err(|e| match e {}).boxed())
                .unwrap()
        };
        let status = |req| {
            let ctx = ctx.clone();
            async move {
                let resp = handle_request(ctx, peer, req).await;
                let code = resp.status();
                let body = resp.into_body().collect().await.unwrap().to_bytes();
                (
                    code,
                    serde_json::from_slice::<Value>(&body).unwrap_or_default(),
                )
            }
        };

        // Voices come from the named model with a speech model; the pod sees the internal bearer.
        // (A second speech model keeps a lone candidate from answering for any name.)
        let (code, body) = status(get("/v1/audio/voices?model=voice", true, false)).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        assert_eq!(
            (&body["path"], &body["auth_ok"]),
            (&json!("/v1/audio/voices"), &json!(true))
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        // A live model without speech and a transcription model have no voices.
        for model in ["text", "asr"] {
            let (code, _) =
                status(get(&format!("/v1/audio/voices?model={model}"), true, false)).await;
            assert_eq!(code, StatusCode::NOT_FOUND, "{model}");
        }
        // A conversation never lands on a transcription model.
        let (code, body) = status(get(
            "/v1/realtime?model=asr&intent=conversation",
            true,
            true,
        ))
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND);
        let mut models: Vec<_> = body["models"].as_array().unwrap().iter().collect();
        models.sort_by_key(|m| m.as_str());
        assert_eq!(models, ["also", "text", "voice"]);
        // Live models also answer offline transcription when named.
        let mp = "--b\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nvoice\r\n--b--\r\n";
        let asr_req = Request::builder()
            .method(Method::POST)
            .uri("/v1/audio/transcriptions")
            .header("authorization", "Bearer voice-key")
            .header("content-type", "multipart/form-data; boundary=b")
            .body(
                Full::new(Bytes::from_static(mp.as_bytes()))
                    .map_err(|e| match e {})
                    .boxed(),
            )
            .unwrap();
        let (code, body) = status(asr_req).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        assert_eq!(body["path"], json!("/v1/audio/transcriptions"));
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        // No credential, no pod traffic.
        for (uri, upgrade) in [
            ("/v1/audio/voices?model=voice", false),
            ("/v1/realtime?model=voice&intent=conversation", true),
        ] {
            assert_eq!(
                status(get(uri, false, upgrade)).await.0,
                StatusCode::UNAUTHORIZED,
                "{uri}"
            );
        }
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        backend.abort();
    }

    #[tokio::test]
    async fn gateway_sticks_multi_turn_llm_sessions_when_operator_enables_sticky_sessions() {
        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::{Method, Request, StatusCode};
        use kindling_core::{idle::IdleTracker, metrics::MetricsStore};
        use kindling_proxy::{ProxyContext, handle_request};

        let (addr0, hits0, pod0) = mock_pod("replica-0").await;
        let (addr1, hits1, pod1) = mock_pod("replica-1").await;

        let m = model(
            "qwen4",
            json!({
                "spec": {"workload": "llm", "replicas": 2, "servedModelName": "qwen4"},
                "status": {
                    "stickySessions": true,
                    "replicas": [
                        {"index": 0, "state": "running", "endpoint": addr0.to_string(),
                         "ranks": [{"rank": 0, "instanceId": "qwen4-rep-0"}]},
                        {"index": 1, "state": "running", "endpoint": addr1.to_string(),
                         "ranks": [{"rank": 0, "instanceId": "qwen4-rep-1"}]}
                    ]
                }
            }),
        );
        let t = Arc::new(table(vec![m]));
        let eps = t.endpoints().await;
        assert_eq!(eps.len(), 2);
        assert!(eps.iter().all(|u| u.sticky));

        t.settings.send_modify(|s| s.bind = "127.0.0.1".into());
        let ctx = ProxyContext::with_route_table(
            Arc::clone(&t) as Arc<dyn RouteTable>,
            None,
            MetricsStore::new(),
            IdleTracker::new(),
        );
        let peer: SocketAddr = "127.0.0.1:40000".parse().unwrap();

        let send = |body: Value| {
            let ctx = ctx.clone();
            async move {
                let req = Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header("content-type", "application/json")
                    .body(
                        Full::new(Bytes::from(body.to_string()))
                            .map_err(|e| match e {})
                            .boxed(),
                    )
                    .unwrap();
                let resp = handle_request(ctx, peer, req).await;
                assert_eq!(resp.status(), StatusCode::OK);
                let raw = resp.into_body().collect().await.unwrap().to_bytes();
                serde_json::from_slice::<Value>(&raw).unwrap()["model"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            }
        };

        // Multi-turn follow-up stays pinned to the exact same replica across 10 turns.
        let mut msgs = vec![
            json!({"role": "system", "content": "You are a helpful coding assistant."}),
            json!({"role": "user", "content": "Help me debug prompt caching."}),
        ];
        let first_pod = send(json!({"model": "qwen4", "messages": msgs})).await;
        for turn in 0..9 {
            msgs.push(json!({"role": "assistant", "content": format!("reply {turn}")}));
            msgs.push(json!({"role": "user", "content": format!("follow-up {turn}")}));
            let next_pod = send(json!({"model": "qwen4", "messages": msgs})).await;
            assert_eq!(next_pod, first_pod);
        }

        let (c0, c1) = (hits0.load(Ordering::SeqCst), hits1.load(Ordering::SeqCst));
        assert_eq!(c0 + c1, 10);
        assert!(
            c0 == 10 || c1 == 10,
            "expected all 10 turns on one pod, got ({c0}, {c1})"
        );

        pod0.abort();
        pod1.abort();
    }

    #[tokio::test]
    async fn gateway_ignores_inactive_profiles_and_advertises_variant_capabilities() {
        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::{Method, Request, StatusCode};
        use kindling_core::{idle::IdleTracker, metrics::MetricsStore};
        use kindling_proxy::{ProxyContext, handle_request};

        let diar = "diarizer = \"demo/diar@0123456789abcdef0123456789abcdef01234567\"\n";
        let inactive_prof = format!("{RECIPE}[profile.opt.weights.extra]\n{diar}");
        let with_diar = format!("{RECIPE}[weights.extra]\n{diar}");

        // 1. An inactive optional profile with diarizer does NOT make the base replica diarizing.
        let m_inactive = model(
            "base-asr",
            json!({"spec": {"workload": "transcribe", "realtime": true, "servedModelName": "base-asr",
                "profile": "", "recipe": {"toml": inactive_prof}}}),
        );
        // 2. Floating replicas running different variants: replica 0 has no diarizer, replica 1 does.
        let m_float = model(
            "float-asr",
            json!({
                "spec": {
                    "workload": "transcribe", "realtime": true, "replicas": 2,
                    "servedModelName": "float-asr",
                    "recipe": {"toml": RECIPE},
                    "variants": [
                        {"name": "asr/base:plain", "recipe": {"toml": RECIPE}, "memoryBytes": 1000},
                        {"name": "asr/pro:diar", "recipe": {"toml": with_diar}, "memoryBytes": 2000},
                    ]
                },
                "status": {"replicas": [
                    {"index": 0, "state": "running", "endpoint": "10.0.0.1:8080", "variant": "asr/base:plain",
                     "ranks": [{"rank": 0, "instanceId": "rep0"}]},
                    {"index": 1, "state": "running", "endpoint": "10.0.0.2:8080", "variant": "asr/pro:diar",
                     "ranks": [{"rank": 0, "instanceId": "rep1"}]},
                ]}
            }),
        );
        let t = Arc::new(table(vec![m_inactive, m_float]));
        let eps = t.endpoints().await;
        let by_id: HashMap<_, _> = eps
            .iter()
            .map(|u| (u.instance_id.as_str(), u.model_card.as_ref().unwrap()))
            .collect();
        assert_eq!(by_id["base-asr-i0"]["diarize"], false);
        assert_eq!(by_id["rep0"]["diarize"], false);
        assert_eq!(by_id["rep1"]["diarize"], true);

        // `/v1/models` advertises `diarize: true` for float-asr (replica 1) and `false` for base-asr.
        t.settings.send_modify(|s| s.bind = "127.0.0.1".into());
        let ctx = ProxyContext::with_route_table(
            Arc::clone(&t) as Arc<dyn RouteTable>,
            None,
            MetricsStore::new(),
            IdleTracker::new(),
        );
        let req = Request::builder()
            .method(Method::GET)
            .uri("/v1/models")
            .body(Full::new(Bytes::new()).map_err(|e| match e {}).boxed())
            .unwrap();
        let resp = handle_request(ctx, "127.0.0.1:40000".parse().unwrap(), req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let cards: HashMap<_, _> = body["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| (c["id"].as_str().unwrap(), c["diarize"].as_bool()))
            .collect();
        assert_eq!(cards.get("base-asr").copied().flatten(), Some(false));
        assert_eq!(cards.get("float-asr").copied().flatten(), Some(true));
    }

    #[tokio::test]
    async fn gateway_serves_reported_model_cards_and_merges_streaming_and_variant_flags() {
        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::{Method, Request, StatusCode};
        use kindling_core::{idle::IdleTracker, metrics::MetricsStore};
        use kindling_proxy::{ProxyContext, handle_request};

        let diar = "diarizer = \"demo/diar@0123456789abcdef0123456789abcdef01234567\"\n";
        let with_diar = format!("{RECIPE}[weights.extra]\n{diar}");
        let live_with_tts = format!(
            "{RECIPE}[weights.extra]\nasr = \"demo/asr@0123456789abcdef0123456789abcdef01234567\"\ntts = \"demo/tts@0123456789abcdef0123456789abcdef01234567\"\n"
        );

        let llm = model(
            "qwen-vl",
            json!({
                "spec": {"workload": "llm", "servedModelName": "qwen-vl"},
                "status": {"replicas": [{
                    "index": 0, "state": "running", "endpoint": "10.0.0.10:8080",
                    "modelCard": {
                        "id": "qwen-vl",
                        "object": "model",
                        "owned_by": "tessera",
                        "max_model_len": 32768,
                        "context_length": 32768,
                        "vision": true,
                        "audio": false,
                        "default_sampling": {"temperature": 0.6, "top_p": 0.95}
                    },
                    "ranks": [{"rank": 0, "instanceId": "qwen-i0"}]
                }]}
            }),
        );
        let live = model(
            "voice",
            json!({
                "spec": {
                    "workload": "live", "realtime": true, "servedModelName": "voice",
                    "recipe": {"toml": live_with_tts}
                },
                "status": {"replicas": [{
                    "index": 0, "state": "running", "endpoint": "10.0.0.11:8080",
                    "modelCard": {
                        "id": "voice",
                        "object": "model",
                        "owned_by": "tessera",
                        "max_model_len": 8192
                    },
                    "ranks": [{"rank": 0, "instanceId": "voice-i0"}]
                }]}
            }),
        );
        let float_asr = model(
            "float-asr",
            json!({
                "spec": {
                    "workload": "transcribe", "realtime": true, "replicas": 2,
                    "servedModelName": "float-asr",
                    "recipe": {"toml": RECIPE},
                    "variants": [
                        {"name": "asr/base:plain", "recipe": {"toml": RECIPE}, "memoryBytes": 1000},
                        {"name": "asr/pro:diar", "recipe": {"toml": with_diar}, "memoryBytes": 2000}
                    ]
                },
                "status": {"replicas": [
                    {"index": 0, "state": "running", "endpoint": "10.0.0.12:8080", "variant": "asr/base:plain",
                     "modelCard": {"object": "model", "owned_by": "tessera", "audio": true},
                     "ranks": [{"rank": 0, "instanceId": "asr-rep0"}]},
                    {"index": 1, "state": "running", "endpoint": "10.0.0.13:8080", "variant": "asr/pro:diar",
                     "modelCard": {"object": "model", "owned_by": "tessera", "audio": true},
                     "ranks": [{"rank": 0, "instanceId": "asr-rep1"}]}
                ]}
            }),
        );

        let t = Arc::new(table(vec![llm, live, float_asr]));
        let eps = t.endpoints().await;
        let by_id: HashMap<_, _> = eps
            .iter()
            .map(|u| (u.instance_id.as_str(), u.model_card.as_ref().unwrap()))
            .collect();
        assert_eq!(by_id["asr-rep0"]["audio"], true);
        assert_eq!(by_id["asr-rep0"]["diarize"], false);
        assert_eq!(by_id["asr-rep1"]["audio"], true);
        assert_eq!(by_id["asr-rep1"]["diarize"], true);

        t.settings.send_modify(|s| s.bind = "127.0.0.1".into());
        let ctx = ProxyContext::with_route_table(
            Arc::clone(&t) as Arc<dyn RouteTable>,
            None,
            MetricsStore::new(),
            IdleTracker::new(),
        );
        let get = |uri: &str| {
            let ctx = ctx.clone();
            let uri = uri.to_string();
            async move {
                let req = Request::builder()
                    .method(Method::GET)
                    .uri(&uri)
                    .body(Full::new(Bytes::new()).map_err(|e| match e {}).boxed())
                    .unwrap();
                let resp = handle_request(ctx, "127.0.0.1:40000".parse().unwrap(), req).await;
                assert_eq!(resp.status(), StatusCode::OK, "{uri}");
                serde_json::from_slice::<Value>(
                    &resp.into_body().collect().await.unwrap().to_bytes(),
                )
                .unwrap()
            }
        };

        let list = get("/v1/models").await;
        let by_model: HashMap<_, _> = list["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| (c["id"].as_str().unwrap().to_string(), c.clone()))
            .collect();

        for card in [&by_model["qwen-vl"], &get("/v1/models/qwen-vl").await] {
            assert_eq!(card["id"], "qwen-vl");
            assert_eq!(card["owned_by"], "tessera");
            assert_eq!(card["max_model_len"], 32768);
            assert_eq!(card["context_length"], 32768);
            assert_eq!(card["vision"], true);
            assert_eq!(card["audio"], false);
            assert_eq!(
                card["default_sampling"],
                json!({"temperature": 0.6, "top_p": 0.95})
            );
            assert_eq!(card["kindling_workload"], "llm");
        }

        let voice_card = get("/v1/models/voice").await;
        assert_eq!(voice_card["owned_by"], "tessera");
        assert_eq!(voice_card["max_model_len"], 8192);
        assert_eq!(voice_card["realtime"], true);
        assert_eq!(voice_card["transcribe"], true);
        assert_eq!(voice_card["conversation"], true);
        assert_eq!(voice_card["speech"], true);

        let asr_card = get("/v1/models/float-asr").await;
        assert_eq!(asr_card["audio"], true);
        assert_eq!(asr_card["diarize"], true);
        assert_eq!(asr_card["realtime"], true);
        assert_eq!(asr_card["transcribe"], true);
    }

    #[test]
    fn merge_model_card_defaults_object_owned_by_handles_empty_and_prefers_explicit_flags() {
        // 1. Partial reported card without object/owned_by gets defaults.
        let partial = json!({"max_model_len": 8192, "vision": true});
        let merged = merge_model_card(Some(&partial), None).expect("merged card");
        assert_eq!(merged["object"], "model");
        assert_eq!(merged["owned_by"], "kindling");
        assert_eq!(merged["max_model_len"], 8192);
        assert_eq!(merged["vision"], true);

        // Reported object/owned_by values are preserved over defaults.
        let custom =
            json!({"object": "custom-model", "owned_by": "tessera", "max_model_len": 4096});
        let merged_custom = merge_model_card(Some(&custom), None).expect("custom card");
        assert_eq!(merged_custom["object"], "custom-model");
        assert_eq!(merged_custom["owned_by"], "tessera");

        // 2. Empty reported object `{}` falls back cleanly.
        let empty = json!({});
        assert_eq!(merge_model_card(Some(&empty), None), None);
        let live_with_tts = format!(
            "{RECIPE}[weights.extra]\nasr = \"demo/asr@0123456789abcdef0123456789abcdef01234567\"\ntts = \"demo/tts@0123456789abcdef0123456789abcdef01234567\"\n"
        );
        let live_fallback = realtime_card_for("live", true, &live_with_tts, None);
        assert_eq!(
            merge_model_card(Some(&empty), live_fallback.clone()),
            live_fallback
        );

        // 3. Conflicting flags: explicit engine capability flags take precedence over
        // `realtime_card_for` fallback, while omitted flags inherit from fallback.
        let engine_override = json!({
            "owned_by": "tessera",
            "speech": false,
            "max_model_len": 16384
        });
        let resolved_live =
            merge_model_card(Some(&engine_override), live_fallback).expect("live card");
        assert_eq!(resolved_live["object"], "model");
        assert_eq!(resolved_live["owned_by"], "tessera");
        assert_eq!(resolved_live["speech"], false);
        assert_eq!(resolved_live["realtime"], true);
        assert_eq!(resolved_live["transcribe"], true);
        assert_eq!(resolved_live["conversation"], true);
        assert_eq!(resolved_live["max_model_len"], 16384);

        // Reverse conflict on transcribe: fallback says diarize=false, engine explicitly says true.
        let asr_fallback = realtime_card_for("transcribe", true, RECIPE, None);
        assert_eq!(asr_fallback.as_ref().unwrap()["diarize"], false);
        let engine_diar = json!({"diarize": true});
        let resolved_asr = merge_model_card(Some(&engine_diar), asr_fallback).expect("asr card");
        assert_eq!(resolved_asr["object"], "model");
        assert_eq!(resolved_asr["owned_by"], "kindling");
        assert_eq!(resolved_asr["diarize"], true);
        assert_eq!(resolved_asr["realtime"], true);
        assert_eq!(resolved_asr["transcribe"], true);
    }

    #[test]
    fn json_recipe_alone_gives_the_same_card_and_served_name() {
        let json = |extra: &str| {
            format!(
                r#"{{"schema":"2.0.1","kind":"model","model":{{"id":"demo"}},"variants":[{{"name":"k",
                "weights":{{"hf":"kindlingai/demo@{0}"{extra}}}}}]}}"#,
                "0123456789abcdef0123456789abcdef01234567"
            )
        };
        let tts = format!(
            r#","extra":{{"tts":"demo/tts@{0}"}}"#,
            "0123456789abcdef0123456789abcdef01234567"
        );
        let card = realtime_card_for("live", true, &json(&tts), None).expect("live card");
        assert_eq!(card["speech"], true);
        let mut m = model("only-json", json!({}));
        m.spec.recipe.toml = None;
        m.spec.recipe.json = Some(json(""));
        assert_eq!(served_name(&m), "demo");
    }
}
