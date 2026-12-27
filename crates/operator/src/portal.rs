//! Link to the Kindling portal (portal mode only).
//!
//! Every `interval_s` the operator posts what it sees (nodes, portal-managed replicas, usage
//! buckets) to `POST /api/v1/kubernetes/sync` with the cluster token and receives, whenever the
//! portal generation moved, the desired deployments. The desired state is written to Secret
//! `kindling-portal-state` *before* it is applied, and loaded again at startup, so a portal outage
//! never stops the cluster. Desired deployments become `KindlingModel`s with
//! `placement.mode: Auto`; the operator itself decides where they run.
//!
//! Safety rules: a model is only ever changed or deleted when it carries the portal label *and*
//! this cluster owns it; a hand-written model with the same name is left alone and reported; and
//! nothing is deleted while the desired state is unknown (outage on a fresh start).

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, anyhow, bail};
use base64::{Engine, engine::general_purpose::STANDARD, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, SecondsFormat, Utc};
use kindling_api::{ANNOTATION_MATCH, LABEL_DEPLOYMENT_ID, LABEL_OWNER, OWNER_PORTAL};
use serde_json::{Map, Value, json};
use tracing::{info, warn};

use crate::downloads;
use crate::engine::effective_cluster_channel;
use crate::infra::MENTAT_SECRET;
use crate::maintenance::{self, Effective, PendingVersions};
use crate::nodes::Reports;
use crate::usage::Usage;
use crate::{Context, array, condition, name, owned, ready};

const STATE_SECRET: &str = "kindling-portal-state";
const INTERNAL_KEY_SECRET: &str = "kindling-internal-key";
const INTERNAL_KEY_FIELD: &str = "api-key";
// Same annotations the placement reads.
const MIN_TESSERAX: &str = "kindlingai.dev/min-tesserax";
const REQUIRES_RDMA: &str = "kindlingai.dev/requires-rdma";
/// The retained model data (by claim UID) a deployment restarts from; read by `storage`.
pub const RESTORE_CLAIM_UID: &str = "kindlingai.dev/restore-claim-uid";
const PROTOCOL_VERSION: &str = kindling_core::PROTOCOL_VERSION;
/// How long the Secrets the link maintains are trusted before they are read again.
const VERIFY_EVERY: Duration = Duration::from_secs(60);
/// Reported `live` figures older than this are withheld, like the node's own readiness.
const LIVE_FRESH_SECS: i64 = 60;
/// Wait after a 401 or 426: retrying faster cannot help.
const BLOCKED_RETRY: Duration = Duration::from_secs(60);

/// Wait after the n-th consecutive failure: 10, 20, 40, then 60 s.
fn backoff(failures: u32) -> Duration {
    Duration::from_secs(match failures {
        0 | 1 => 10,
        2 => 20,
        3 => 40,
        _ => 60,
    })
}

#[derive(Debug, Default, PartialEq)]
enum Link {
    #[default]
    Connecting,
    Linked,
    Unauthorized,
    Unsupported(String),
    Failed(String),
}

impl Link {
    fn error(&self) -> Option<String> {
        match self {
            Link::Connecting | Link::Linked => None,
            Link::Unauthorized => Some("the portal rejected the cluster token (401)".into()),
            Link::Unsupported(m) | Link::Failed(m) => Some(m.clone()),
        }
    }
}

#[derive(Default)]
pub struct Portal {
    usage: Usage,
    /// Last desired state from the portal (or the state Secret). `Null` while unknown.
    desired: Value,
    /// Portal generation of the last accepted response.
    generation: Option<u64>,
    /// Generation of `desired`, sent back so the portal omits what we already have.
    applied: u64,
    cluster_id: Option<String>,
    interval: Option<Duration>,
    last_sync: Option<DateTime<Utc>>,
    last_attempt: Option<DateTime<Utc>>,
    next: Option<Instant>,
    failures: u32,
    link: Link,
    /// Sync again at once (the portal cluster changed under us).
    immediate: bool,
    configured: bool,
    identity: Option<(String, String)>,
    loaded: bool,
    /// First pass loaded persisted state from `STATE_SECRET`; apply it before the first sync.
    reconcile_loaded: bool,
    /// Offline cleanup of everything the link created is done.
    swept: bool,
    kube_version: Option<String>,
    verified: Option<Instant>,
    /// Problems applying desired state, shown in the status next to the sync error.
    notes: Vec<String>,
    /// Per-deployment errors when rendering or applying a Portal `KindlingModel`, keyed by
    /// `deployment_id`. Stored instead of aborting the reconcile pass so one bad deployment never
    /// blocks placement or status updates for the rest of the cluster.
    apply_errors: HashMap<String, String>,
    /// Which repo each loader model name came from (`kindling-download-index`); `None` until read.
    index: Option<downloads::Index>,
    /// Last clean measured `(total, headroom, allocatable_bytes)` per node, used so transient
    /// downloading/loading pods or unmeasured multi-rank pods never poison the node's reported
    /// allocatable memory ceiling.
    node_allocatable: HashMap<String, (u64, u64, u64)>,
}

impl Portal {
    /// Whether the desired state is fresh enough to purge files by: this process has synced
    /// recently. A state loaded from the Secret after a restart, or left over from a long
    /// outage, may hold a removal the user has since cancelled.
    pub fn purge_allowed(&self) -> bool {
        purge_fresh(
            self.last_sync,
            self.interval.unwrap_or(Duration::from_secs(10)),
            Utc::now(),
        )
    }

    /// The last desired state; `Null` offline or while unknown.
    pub fn desired(&self) -> &Value {
        &self.desired
    }

    /// `KindlingCluster.status.portal`.
    pub fn status(&self) -> Value {
        let mut o = Map::new();
        let mut put = |k: &str, v: Value| {
            o.insert(k.into(), v);
        };
        if let Some(id) = &self.cluster_id {
            put("clusterId", json!(id));
        }
        if let Some(g) = self.generation {
            put("generation", json!(g));
        }
        if self.cluster_id.is_some() {
            put("appliedGeneration", json!(self.applied));
        }
        if let Some(t) = self.last_sync {
            put("lastSyncTime", json!(rfc3339(t)));
        }
        if let Some(t) = self.last_attempt {
            put("lastAttemptTime", json!(rfc3339(t)));
            put("consecutiveFailures", json!(self.failures));
        }
        let error: Vec<_> = self
            .link
            .error()
            .into_iter()
            .chain(self.notes.clone())
            .collect();
        if !error.is_empty() {
            put("error", json!(error.join("; ")));
        }
        Value::Object(o)
    }

    /// The `PortalLinked` condition.
    pub fn condition(&self, old_status: &Value) -> Value {
        let (ok, reason, message) = match (&self.link, self.configured) {
            (_, false) => (false, "Offline", String::new()),
            (Link::Linked, _) => (true, "Synced", String::new()),
            (Link::Connecting, _) => (false, "Connecting", String::new()),
            (Link::Unauthorized, _) => {
                (false, "Unauthorized", self.link.error().unwrap_or_default())
            }
            (Link::Unsupported(m), _) => (false, "UnsupportedProtocol", m.clone()),
            (Link::Failed(m), _) => (false, "SyncFailed", m.clone()),
        };
        let mut c = condition(old_status, "PortalLinked", ok, reason);
        if !message.is_empty() {
            c["message"] = json!(message);
        }
        c
    }

    /// A Campfire encoder key for `node`. A disabled grant returns `None`; rate limits are transient.
    pub async fn encoder_key(
        &self,
        ctx: &Context,
        cluster: &Value,
        node: &str,
    ) -> Result<Option<String>> {
        let (url, token) = endpoint(ctx, cluster).await?;
        mint_key(&ctx.http, &url, &token, node).await
    }

    /// Loads persisted desired state early in the pass so the effective maintenance window is
    /// known before `Updates::resolve` runs.
    pub async fn preload(&mut self, ctx: &Context, cluster: &Value, spec: &Value) -> Result<()> {
        if spec["portal"].is_null() {
            return Ok(());
        }
        let url = portal_url_spec(spec);
        let identity = (text(&cluster["metadata"], "uid").to_owned(), url.clone());
        if self.identity.as_ref() != Some(&identity) {
            *self = Self {
                identity: Some(identity),
                ..Default::default()
            };
        }
        self.configured = true;
        self.swept = false;
        if !self.loaded {
            self.load(ctx, cluster, &url).await?;
            self.loaded = true;
            self.reconcile_loaded = !self.desired.is_null();
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn reconcile(
        &mut self,
        ctx: &Context,
        cluster: &Value,
        nodes: &mut [Value],
        models: &[Value],
        pods: &[Value],
        reports: &Reports,
        maint: &Effective,
        pending: &PendingVersions,
    ) -> Result<bool> {
        if cluster["spec"]["portal"].is_null() {
            for node in nodes {
                if let Some(status) = node["status"].as_object_mut() {
                    status.remove("machineId");
                }
            }
            return self.unlink(ctx, cluster, models).await;
        }
        self.preload(ctx, cluster, &cluster["spec"]).await?;
        if std::mem::take(&mut self.reconcile_loaded) {
            return self.apply(ctx, cluster, models).await;
        }
        self.sync(ctx, cluster, nodes, models, pods, reports, maint, pending)
            .await;
        self.apply(ctx, cluster, models).await
    }

    /// Portal removed from the spec: forget the link and delete what it created.
    async fn unlink(&mut self, ctx: &Context, cluster: &Value, models: &[Value]) -> Result<bool> {
        if self.configured {
            *self = Portal::default();
        }
        if self.swept {
            return Ok(false);
        }
        let mut changed = false;
        for m in models.iter().filter(|m| mine(m, cluster)) {
            ctx.delete("KindlingModel", name(m), false).await?;
            changed = true;
        }
        // Only the pins' objects go; the files they fetched stay on the nodes.
        for w in ctx.list("KindlingWeights").await? {
            if downloads::mine(&w, cluster) {
                ctx.delete("KindlingWeights", name(&w), false).await?;
            }
        }
        for secret in [STATE_SECRET, INTERNAL_KEY_SECRET] {
            if ctx
                .get("Secret", secret)
                .await?
                .is_some_and(|s| owned(&s, cluster))
            {
                ctx.delete("Secret", secret, false).await?;
            }
        }
        if ctx
            .get("ConfigMap", downloads::INDEX_CONFIGMAP)
            .await?
            .is_some_and(|c| owned(&c, cluster))
        {
            ctx.delete("ConfigMap", downloads::INDEX_CONFIGMAP, false)
                .await?;
        }
        self.swept = true;
        Ok(changed)
    }

    async fn load(&mut self, ctx: &Context, cluster: &Value, url: &str) -> Result<()> {
        let Some(secret) = ctx.get("Secret", STATE_SECRET).await? else {
            return Ok(());
        };
        if !owned(&secret, cluster) {
            return Ok(());
        }
        match parse_state(&secret, url) {
            Some((generation, cluster_id, desired)) => {
                info!(generation, "loaded desired state from {STATE_SECRET}");
                self.generation = Some(generation);
                self.applied = generation;
                self.cluster_id = cluster_id;
                self.desired = desired;
            }
            None => warn!("ignoring unusable {STATE_SECRET}"),
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn sync(
        &mut self,
        ctx: &Context,
        cluster: &Value,
        nodes: &mut [Value],
        models: &[Value],
        pods: &[Value],
        reports: &Reports,
        maint: &Effective,
        pending: &PendingVersions,
    ) {
        if self.next.is_some_and(|t| Instant::now() < t) {
            return;
        }
        let now = Utc::now();
        self.last_attempt = Some(now);
        let link = match self
            .exchange(ctx, cluster, nodes, models, pods, reports, maint, pending)
            .await
        {
            Ok(link) => link,
            Err(e) => Link::Failed(format!("{e:#}")),
        };
        if link != self.link {
            match link.error() {
                Some(e) => warn!("portal sync: {e}"),
                None => info!("portal linked"),
            }
        }
        self.link = link;
        let delay = match &self.link {
            Link::Linked => {
                self.failures = 0;
                self.last_sync = Some(now);
                if std::mem::take(&mut self.immediate) {
                    Duration::ZERO
                } else {
                    self.interval.unwrap_or(Duration::from_secs(10))
                }
            }
            Link::Unauthorized | Link::Unsupported(_) => {
                self.failures += 1;
                BLOCKED_RETRY
            }
            Link::Connecting | Link::Failed(_) => {
                self.failures += 1;
                backoff(self.failures)
            }
        };
        self.next = Some(Instant::now() + delay);
    }

    /// The `download_inventory` of the sync request. Updates the index of loader model names
    /// when it changed.
    async fn inventory(
        &mut self,
        ctx: &Context,
        cluster: &Value,
        nodes: &[Value],
        models: &[Value],
        reports: &Reports,
    ) -> Result<Value> {
        let weights = ctx.list("KindlingWeights").await?;
        let index = match self.index.take() {
            Some(i) => i,
            None => ctx
                .get("ConfigMap", downloads::INDEX_CONFIGMAP)
                .await?
                .filter(|c| owned(c, cluster))
                .map(|c| downloads::parse_index(&c))
                .unwrap_or_default(),
        };
        // Recipes read the way the rest of the pass reads them, with their defaults filled in.
        let models: Vec<Value> = models
            .iter()
            .filter(|m| m["metadata"]["deletionTimestamp"].is_null())
            .filter_map(|m| {
                let mut m = m.clone();
                let spec =
                    serde_json::from_value::<kindling_api::ModelSpec>(m["spec"].take()).ok()?;
                m["spec"] = serde_json::to_value(spec).ok()?;
                Some(m)
            })
            .collect();
        let (inventory, changed) = downloads::inventory(
            &downloads::Observed {
                cluster,
                nodes,
                models: &models,
                weights: &weights,
                desired: &self.desired,
                loaders: &reports.loaders,
                root: reports.root.as_ref(),
            },
            &index,
        );
        self.index = Some(index);
        if let Some(next) = changed {
            let text = serde_json::to_string(&next)?;
            let cm = json!({"kind":"ConfigMap","metadata":{"name":downloads::INDEX_CONFIGMAP},
                "data":{"index.json": text}});
            match ctx.apply(cluster, cm).await {
                Ok(()) => self.index = Some(next),
                Err(e) => warn!("download index: {e:#}"),
            }
        }
        Ok(inventory)
    }

    #[allow(clippy::too_many_arguments)]
    async fn exchange(
        &mut self,
        ctx: &Context,
        cluster: &Value,
        nodes: &mut [Value],
        models: &[Value],
        pods: &[Value],
        reports: &Reports,
        maint: &Effective,
        pending: &PendingVersions,
    ) -> Result<Link> {
        let (url, token) = endpoint(ctx, cluster).await?;
        let buckets = match self.usage.prepare(ctx, models, pods).await {
            Ok(b) => Some(b),
            Err(e) => {
                warn!("usage: {e:#}");
                None
            }
        };
        let kube_version = match self.kube_version.clone() {
            Some(v) => v,
            None => match ctx.client.apiserver_version().await {
                Ok(info) => self.kube_version.insert(info.git_version).clone(),
                Err(e) => {
                    warn!("kubernetes version: {e}");
                    "unknown".into()
                }
            },
        };
        let mut body = sync_body(
            cluster,
            nodes,
            models,
            pods,
            &mut self.node_allocatable,
            &self.desired,
            &self.apply_errors,
            &kube_version,
            self.applied,
            hf_token_set(ctx, cluster).await,
            serde_json::to_value(buckets.as_deref().unwrap_or_default())?,
            crate::lend::report(&crate::lend::records(ctx, cluster).await?, pods)?,
            maint,
            pending,
            Utc::now(),
        );
        match crate::storage::retained(ctx, cluster, &self.desired["retained_data"]).await {
            Ok(r) => body["retained_data"] = r,
            Err(e) => warn!("retained data: {e:#}"),
        }
        // Absent only when the cluster cannot be read: the portal then shows downloads as
        // unavailable rather than showing stale rows.
        match self.inventory(ctx, cluster, nodes, models, reports).await {
            Ok(inv) => body["download_inventory"] = inv,
            Err(e) => warn!("download inventory: {e:#}"),
        }
        // Absent when not opted in: the portal then drops what it had.
        if cluster["spec"]["portal"]["reportManualModels"] == true {
            body["manual_models"] = json!(manual_models_report(models));
        }
        Ok(
            match post(
                &ctx.http,
                &format!("{url}/api/v1/kubernetes/sync"),
                &token,
                &body,
            )
            .await
            {
                Reply::Ok(resp) => {
                    // The portal has the buckets now, whatever happens to the desired state next.
                    if buckets.is_some() {
                        self.usage.ack();
                    }
                    let mut desired = self.absorb(&resp)?;
                    // No `downloads` in a new desired state leaves the managed pins alone.
                    if let Some(d) = desired.as_mut()
                        && d["downloads"].is_null()
                        && !self.desired["downloads"].is_null()
                    {
                        d["downloads"] = self.desired["downloads"].clone();
                    }
                    assign_machines(nodes, &resp["nodes"]);
                    if let Some(desired) = desired {
                        self.persist(ctx, cluster, &url, &desired)
                            .await
                            .context("persisting desired state")?;
                        self.applied = self.generation.unwrap_or_default();
                        self.desired = desired;
                        self.verified = None;
                    }
                    Link::Linked
                }
                Reply::Unauthorized => Link::Unauthorized,
                Reply::Unsupported(m) => Link::Unsupported(m),
                Reply::Rejected(code, m) => Link::Failed(format!("portal returned {code}: {m}")),
                Reply::Failed(m) => Link::Failed(m),
            },
        )
    }

    /// Reads a sync response. Returns the desired state when the portal sent a new one.
    fn absorb(&mut self, resp: &Value) -> Result<Option<Value>> {
        let generation = resp["generation"]
            .as_u64()
            .ok_or_else(|| anyhow!("sync response has no generation"))?;
        let cluster_id = resp["cluster_id"]
            .as_str()
            .filter(|c| !c.is_empty())
            .ok_or_else(|| anyhow!("sync response has no cluster_id"))?;
        let desired = match &resp["desired"] {
            Value::Null => None,
            d if d["deployments"].is_array() => Some(d.clone()),
            _ => bail!("sync response has malformed desired state"),
        };
        if self.cluster_id.as_deref().is_some_and(|c| c != cluster_id) && desired.is_none() {
            // The token now belongs to another portal cluster: what we applied is not its state.
            self.applied = 0;
            self.immediate = true;
        }
        self.cluster_id = Some(cluster_id.to_owned());
        self.generation = Some(generation);
        self.interval = Some(Duration::from_secs(
            resp["interval_s"].as_u64().unwrap_or(10).clamp(5, 300),
        ));
        Ok(desired)
    }

    async fn persist(
        &self,
        ctx: &Context,
        cluster: &Value,
        url: &str,
        desired: &Value,
    ) -> Result<()> {
        let state = json!({
            "url": url,
            "cluster_id": self.cluster_id,
            "generation": self.generation,
            "desired": desired,
        });
        let secret = json!({"kind":"Secret","metadata":{"name":STATE_SECRET},
            "data":{"state":STANDARD.encode(serde_json::to_vec(&state)?)}});
        ctx.apply(cluster, secret).await
    }

    /// Makes the cluster match the desired state. Never deletes while the state is unknown.
    async fn apply(&mut self, ctx: &Context, cluster: &Value, models: &[Value]) -> Result<bool> {
        self.notes.clear();
        self.apply_errors.clear();
        if self.desired.is_null() {
            return Ok(false);
        }
        let mut first = self.ensure_secrets(ctx, cluster).await.err();
        let plan = plan(cluster, models, &self.desired);
        let mut changed = !plan.delete.is_empty();
        self.notes = plan.notes;
        self.apply_errors = plan.errors;
        for obj in plan.apply {
            match ctx.apply(cluster, obj.clone()).await {
                Ok(()) => changed = true,
                Err(e) => {
                    let msg = format!("{e:#}");
                    warn!(
                        model = name(&obj),
                        error = %msg,
                        "portal KindlingModel apply failed; continuing with remaining models"
                    );
                    self.notes.push(format!("{}: {msg}", name(&obj)));
                    if let Some(id) = label(&obj, LABEL_DEPLOYMENT_ID) {
                        self.apply_errors
                            .insert(id.to_owned(), truncate_detail(&msg));
                    }
                }
            }
        }
        for stale in plan.delete {
            if let Err(e) = ctx.delete("KindlingModel", &stale, false).await {
                first.get_or_insert(e);
            }
        }
        match ctx.list("KindlingWeights").await {
            Ok(weights) => {
                let pins = downloads::plan(cluster, &weights, &self.desired);
                self.notes.extend(pins.notes);
                for obj in pins.apply {
                    if let Err(e) = ctx.apply(cluster, obj.clone()).await {
                        self.notes.push(format!("{}: {e:#}", name(&obj)));
                        first.get_or_insert(e);
                    }
                }
                for stale in pins.delete {
                    if let Err(e) = ctx.delete("KindlingWeights", &stale, false).await {
                        first.get_or_insert(e);
                    }
                }
            }
            Err(e) => {
                first.get_or_insert(e);
            }
        }
        first.map_or(Ok(changed), Err)
    }

    /// The internal key the gateways and the usage scrape use against portal models, and the
    /// mentat mesh secret the portal derives for the cluster.
    async fn ensure_secrets(&mut self, ctx: &Context, cluster: &Value) -> Result<()> {
        if self.verified.is_some_and(|t| t.elapsed() < VERIFY_EVERY) {
            return Ok(());
        }
        let has_key = ctx
            .get("Secret", INTERNAL_KEY_SECRET)
            .await?
            .is_some_and(|s| {
                s["data"][INTERNAL_KEY_FIELD]
                    .as_str()
                    .is_some_and(|k| !k.is_empty())
            });
        if !has_key {
            let key = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>());
            let secret = json!({"kind":"Secret","metadata":{"name":INTERNAL_KEY_SECRET},
                "data":{INTERNAL_KEY_FIELD: STANDARD.encode(key)}});
            ctx.apply(cluster, secret).await?;
        }
        let spec = &cluster["spec"]["mentat"];
        if spec["enabled"] != false && spec["secretRef"].is_null() {
            match self.desired["mentat_secret"].as_str() {
                Some(want) if valid_mentat_secret(want) => {
                    let current = ctx.secret(MENTAT_SECRET, "secret").await.ok();
                    if current.as_deref() != Some(want) {
                        let secret = json!({"kind":"Secret","metadata":{"name":MENTAT_SECRET},
                            "data":{"secret": STANDARD.encode(want)}});
                        ctx.apply(cluster, secret).await?;
                    }
                }
                Some(_) => warn!("portal sent a mentat secret that is not 64 hex characters"),
                None => {}
            }
        }
        self.verified = Some(Instant::now());
        Ok(())
    }
}

fn valid_mentat_secret(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// A sync within three intervals (and a minute) ago.
fn purge_fresh(last_sync: Option<DateTime<Utc>>, interval: Duration, now: DateTime<Utc>) -> bool {
    last_sync.is_some_and(|t| {
        (now - t)
            .to_std()
            .is_ok_and(|age| age <= interval * 3 + Duration::from_secs(60))
    })
}

fn rfc3339(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn portal_url_spec(spec: &Value) -> String {
    spec["portal"]["url"]
        .as_str()
        .unwrap_or("https://app.kindlingai.dev")
        .trim_end_matches('/')
        .to_owned()
}

fn portal_url(cluster: &Value) -> String {
    portal_url_spec(&cluster["spec"])
}

async fn endpoint(ctx: &Context, cluster: &Value) -> Result<(String, String)> {
    let r = &cluster["spec"]["portal"]["tokenSecretRef"];
    let (Some(secret), Some(key)) = (r["name"].as_str(), r["key"].as_str()) else {
        bail!("spec.portal.tokenSecretRef is not set");
    };
    let token = ctx
        .secret(secret, key)
        .await
        .with_context(|| format!("reading the portal token from Secret {secret}"))?;
    if token.is_empty() {
        bail!("the portal token Secret is empty");
    }
    Ok((portal_url(cluster), token))
}

async fn hf_token_set(ctx: &Context, cluster: &Value) -> bool {
    let r = &cluster["spec"]["modelStore"]["hfTokenSecretRef"];
    match (r["name"].as_str(), r["key"].as_str()) {
        (Some(n), Some(k)) => ctx.secret(n, k).await.is_ok_and(|t| !t.is_empty()),
        _ => false,
    }
}

// ---- persisted state -------------------------------------------------------------------

/// `(generation, cluster id, desired)` of the state Secret; `None` when it is for another
/// portal, malformed, or without deployments.
fn parse_state(secret: &Value, url: &str) -> Option<(u64, Option<String>, Value)> {
    let raw = STANDARD.decode(secret["data"]["state"].as_str()?).ok()?;
    let state: Value = serde_json::from_slice(&raw).ok()?;
    if state["url"].as_str()? != url || !state["desired"]["deployments"].is_array() {
        return None;
    }
    Some((
        state["generation"].as_u64()?,
        state["cluster_id"].as_str().map(str::to_owned),
        state["desired"].clone(),
    ))
}

// ---- sync request ----------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn sync_body(
    cluster: &Value,
    nodes: &[Value],
    models: &[Value],
    pods: &[Value],
    node_allocatable: &mut HashMap<String, (u64, u64, u64)>,
    desired: &Value,
    apply_errors: &HashMap<String, String>,
    kube_version: &str,
    applied: u64,
    hf_token: bool,
    buckets: Value,
    sessions: Vec<Value>,
    maint: &Effective,
    pending: &PendingVersions,
    now: DateTime<Utc>,
) -> Value {
    json!({
        "operator_version": env!("CARGO_PKG_VERSION"),
        "kube_version": kube_version,
        "applied_generation": applied,
        "hf_token_set": hf_token,
        "cache_control": true,
        "live_workload": true,
        "float_control": true,
        "recipe_json": true,
        // Selects `encoder_version`. The cluster has no encoder image to pin, so `pinned` follows stable.
        "channel": effective_cluster_channel(&cluster["spec"]).unwrap_or("stable"),
        "execution_control": {
            "allow_portal_compaction": cluster["spec"]["engine"]["allowPortalCompaction"] == true,
            // The portal requires the key. Reservation is the default and always allowed.
            "allow_reservation_only": true,
        },
        "rollout_control": {
            "maintenance": maint.portal_report(pending),
            "ha": maintenance::resolve_ha(&cluster["spec"], desired).portal_report(),
        },
        "lend": {"enabled": cluster["spec"]["lend"]["enabled"] == true, "sessions": sessions},
        "nodes": nodes_report(&cluster["spec"], nodes, models, pods, node_allocatable, now),
        "replicas": replicas_report(cluster, models, desired, apply_errors),
        "buckets": buckets,
    })
}

fn text<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or_default()
}

#[derive(Default)]
struct NodeOccupancy {
    has_models: bool,
    unmeasured: bool,
    resident_bytes: u64,
}

/// Summarizes Kindling model occupancy per node from all cluster models (Portal + manual) and live
/// model pods so `nodes_report` can compute each node's real empty-node `allocatable_bytes` without
/// ever adding back reserved `budget_bytes` of downloading/loading pods.
fn node_occupancy(models: &[Value], pods: &[Value]) -> HashMap<String, NodeOccupancy> {
    let mut map: HashMap<String, NodeOccupancy> = HashMap::new();
    let mut measured_pods: HashSet<(String, String)> = HashSet::new();

    let mut absorb_ranks = |ranks: &[Value], rep_state: Option<&str>| {
        let single_rank = ranks.len() == 1;
        for r in ranks {
            let Some(node_name) = r["node"].as_str().filter(|s| !s.is_empty()) else {
                continue;
            };
            let entry = map.entry(node_name.to_owned()).or_default();
            entry.has_models = true;
            let state = r["state"].as_str().or(rep_state);
            let resident = r["residentBytes"].as_u64().unwrap_or(0);
            if single_rank && state == Some("running") && resident > 0 {
                entry.resident_bytes = entry.resident_bytes.saturating_add(resident);
                if let Some(pod) = r["pod"].as_str().filter(|s| !s.is_empty()) {
                    measured_pods.insert((node_name.to_owned(), pod.to_owned()));
                }
            } else {
                entry.unmeasured = true;
            }
        }
    };

    for m in models {
        for rep in array(&m["status"]["replicas"]) {
            let rep_state = rep["state"].as_str();
            if !matches!(rep_state, Some("stopped" | "failed")) {
                absorb_ranks(array(&rep["ranks"]), rep_state);
            }
            if rep["next"].is_object() {
                let next_state = rep["next"]["state"].as_str();
                if !matches!(next_state, Some("stopped" | "failed")) {
                    absorb_ranks(array(&rep["next"]["ranks"]), next_state);
                }
            }
        }
    }

    for pod in pods {
        if !pod["metadata"]["labels"]["kindlingai.dev/model"].is_string() {
            continue;
        }
        if matches!(
            pod["status"]["phase"].as_str(),
            Some("Succeeded" | "Failed")
        ) {
            continue;
        }
        let Some(node_name) = pod["spec"]["nodeName"].as_str().filter(|s| !s.is_empty()) else {
            continue;
        };
        let pod_name = name(pod);
        if !measured_pods.contains(&(node_name.to_owned(), pod_name.to_owned())) {
            let entry = map.entry(node_name.to_owned()).or_default();
            entry.has_models = true;
            entry.unmeasured = true;
        }
    }

    map
}

fn nodes_report(
    spec: &Value,
    nodes: &[Value],
    models: &[Value],
    pods: &[Value],
    node_allocatable: &mut HashMap<String, (u64, u64, u64)>,
    now: DateTime<Utc>,
) -> Vec<Value> {
    // Placement runs the cluster image, not the probe binary bundled in the node agent.
    let engine = spec["engine"]["image"]
        .as_str()
        .and_then(crate::model_pod::engine_version)
        .map(|v| v.to_string());
    let occupancy = node_occupancy(models, pods);
    let present: HashSet<&str> = nodes.iter().map(name).collect();
    node_allocatable.retain(|k, _| present.contains(k.as_str()));

    nodes
        .iter()
        .filter(|n| n["status"]["inventory"].is_object())
        .map(|n| {
            let node_name = name(n);
            let inv = &n["status"]["inventory"];
            let host = inv["hostname"]
                .as_str()
                .filter(|h| !h.is_empty())
                .unwrap_or(node_name);
            let backend = text(inv, "backend");
            let is_host = backend.eq_ignore_ascii_case("host");
            let host_mem = inv["hostMemoryBytes"].as_u64().unwrap_or_default();
            let raw_dev_mem = inv["deviceMemoryBytes"].as_u64().unwrap_or_default();
            let dev_mem = if is_host && raw_dev_mem == 0 {
                host_mem
            } else {
                raw_dev_mem
            };
            let mem = crate::placement::node_memory(spec, n);
            let mut machine = json!({
                "hostname": host,
                "os": text(inv, "os"),
                "arch": text(inv, "arch"),
                "device": text(inv, "device"),
                "backend": backend,
                "device_arch": text(inv, "deviceArch"),
                "driver": text(inv, "driver"),
                "shares_host_memory": mem.shares_host,
                "device_memory_bytes": dev_mem,
                "host_memory_bytes": host_mem,
            });
            if let Some(c) = inv["class"].as_str().filter(|s| !s.is_empty()) {
                machine["class"] = json!(c);
            }
            if let Some(step) = inv["ramStep"]
                .as_u64()
                .filter(|&s| s > 0 && s <= u64::from(u32::MAX))
            {
                machine["ram_step"] = json!(step);
            }
            let mut live = live_report(&n["status"], now);
            if live.is_null() {
                node_allocatable.remove(node_name);
            } else if let (Some(total), Some(live_free)) = (mem.total, mem.free) {
                let occ = occupancy.get(node_name);
                let allocatable = match occ {
                    None => {
                        let a = live_free.min(total).saturating_sub(mem.headroom);
                        node_allocatable.insert(node_name.to_owned(), (total, mem.headroom, a));
                        Some(a)
                    }
                    Some(o) if !o.has_models => {
                        let a = live_free.min(total).saturating_sub(mem.headroom);
                        node_allocatable.insert(node_name.to_owned(), (total, mem.headroom, a));
                        Some(a)
                    }
                    Some(o) if !o.unmeasured => {
                        let a = live_free
                            .saturating_add(o.resident_bytes)
                            .min(total)
                            .saturating_sub(mem.headroom);
                        node_allocatable.insert(node_name.to_owned(), (total, mem.headroom, a));
                        Some(a)
                    }
                    Some(_) => node_allocatable
                        .get(node_name)
                        .filter(|&&(ct, ch, _)| ct == total && ch == mem.headroom)
                        .map(|&(_, _, a)| a),
                };
                if let Some(a) = allocatable {
                    live["allocatable_bytes"] = json!(a);
                }
            }
            json!({
                "name": node_name,
                "class": n["status"]["nodeClass"],
                "ready": ready(n),
                "schedulable": n["spec"]["schedulable"] != false,
                "tesserax_version": engine.as_deref().unwrap_or_else(|| text(inv, "tesseraxVersion")),
                "headroom_bytes": mem.headroom,
                "machine": machine,
                "live": live,
                "net": net_report(&n["status"]["net"]),
                "encoder": crate::encoder::report(n),
                "donation_policy": crate::encoder::donation_policy(spec, n),
            })
        })
        .collect()
}

fn live_report(status: &Value, now: DateTime<Utc>) -> Value {
    let live = &status["live"];
    let fresh = live["observedAt"]
        .as_str()
        .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
        .is_some_and(|t| (now - t.with_timezone(&Utc)).num_seconds() <= LIVE_FRESH_SECS);
    if !fresh {
        return Value::Null;
    }
    let mut report = json!({
        "host_available_bytes": live["hostAvailableBytes"].as_u64().unwrap_or_default(),
        "device_free_bytes": live["deviceFreeBytes"].as_u64(),
        "disk_free_bytes": live["diskFreeBytes"].as_u64().unwrap_or_default(),
        "weights": {},
        "proxy_error": null,
    });
    if let Some(cache) = cache_report(&status["components"]["modelLoader"]["cache"]) {
        report["cache"] = cache;
    }
    report
}

/// `live.cache`; absent unless used, budget and evictable bytes are all numbers.
fn cache_report(cache: &Value) -> Option<Value> {
    let size = |k: &str| cache[k].as_u64();
    let mut out = json!({"used_bytes": size("usedBytes")?, "budget_bytes": size("budgetBytes")?,
        "evictable_bytes": size("evictableBytes")?});
    for (from, to) in [
        ("minFreeBytes", "min_free_bytes"),
        ("evictedBytes", "evicted_bytes"),
    ] {
        if let Some(v) = size(from) {
            out[to] = json!(v);
        }
    }
    Some(out)
}

fn net_report(net: &Value) -> Value {
    if !net.is_object() {
        return Value::Null;
    }
    let interfaces: Vec<_> = array(&net["interfaces"])
        .iter()
        .map(|i| {
            json!({"name": text(i, "name"), "addrs": array(&i["addrs"]),
                "default_route": i["defaultRoute"] == true, "rdma": array(&i["rdma"])})
        })
        .collect();
    json!({"interfaces": interfaces, "memlock_unlimited": net["memlockUnlimited"] == true})
}

fn label<'a>(obj: &'a Value, key: &str) -> Option<&'a str> {
    obj["metadata"]["labels"][key].as_str()
}

/// A model this link created and may change or delete.
fn mine(model: &Value, cluster: &Value) -> bool {
    label(model, LABEL_OWNER) == Some(OWNER_PORTAL) && owned(model, cluster)
}

fn desired_ids(desired: &Value) -> HashSet<&str> {
    array(&desired["deployments"])
        .iter()
        .filter_map(|d| d["deployment_id"].as_str())
        .collect()
}

fn truncate_detail(s: &str) -> String {
    let trimmed = s.trim();
    if trimmed.chars().count() <= 260 {
        trimmed.to_string()
    } else {
        let mut out: String = trimmed.chars().take(257).collect();
        out.push_str("...");
        out
    }
}

/// Formats an in-flight HA `status.replicas[].next` object for Portal sync, alongside the
/// still-serving primary replica.
fn next_report(next: &Value, default_seq: u64, has_variants: bool) -> Value {
    let next_state = next["state"].as_str().unwrap_or("pending");
    let next_seq = next["startSeq"].as_u64().unwrap_or(default_seq);
    let next_rank = array(&next["ranks"]).first();
    let state = next_rank
        .and_then(|k| k["state"].as_str())
        .unwrap_or(next_state);
    let node = next_rank
        .and_then(|k| k["node"].as_str())
        .filter(|s| !s.is_empty());
    let catalog_wait = array(&next["catalogWait"]);
    let rank_gap_reason = node.and_then(|n| {
        catalog_wait
            .iter()
            .find(|gap| gap["node"].as_str() == Some(n))
            .and_then(|gap| gap["reason"].as_str())
            .filter(|s| {
                matches!(
                    *s,
                    "report_missing" | "report_stale" | "loader_unreachable" | "catalog_missing"
                )
            })
    });
    let reason = if let Some(r) = rank_gap_reason {
        json!(r)
    } else if !catalog_wait.is_empty() {
        json!("waiting_for_catalog")
    } else if node.is_none() && next["message"].as_str().is_some_and(|s| !s.is_empty()) {
        json!("no_fit")
    } else {
        Value::Null
    };
    let mut obj = json!({
        "start_seq": next_seq,
        "state": state,
        "reason": reason,
    });
    if let Some(trigger) = next["reason"]
        .as_str()
        .filter(|s| matches!(*s, "update" | "restart" | "move" | "rebalance"))
    {
        obj["trigger"] = json!(trigger);
    }
    if let Some(n) = node {
        obj["node"] = json!(n);
    }
    if has_variants && let Some(v) = next["variant"].as_str().filter(|s| !s.is_empty()) {
        obj["catalog_id"] = json!(v);
    }
    if let Some(k) = next_rank {
        let progress = &k["progress"];
        if progress.is_object() {
            obj["progress"] = json!({
                "done": progress["done"].as_u64().unwrap_or_default(),
                "total": progress["total"].as_u64().unwrap_or_default(),
            });
        }
        if let Some(step) = k["step"].as_str().filter(|s| !s.is_empty()) {
            obj["step"] = json!(truncate_detail(step));
        }
    }
    if let Some(detail) = next_rank
        .and_then(|k| k["detail"].as_str())
        .filter(|s| !s.is_empty())
        .or_else(|| next["message"].as_str().filter(|s| !s.is_empty()))
    {
        obj["detail"] = json!(truncate_detail(detail));
    }
    obj
}

/// The engine a replica fell back to and the one that failed to start. `None` when nothing holds
/// the replica back. Only versions are sent, since an image name can point to a private registry.
fn engine_report(model: &Value, replica: &Value, wanted: &str) -> Option<Value> {
    let blocked = crate::model_pod::rollout_blocked(model, wanted)?;
    let good = replica["goodImage"].as_str().filter(|g| *g != wanted)?;
    let version = |image| crate::model_pod::engine_version(image).map(|v| v.to_string());
    Some(json!({
        "version": version(good),
        "blocked": {
            "version": version(wanted),
            "message": truncate_detail(text(blocked, "message")),
        },
    }))
}

/// Rank states of the portal-managed replicas, as the portal sync expects them.
fn replicas_report(
    cluster: &Value,
    models: &[Value],
    desired: &Value,
    apply_errors: &HashMap<String, String>,
) -> Vec<Value> {
    let ids = desired_ids(desired);
    let mut reported_ids: HashSet<String> = HashSet::new();
    let mut out = vec![];
    for m in models.iter().filter(|m| mine(m, cluster)) {
        let Some(id) = label(m, LABEL_DEPLOYMENT_ID).filter(|id| ids.contains(id)) else {
            continue;
        };
        reported_ids.insert(id.to_owned());
        let status = &m["status"];
        let seq = m["spec"]["startSeq"].as_u64().unwrap_or(1);
        // Rejections precede placement. Never send the condition message or a previous
        // generation's ranks as evidence that the new start succeeded.
        if status["observedGeneration"] == m["metadata"]["generation"]
            && let Some(reason) = array(&status["conditions"])
                .iter()
                .find(|c| c["type"] == "Ready" && c["status"] == "False")
                .and_then(|c| c["reason"].as_str())
                .filter(|s| {
                    matches!(
                        *s,
                        "invalid_recipe"
                            | "missing_speech_codec"
                            | "storage_unavailable"
                            | "name_conflict"
                            | "catalog_conflict"
                    )
                })
        {
            for i in 0..m["spec"]["replicas"].as_u64().unwrap_or(1) {
                out.push(json!({"deployment_id": id, "replica": i, "start_seq": seq,
                    "state": "failed", "reason": reason, "ranks": []}));
            }
            continue;
        }
        let has_variants = !array(&m["spec"]["variants"]).is_empty();
        let wanted = crate::model_pod::image(m, cluster);
        for r in array(&status["replicas"]) {
            let state = r["state"].as_str().unwrap_or("pending");
            let rep_seq = r["startSeq"].as_u64().unwrap_or(seq);
            let ranks: Vec<_> = array(&r["ranks"])
                .iter()
                .filter_map(|k| {
                    let instance = k["instanceId"].as_str().filter(|i| !i.is_empty())?;
                    let progress = &k["progress"];
                    let reason = array(&r["catalogWait"])
                        .iter()
                        .find(|gap| gap["node"] == k["node"])
                        .and_then(|gap| gap["reason"].as_str())
                        .filter(|s| {
                            matches!(
                                *s,
                                "report_missing"
                                    | "report_stale"
                                    | "loader_unreachable"
                                    | "catalog_missing"
                            )
                        });
                    let mut entry = json!({
                        "reason": reason,
                        "rank": k["rank"].as_u64().unwrap_or_default(),
                        "node": k["node"],
                        "instance_id": instance,
                        "state": k["state"].as_str().unwrap_or(state),
                        "progress": progress.is_object().then(|| json!({
                            "done": progress["done"].as_u64().unwrap_or_default(),
                            "total": progress["total"].as_u64().unwrap_or_default()})),
                        "resident_bytes": k["residentBytes"].as_u64().unwrap_or_default(),
                        "load_seconds": k["loadSeconds"].as_f64(),
                    });
                    if let Some(step) = k["step"].as_str().filter(|s| !s.is_empty()) {
                        entry["step"] = json!(truncate_detail(step));
                    }
                    if let Some(detail) = k["detail"].as_str().filter(|s| !s.is_empty()) {
                        entry["detail"] = json!(truncate_detail(detail));
                    }
                    Some(entry)
                })
                .collect();
            let mut rep = json!({
                "deployment_id": id,
                "replica": r["index"].as_u64().unwrap_or_default(),
                "start_seq": rep_seq,
                "state": state,
                "reason": r["reason"],
                "ranks": ranks,
            });
            if has_variants && let Some(v) = r["variant"].as_str().filter(|s| !s.is_empty()) {
                rep["catalog_id"] = json!(v);
            }
            if state != "running"
                && let Some(detail) = r["message"].as_str().filter(|s| !s.is_empty())
            {
                rep["detail"] = json!(truncate_detail(detail));
            }
            if let Some(engine) = engine_report(m, r, &wanted) {
                rep["engine"] = engine;
            }
            if r["next"].is_object() {
                rep["next"] = next_report(&r["next"], rep_seq, has_variants);
            }
            out.push(rep);
        }
    }
    // Report deployments whose KindlingModel failed to render or apply so Portal shows the real
    // error instead of leaving them stuck in "Waiting for placement".
    for d in array(&desired["deployments"]) {
        let Some(id) = d["deployment_id"].as_str().filter(|i| !i.is_empty()) else {
            continue;
        };
        if reported_ids.contains(id) {
            continue;
        }
        let Some(err) = apply_errors.get(id) else {
            continue;
        };
        let seq = d["start_seq"].as_u64().unwrap_or(1);
        let replicas = d["replicas"].as_u64().unwrap_or(1);
        for i in 0..replicas {
            out.push(json!({
                "deployment_id": id,
                "replica": i,
                "start_seq": seq,
                "state": "failed",
                "reason": "apply_failed",
                "detail": err,
                "ranks": [],
            }));
        }
    }
    out
}

/// Hand-written models for the portal's read-only view: never portal-labelled, `Auto` or deleting
/// ones. Ranks come from the status, or from `spec.placement.nodes` before the first status
/// (the same sources the placement charges). A resident figure of 0 means not measured.
fn manual_models_report(models: &[Value]) -> Vec<Value> {
    models
        .iter()
        .filter(|m| {
            label(m, LABEL_OWNER) != Some(OWNER_PORTAL)
                && m["spec"]["placement"]["mode"].as_str() != Some("Auto")
                && m["metadata"]["deletionTimestamp"].is_null()
        })
        .map(|m| {
            let replicas = m["spec"]["replicas"].as_u64().unwrap_or(1);
            let mut ranks = vec![];
            let pinned = array(&m["spec"]["placement"]["nodes"]);
            let mut entries = std::collections::BTreeMap::new();
            for (i, _) in pinned.iter().enumerate().take(replicas as usize) {
                entries.insert(i as u64, None);
            }
            for r in array(&m["status"]["replicas"]) {
                if let Some(i) = r["index"].as_u64().filter(|i| *i < replicas) {
                    entries.insert(i, Some(r));
                }
            }
            for (replica, entry) in entries {
                let state = entry.and_then(|e| e["state"].as_str()).unwrap_or("pending");
                let status = entry.map_or(&[][..], |e| array(&e["ranks"]));
                if status.iter().any(|k| k["node"].is_string()) {
                    ranks.extend(status.iter().filter(|k| k["node"].is_string()).map(|k| {
                        json!({"node": k["node"], "replica": replica,
                            "rank": k["rank"].as_u64().unwrap_or_default(),
                            "state": k["state"].as_str().unwrap_or(state),
                            "resident_bytes": k["residentBytes"].as_u64().filter(|b| *b > 0)})
                    }));
                } else {
                    let nodes = &m["spec"]["placement"]["nodes"][replica as usize];
                    ranks.extend(array(nodes).iter().enumerate().filter_map(|(rank, n)| {
                        Some(
                            json!({"node": n.as_str()?, "replica": replica, "rank": rank,
                            "state": state, "resident_bytes": null}),
                        )
                    }));
                }
            }
            json!({
                "name": name(m),
                "workload": m["spec"]["workload"].as_str().unwrap_or("llm"),
                "replicas": replicas,
                "memory_bytes": m["spec"]["memoryBytes"].as_u64().filter(|b| *b > 0),
                "ranks": ranks,
            })
        })
        .collect()
}

/// Stores the portal's machine ids in the in-memory `KindlingNode`s; the caller saves them.
fn assign_machines(nodes: &mut [Value], machines: &Value) {
    for n in nodes {
        if let Some(id) = machines[name(n)].as_str().filter(|id| !id.is_empty()) {
            n["status"]["machineId"] = json!(id);
        }
    }
}

// ---- desired state -> KindlingModels ----------------------------------------------------

fn valid_name(n: &str) -> bool {
    !n.is_empty()
        && n.len() <= 40
        && !n.starts_with('-')
        && !n.ends_with('-')
        && n.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

const EXECUTION_KEYS: [&str; 7] = [
    "guided",
    "default_thinking_budget",
    "compact_memory",
    "memory_policy",
    "node_class",
    "realtime",
    "mentat_shape",
];

/// Writes the deployment's `execution` object into the model spec. Absent keys and nulls mean
/// the default, so only non-default values are written, except `memoryPolicy`: `render` always
/// writes it, over the `Enforced` that older CRDs stored. Unknown keys are rejected: there is no
/// free-form argument passthrough. Which workloads and chart policies allow an option is
/// decided by the model validation.
fn execution(d: &Value, spec: &mut Value) -> Result<(), String> {
    let e = &d["execution"];
    if e.is_null() {
        return Ok(());
    }
    let Some(obj) = e.as_object() else {
        return Err("execution must be an object".into());
    };
    if let Some(k) = obj.keys().find(|k| !EXECUTION_KEYS.contains(&k.as_str())) {
        return Err(format!("execution has an unsupported key `{k}`"));
    }
    for (key, to) in [
        ("guided", "guided"),
        ("compact_memory", "compactMemory"),
        ("realtime", "realtime"),
    ] {
        match &e[key] {
            Value::Null => {}
            Value::Bool(on) => {
                if *on {
                    spec[to] = json!(true);
                }
            }
            _ => return Err(format!("execution.{key} must be a boolean")),
        }
    }
    match &e["default_thinking_budget"] {
        Value::Null => {}
        v => match v.as_u64().filter(|b| (1..=i32::MAX as u64).contains(b)) {
            Some(b) => spec["defaultThinkingBudget"] = json!(b),
            None => {
                return Err(
                    "execution.default_thinking_budget must be an integer 1..=2147483647".into(),
                );
            }
        },
    }
    match e["memory_policy"].as_str() {
        None if e["memory_policy"].is_null() => {}
        Some("enforced") => spec["memoryPolicy"] = json!("Enforced"),
        Some("reservation") => {}
        _ => return Err("execution.memory_policy must be `enforced` or `reservation`".into()),
    }
    match e["mentat_shape"].as_str() {
        None if e["mentat_shape"].is_null() => {}
        Some("mesh") => {}
        Some("ring") => spec["mentatShape"] = json!("ring"),
        _ => return Err("execution.mentat_shape must be `mesh` or `ring`".into()),
    }
    match &e["node_class"] {
        Value::Null => {}
        Value::String(c) if c.is_empty() => {}
        Value::String(c) => spec["placement"]["nodeClass"] = json!(c),
        _ => return Err("execution.node_class must be a string".into()),
    }
    Ok(())
}

fn render_knobs(k: &Value) -> Map<String, Value> {
    let mut knobs = Map::new();
    for (from, to) in [
        ("max_model_len", "maxModelLen"),
        ("slots", "slots"),
        ("kv_cache_tokens", "kvCacheTokens"),
    ] {
        if let Some(v) = k[from].as_u64() {
            knobs.insert(to.into(), json!(v));
        }
    }
    if let Some(e) = k["default_reasoning_effort"]
        .as_str()
        .filter(|e| !e.is_empty())
    {
        knobs.insert("defaultReasoningEffort".into(), json!(e));
    }
    knobs
}

fn render_variant_match(m: &Value, prefix: &str) -> Result<Value, String> {
    let mut out = without_nulls(m);
    if let Some(obj) = out.as_object_mut() {
        if let Some(v) = obj.remove("shares_host_memory") {
            if !v.is_boolean() {
                return Err(format!(
                    "{prefix}match.shares_host_memory must be a boolean"
                ));
            }
            obj.insert("sharesHostMemory".into(), v);
        }
        if obj.get("sharesHostMemory").is_some_and(|v| !v.is_boolean()) {
            return Err(format!("{prefix}match.sharesHostMemory must be a boolean"));
        }
    }
    Ok(out)
}

fn parse_host_memory_bytes(obj: &Value, prefix: &str) -> Result<Option<u64>, String> {
    for key in ["host_memory_bytes", "host_bytes"] {
        match &obj[key] {
            Value::Null => {}
            v => {
                let bytes = v
                    .as_u64()
                    .ok_or_else(|| format!("{prefix}{key} must be a non-negative integer"))?;
                return Ok((bytes > 0).then_some(bytes));
            }
        }
    }
    Ok(None)
}

/// `recipe` of a model or variant: the recipe texts the portal sent, either alone or both.
fn render_recipe(v: &Value) -> Option<Value> {
    let recipe: Map<String, Value> = [("json", "recipe_json"), ("toml", "recipe_toml")]
        .into_iter()
        .filter_map(|(key, field)| {
            let text = v[field].as_str().filter(|t| !t.is_empty())?;
            Some((key.into(), json!(text)))
        })
        .collect();
    (!recipe.is_empty()).then_some(Value::Object(recipe))
}

fn render_variants(d: &Value) -> Result<Option<Vec<Value>>, String> {
    let raw = &d["variants"];
    if raw.is_null() {
        return Ok(None);
    }
    let Some(list) = raw.as_array() else {
        return Err("variants must be a list".into());
    };
    if list.is_empty() {
        return Ok(None);
    }
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(list.len());
    for (idx, v) in list.iter().enumerate() {
        if !v.is_object() {
            return Err(format!("variants[{idx}] must be an object"));
        }
        let cid = v["catalog_id"].as_str().filter(|s| !s.is_empty());
        let budget = v["budget_bytes"].as_u64().filter(|b| *b > 0);
        let (Some(cid), Some(recipe), Some(budget)) = (cid, render_recipe(v), budget) else {
            return Err(format!(
                "variants[{idx}] lacks catalog_id, recipe_json or recipe_toml, or budget_bytes"
            ));
        };
        if !crate::model_pod::valid_variant_name(cid) {
            return Err(format!("variants[{idx}].catalog_id `{cid}` is malformed"));
        }
        if !seen.insert(cid) {
            return Err(format!("variant `{cid}` is listed twice"));
        }
        let mut item = json!({
            "name": cid,
            "recipe": recipe,
            "memoryBytes": budget,
        });
        if let Some(host_bytes) = parse_host_memory_bytes(v, &format!("variants[{idx}]."))? {
            item["hostMemoryBytes"] = json!(host_bytes);
        }
        match &v["knobs"] {
            Value::Null | Value::Object(_) => {
                item["knobs"] = Value::Object(render_knobs(&v["knobs"]));
            }
            _ => return Err(format!("variants[{idx}].knobs must be an object")),
        }
        match &v["profile"] {
            Value::Null => {}
            Value::String(p) if p.is_empty() => {}
            Value::String(p) => item["profile"] = json!(p),
            _ => return Err(format!("variants[{idx}].profile must be a string")),
        }
        match &v["match"] {
            Value::Null => {}
            Value::Object(_) => {
                item["match"] = render_variant_match(&v["match"], &format!("variants[{idx}]."))?;
            }
            _ => return Err(format!("variants[{idx}].match must be an object")),
        }
        match &v["min_tesserax"] {
            Value::Null => {}
            Value::String(mt) if mt.is_empty() => {}
            Value::String(mt) => item["minTesserax"] = json!(mt),
            _ => return Err(format!("variants[{idx}].min_tesserax must be a string")),
        }
        out.push(item);
    }
    Ok(Some(out))
}

/// The `KindlingModel` for one desired deployment.
fn render(d: &Value) -> Result<Value, String> {
    let id = d["deployment_id"].as_str().filter(|i| !i.is_empty());
    let budget = d["budget_bytes"].as_u64().filter(|b| *b > 0);
    let (Some(id), Some(recipe), Some(budget)) = (id, render_recipe(d), budget) else {
        return Err(
            "deployment lacks deployment_id, recipe_json or recipe_toml, or budget_bytes".into(),
        );
    };
    let mut spec = json!({
        "recipe": recipe,
        "workload": d["workload"].as_str().unwrap_or("llm"),
        "memoryBytes": budget,
        "memoryPolicy": "Reservation",
        "replicas": d["replicas"].as_u64().unwrap_or(1),
        "ranks": d["ranks"].as_u64().unwrap_or(1),
        "startSeq": d["start_seq"].as_u64().unwrap_or(1),
        "placement": {"mode": "Auto"},
        "apiKeySecretRef": {"name": INTERNAL_KEY_SECRET, "key": INTERNAL_KEY_FIELD},
    });
    let k = &d["knobs"];
    spec["knobs"] = Value::Object(render_knobs(k));
    if let Some(host_bytes) = parse_host_memory_bytes(d, "")? {
        spec["hostMemoryBytes"] = json!(host_bytes);
    }
    if let Some(p) = d["profile"].as_str().filter(|p| !p.is_empty()) {
        spec["profile"] = json!(p);
    }
    if let Some(variants) = render_variants(d)? {
        spec["variants"] = Value::Array(variants);
    }
    match &d["ha"] {
        Value::Null => {}
        Value::Bool(on) => spec["rollout"] = json!({"highAvailability": on}),
        _ => return Err("ha must be a boolean".into()),
    }
    execution(d, &mut spec)?;
    if let Some(n) = k["served_model_name"].as_str().filter(|n| !n.is_empty()) {
        spec["servedModelName"] = json!(n);
    }
    let mut annotations = Map::new();
    match &d["match"] {
        Value::Null => {}
        Value::Object(_) => {
            let normalized = render_variant_match(&d["match"], "")?;
            annotations.insert(ANNOTATION_MATCH.into(), json!(normalized.to_string()));
        }
        _ => return Err("match must be an object".into()),
    }
    if let Some(v) = d["min_tesserax"].as_str().filter(|v| !v.is_empty()) {
        annotations.insert(MIN_TESSERAX.into(), json!(v));
    }
    if d["requires_rdma"] == true {
        annotations.insert(REQUIRES_RDMA.into(), json!("true"));
    }
    // The portal learned the UID from our own report. Storage checks it against the claim.
    if let Some(uid) = d["restore_claim_uid"].as_str().filter(|u| !u.is_empty()) {
        if uid.len() > 64 || !uid.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
            return Err("restore_claim_uid is malformed".into());
        }
        annotations.insert(RESTORE_CLAIM_UID.into(), json!(uid));
    }
    Ok(json!({
        "kind": "KindlingModel",
        "metadata": {
            "name": text(d, "name"),
            "labels": {LABEL_OWNER: OWNER_PORTAL, LABEL_DEPLOYMENT_ID: id},
            "annotations": annotations,
        },
        "spec": spec,
    }))
}

/// Null, empty string and absent are the same.
fn blank(v: &Value) -> Value {
    match v {
        Value::String(s) if s.is_empty() => Value::Null,
        v => v.clone(),
    }
}

fn without_nulls(v: &Value) -> Value {
    Value::Object(
        v.as_object()
            .into_iter()
            .flatten()
            .filter(|(_, v)| !v.is_null())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    )
}

/// The execution options of a model spec with defaults filled in, so an absent key, a null and
/// the default value compare equal.
fn execution_view(spec: &Value) -> Value {
    let on = |k: &str| spec[k].as_bool().unwrap_or(false);
    json!({
        "guided": on("guided"),
        "compactMemory": on("compactMemory"),
        "realtime": on("realtime"),
        "defaultThinkingBudget": spec["defaultThinkingBudget"],
        "memoryPolicy": spec["memoryPolicy"].as_str().unwrap_or("Reservation"),
        "mentatShape": spec["mentatShape"].as_str().filter(|s| !s.is_empty()).unwrap_or("mesh"),
        "nodeClass": blank(&spec["placement"]["nodeClass"]),
    })
}

fn variants_view(spec: &Value) -> Vec<Value> {
    array(&spec["variants"])
        .iter()
        .map(|v| {
            json!({
                "name": v["name"],
                "recipe": v["recipe"],
                "memoryBytes": v["memoryBytes"],
                "hostMemoryBytes": v["hostMemoryBytes"].as_u64().filter(|b| *b > 0),
                "profile": blank(&v["profile"]),
                "knobs": without_nulls(&v["knobs"]),
                "match": without_nulls(&v["match"]),
                "minTesserax": blank(&v["minTesserax"]),
            })
        })
        .collect()
}

/// Whether `live` (as the operator reads it, defaults filled in) departs from what `want` renders.
fn differs(live: &Value, want: &Value) -> bool {
    let (ls, ws) = (&live["spec"], &want["spec"]);
    let spec_keys = [
        "recipe",
        "workload",
        "servedModelName",
        "profile",
        "memoryBytes",
        "replicas",
        "ranks",
        "startSeq",
        "apiKeySecretRef",
    ];
    spec_keys.iter().any(|k| blank(&ls[k]) != blank(&ws[k]))
        || ls["hostMemoryBytes"].as_u64().filter(|b| *b > 0)
            != ws["hostMemoryBytes"].as_u64().filter(|b| *b > 0)
        || without_nulls(&ls["knobs"]) != without_nulls(&ws["knobs"])
        || variants_view(ls) != variants_view(ws)
        || ls["placement"]["mode"] != ws["placement"]["mode"]
        || ls
            .pointer("/rollout/highAvailability")
            .and_then(Value::as_bool)
            != ws
                .pointer("/rollout/highAvailability")
                .and_then(Value::as_bool)
        || execution_view(ls) != execution_view(ws)
        || [LABEL_OWNER, LABEL_DEPLOYMENT_ID]
            .iter()
            .any(|k| label(live, k) != label(want, k))
        || [
            ANNOTATION_MATCH,
            MIN_TESSERAX,
            REQUIRES_RDMA,
            RESTORE_CLAIM_UID,
        ]
        .iter()
        .any(|k| {
            live["metadata"]["annotations"][k].as_str()
                != want["metadata"]["annotations"][k].as_str()
        })
}

#[derive(Debug, Default)]
struct Plan {
    apply: Vec<Value>,
    delete: Vec<String>,
    notes: Vec<String>,
    errors: HashMap<String, String>,
}

/// What to change so the portal's models match `desired`. Empty while `desired` is unknown.
fn plan(cluster: &Value, models: &[Value], desired: &Value) -> Plan {
    let mut plan = Plan::default();
    if desired.is_null() {
        return plan;
    }
    if let Some(err) = maintenance::portal_error(desired) {
        plan.notes.push(err);
    }
    if let Some(err) = maintenance::ha_portal_error(desired) {
        plan.notes.push(err);
    }
    let mut keep = HashSet::new();
    for d in array(&desired["deployments"]) {
        let id = text(d, "name");
        let dep_id = d["deployment_id"].as_str().filter(|i| !i.is_empty());
        if !valid_name(id) {
            let msg = format!("deployment name `{id}` is not a valid model name");
            if let Some(did) = dep_id {
                plan.errors.insert(did.to_owned(), msg.clone());
            }
            plan.notes.push(msg);
            continue;
        }
        // A malformed entry still reserves its name: its model must not be deleted for it.
        if !keep.insert(id.to_owned()) {
            let msg = format!("deployment name `{id}` is listed twice");
            if let Some(did) = dep_id {
                plan.errors.insert(did.to_owned(), msg.clone());
            }
            plan.notes.push(msg);
            continue;
        }
        let want = match render(d) {
            Ok(w) => w,
            Err(e) => {
                if let Some(did) = dep_id {
                    plan.errors.insert(did.to_owned(), truncate_detail(&e));
                }
                plan.notes.push(format!("{id}: {e}"));
                continue;
            }
        };
        match models.iter().find(|m| name(m) == id) {
            Some(m) if !mine(m, cluster) => {
                let msg = format!(
                    "{id}: a KindlingModel with this name already exists and is not managed by the portal"
                );
                if let Some(did) = dep_id {
                    plan.errors.insert(did.to_owned(), truncate_detail(&msg));
                }
                plan.notes.push(msg);
            }
            Some(m) if !differs(m, &want) => {}
            _ => plan.apply.push(want),
        }
    }
    plan.delete = models
        .iter()
        .filter(|m| mine(m, cluster) && !keep.contains(name(m)))
        .map(|m| name(m).to_owned())
        .collect();
    plan
}

// ---- HTTP -------------------------------------------------------------------------------

#[derive(Debug)]
enum Reply {
    Ok(Value),
    Unauthorized,
    Unsupported(String),
    /// Any other status.
    Rejected(u16, String),
    Failed(String),
}

async fn post(http: &reqwest::Client, url: &str, token: &str, body: &Value) -> Reply {
    let res = match http
        .post(url)
        .bearer_auth(token)
        .header("X-Protocol-Version", PROTOCOL_VERSION)
        .json(body)
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => return Reply::Failed(format!("portal unreachable: {}", e.without_url())),
    };
    let status = res.status();
    let versions = res
        .headers()
        .get("X-Protocol-Versions")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let body = match res.bytes().await {
        Ok(b) => b,
        Err(e) => return Reply::Failed(format!("portal response: {}", e.without_url())),
    };
    let message = || {
        let t = String::from_utf8_lossy(&body);
        let t = serde_json::from_slice::<Value>(&body)
            .ok()
            .and_then(|v| v["error"].as_str().map(str::to_owned))
            .unwrap_or_else(|| t.into_owned());
        t.chars().take(200).collect::<String>()
    };
    match status.as_u16() {
        200..=299 => match serde_json::from_slice(&body) {
            Ok(v) => Reply::Ok(v),
            Err(e) => Reply::Failed(format!("portal sent invalid JSON: {e}")),
        },
        401 => Reply::Unauthorized,
        426 => Reply::Unsupported(match versions {
            Some(v) => format!(
                "the portal does not support protocol {PROTOCOL_VERSION} (it supports {v}): upgrade the operator"
            ),
            None => format!(
                "the portal does not support protocol {PROTOCOL_VERSION}: {}",
                message()
            ),
        }),
        code => Reply::Rejected(code, message()),
    }
}

async fn mint_key(
    http: &reqwest::Client,
    url: &str,
    token: &str,
    node: &str,
) -> Result<Option<String>> {
    match post(
        http,
        &format!("{url}/api/v1/kubernetes/encoder/key"),
        token,
        &json!({"node": node}),
    )
    .await
    {
        Reply::Ok(v) => match v["key"].as_str().filter(|k| !k.is_empty()) {
            Some(k) => Ok(Some(k.to_owned())),
            None => bail!("the portal returned no encoder key"),
        },
        Reply::Rejected(403, _) => Ok(None),
        Reply::Unauthorized => bail!("the portal rejected the cluster token (401)"),
        Reply::Unsupported(m) | Reply::Failed(m) => bail!(m),
        Reply::Rejected(code, m) => bail!("portal returned {code}: {m}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn cluster() -> Value {
        json!({"kind":"KindlingCluster","metadata":{"name":"default","uid":"c1"},"spec":{}})
    }

    fn deployment(id: &str, n: &str) -> Value {
        json!({"deployment_id": id, "name": n, "start_seq": 2, "workload": "llm",
            "recipe_toml": "[model]\nname=\"x\"", "budget_bytes": 1000, "replicas": 2, "ranks": 1,
            "knobs": {"max_model_len": 4096, "slots": null},
            "min_tesserax": "0.8.0", "requires_rdma": false,
            "match": {"backend": "cuda", "device_match": ""}})
    }

    fn portal_model(id: &str, n: &str, owner_uid: &str) -> Value {
        let mut m = render(&deployment(id, n)).unwrap();
        m["metadata"]["ownerReferences"] = json!([{"controller": true, "uid": owner_uid}]);
        m
    }

    #[test]
    fn purges_wait_for_a_fresh_sync() {
        let now = Utc::now();
        let ago = |s: i64| Some(now - chrono::Duration::seconds(s));
        let ten = Duration::from_secs(10);
        // After a restart nothing has synced yet.
        assert!(!purge_fresh(None, ten, now));
        assert!(purge_fresh(ago(5), ten, now));
        assert!(!purge_fresh(ago(600), ten, now));
        // A slow portal interval stretches the window.
        assert!(purge_fresh(ago(900), Duration::from_secs(300), now));
    }

    #[test]
    fn backoff_steps_then_caps() {
        let secs: Vec<_> = (1..=6).map(|n| backoff(n).as_secs()).collect();
        assert_eq!(secs, [10, 20, 40, 60, 60, 60]);
    }

    #[test]
    fn render_maps_the_deployment() {
        let m = render(&deployment("d1", "qwen")).unwrap();
        assert_eq!(m["metadata"]["labels"][LABEL_OWNER], "portal");
        assert_eq!(m["metadata"]["labels"][LABEL_DEPLOYMENT_ID], "d1");
        assert_eq!(m["metadata"]["annotations"][MIN_TESSERAX], "0.8.0");
        assert!(m["metadata"]["annotations"].get(REQUIRES_RDMA).is_none());
        let matched: Value = serde_json::from_str(
            m["metadata"]["annotations"][ANNOTATION_MATCH]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(matched["backend"], "cuda");
        assert_eq!(m["spec"]["placement"]["mode"], "Auto");
        assert_eq!(m["spec"]["memoryBytes"], 1000);
        assert_eq!(m["spec"]["knobs"], json!({"maxModelLen": 4096}));
        assert_eq!(
            m["spec"]["apiKeySecretRef"]["name"],
            "kindling-internal-key"
        );
        assert!(render(&json!({"deployment_id": "d", "name": "a", "recipe_toml": "x"})).is_err());
    }

    #[test]
    fn drift_is_detected_against_a_defaulted_object() {
        let want = render(&deployment("d1", "qwen")).unwrap();
        let mut live = want.clone();
        // What the operator reads back: defaults filled in and nulls kept.
        live["spec"]["knobs"] = json!({"maxModelLen": 4096, "slots": null, "kvCacheTokens": null});
        live["spec"]["servedModelName"] = json!("");
        live["spec"]["placement"] = json!({"mode": "Auto", "nodes": []});
        live["spec"]["mentatShape"] = json!("mesh");
        assert!(!differs(&live, &want));
        let edits: [(&str, Value); 5] = [
            ("/spec/replicas", json!(3)),
            ("/spec/knobs/maxModelLen", json!(8192)),
            ("/spec/startSeq", json!(5)),
            (
                "/metadata/labels/kindlingai.dev~1deployment-id",
                json!("d2"),
            ),
            (
                "/metadata/annotations/kindlingai.dev~1min-tesserax",
                json!("0.9.0"),
            ),
        ];
        for (path, value) in edits {
            let mut drifted = live.clone();
            *drifted.pointer_mut(path).unwrap() = value;
            assert!(differs(&drifted, &want), "{path}");
        }
        let mut rdma = live.clone();
        rdma["metadata"]["annotations"][REQUIRES_RDMA] = json!("true");
        assert!(differs(&rdma, &want));
    }

    #[test]
    fn restore_claim_uid_is_an_annotation_that_tracks_drift() {
        let uid = "0b6e6a4c-9f0e-4a39-8a55-3d1f8c2d7b10";
        let mut d = deployment("d1", "qwen");
        let plain = render(&d).unwrap();
        assert!(
            plain["metadata"]["annotations"]
                .get(RESTORE_CLAIM_UID)
                .is_none()
        );
        d["restore_claim_uid"] = json!(uid);
        let want = render(&d).unwrap();
        assert_eq!(want["metadata"]["annotations"][RESTORE_CLAIM_UID], uid);
        assert!(differs(&plain, &want) && differs(&want, &plain));
        // Empty means unset; anything that is not a UID-like token rejects the deployment.
        d["restore_claim_uid"] = json!("");
        assert!(
            render(&d).unwrap()["metadata"]["annotations"]
                .get(RESTORE_CLAIM_UID)
                .is_none()
        );
        for bad in ["a/b", "x y", &"a".repeat(65)] {
            d["restore_claim_uid"] = json!(bad);
            assert!(render(&d).is_err(), "{bad}");
        }
        let p = plan(
            &cluster(),
            &[],
            &json!({"deployments": [d, deployment("d2", "ok")]}),
        );
        assert_eq!(p.apply.len(), 1);
        assert_eq!(p.notes.len(), 1);
    }

    #[test]
    fn profile_and_effort_are_rendered_and_cleared_on_drift() {
        let mut d = deployment("d1", "qwen");
        d["profile"] = json!("ctx-128k");
        d["knobs"]["default_reasoning_effort"] = json!("high");
        let with = render(&d).unwrap();
        assert_eq!(with["spec"]["profile"], "ctx-128k");
        assert_eq!(with["spec"]["knobs"]["defaultReasoningEffort"], "high");
        // Empty strings and nulls mean unset.
        d["profile"] = json!("");
        d["knobs"]["default_reasoning_effort"] = json!(null);
        let plain = render(&d).unwrap();
        assert!(plain["spec"].get("profile").is_none());
        assert!(
            plain["spec"]["knobs"]
                .get("defaultReasoningEffort")
                .is_none()
        );

        // The operator reads defaults back as nulls.
        let mut live = plain.clone();
        live["spec"]["profile"] = json!(null);
        live["spec"]["knobs"] = json!({"maxModelLen": 4096, "slots": null, "kvCacheTokens": null,
            "defaultReasoningEffort": null});
        assert!(!differs(&live, &plain));
        // The portal pins a profile or effort: applied.
        assert!(differs(&live, &with));
        // The portal drops them again: a stale choice on the live object is cleared.
        assert!(differs(&with, &plain));
        let mut moved = with.clone();
        moved["spec"]["profile"] = json!("ctx-32k");
        assert!(differs(&moved, &with));
        moved = with.clone();
        moved["spec"]["knobs"]["defaultReasoningEffort"] = json!("low");
        assert!(differs(&moved, &with));
        assert!(!differs(&with, &with.clone()));
    }

    #[test]
    fn execution_is_rendered_normalized_and_tracked_as_drift() {
        let mut d = deployment("d1", "qwen");
        let legacy = render(&d).unwrap();
        // A missing execution and an empty or all-default one render the same spec.
        for e in [
            json!({}),
            json!({"guided": false, "memory_policy": "reservation", "mentat_shape": "mesh",
                "node_class": "", "compact_memory": null, "realtime": false}),
        ] {
            d["execution"] = e;
            assert_eq!(render(&d).unwrap(), legacy);
        }

        d["execution"] = json!({"guided": true, "default_thinking_budget": 4096,
            "compact_memory": true, "memory_policy": "enforced", "node_class": "dgx",
            "realtime": true, "mentat_shape": "ring"});
        let with = render(&d).unwrap();
        let spec = &with["spec"];
        assert_eq!(spec["guided"], true);
        assert_eq!(spec["defaultThinkingBudget"], 4096);
        assert_eq!(spec["compactMemory"], true);
        assert_eq!(spec["memoryPolicy"], "Enforced");
        assert_eq!(
            spec["placement"],
            json!({"mode": "Auto", "nodeClass": "dgx"})
        );
        assert_eq!(
            (spec["realtime"].as_bool(), spec["mentatShape"].as_str()),
            (Some(true), Some("ring"))
        );

        // Defaults filled in by the API never count as drift on an unchanged model.
        let mut live = legacy.clone();
        live["spec"]["guided"] = json!(false);
        live["spec"]["memoryPolicy"] = json!("Reservation");
        live["spec"]["mentatShape"] = json!("mesh");
        live["spec"]["defaultThinkingBudget"] = json!(null);
        live["spec"]["placement"] = json!({"mode": "Auto", "nodes": [], "nodeClass": null});
        assert!(!differs(&live, &legacy));
        // Older CRDs stored Enforced as their default: the portal's models move off it.
        let mut stored = live.clone();
        stored["spec"]["memoryPolicy"] = json!("Enforced");
        assert!(differs(&stored, &legacy));
        // Added, changed and removed execution options all apply, whole-object.
        assert!(differs(&live, &with) && differs(&with, &legacy));
        for (k, v) in [
            ("guided", json!(false)),
            ("defaultThinkingBudget", json!(1)),
            ("compactMemory", json!(false)),
            ("memoryPolicy", json!("Reservation")),
            ("realtime", json!(false)),
            ("mentatShape", json!("mesh")),
        ] {
            let mut moved = with.clone();
            moved["spec"][k] = v;
            assert!(differs(&moved, &with), "{k}");
        }
        let mut moved = with.clone();
        moved["spec"]["placement"]["nodeClass"] = json!("other");
        assert!(differs(&moved, &with));
    }

    #[test]
    fn unsupported_execution_rejects_the_deployment_and_keeps_its_model() {
        let c = cluster();
        let models = [portal_model("d1", "qwen", "c1")];
        for bad in [
            json!("fast"),
            json!({"args": ["--flag"]}),
            json!({"guided": "yes"}),
            json!({"default_thinking_budget": 0}),
            json!({"default_thinking_budget": 2147483648u64}),
            json!({"default_thinking_budget": 1.5}),
            json!({"memory_policy": "unbounded"}),
            json!({"mentat_shape": "star"}),
            json!({"node_class": 3}),
        ] {
            let mut d = deployment("d1", "qwen");
            d["execution"] = bad.clone();
            assert!(render(&d).is_err(), "{bad}");
            let p = plan(&c, &models, &json!({"deployments": [d]}));
            assert!(p.apply.is_empty() && p.delete.is_empty(), "{bad}");
            assert_eq!(p.notes.len(), 1);
        }
        let mut d = deployment("d1", "qwen");
        d["execution"] = json!({"default_thinking_budget": 2147483647u64});
        assert_eq!(
            plan(&c, &models, &json!({"deployments": [d]})).apply.len(),
            1
        );
    }

    #[test]
    fn plan_never_touches_foreign_models_and_waits_for_known_state() {
        let c = cluster();
        let desired = json!({"deployments": [deployment("d1", "qwen"), deployment("d2", "taken")]});
        let handwritten = json!({"metadata": {"name": "taken"}, "spec": {}});
        let stale = portal_model("d9", "old", "c1");
        let other_cluster = portal_model("d8", "alien", "someone-else");
        let mut unlabeled = portal_model("d7", "mine-by-hand", "c1");
        unlabeled["metadata"]["labels"] = json!({});
        let models = [handwritten, stale, other_cluster, unlabeled];

        let p = plan(&c, &models, &desired);
        let applied: Vec<_> = p.apply.iter().map(name).collect();
        assert_eq!(applied, ["qwen"]);
        assert_eq!(p.delete, ["old"]);
        assert_eq!(p.notes.len(), 1);
        assert!(p.notes[0].starts_with("taken:"));

        let unknown = plan(&c, &models, &Value::Null);
        assert!(unknown.apply.is_empty() && unknown.delete.is_empty());
    }

    #[test]
    fn malformed_entry_keeps_its_model() {
        let c = cluster();
        let mut broken = deployment("d1", "qwen");
        broken["budget_bytes"] = json!(0);
        let models = [portal_model("d1", "qwen", "c1")];
        let p = plan(&c, &models, &json!({"deployments": [broken]}));
        assert!(p.apply.is_empty() && p.delete.is_empty());
        assert_eq!(p.notes.len(), 1);
    }

    #[test]
    fn unchanged_model_is_not_applied_again() {
        let c = cluster();
        let models = [portal_model("d1", "qwen", "c1")];
        let p = plan(
            &c,
            &models,
            &json!({"deployments": [deployment("d1", "qwen")]}),
        );
        assert!(p.apply.is_empty() && p.delete.is_empty() && p.notes.is_empty());
    }

    fn node() -> Value {
        json!({"metadata": {"name": "spark-1"}, "spec": {},
            "status": {"nodeClass": "dgx", "conditions": [{"type": "Ready", "status": "True"}],
                "inventory": {"os": "linux", "arch": "aarch64", "device": "GB10", "backend": "cuda",
                    "deviceArch": "sm_121", "driver": "580", "sharesHostMemory": true,
                    "deviceMemoryBytes": 128, "hostMemoryBytes": 128, "tesseraxVersion": "0.9.0"},
                "live": {"hostAvailableBytes": 50, "deviceFreeBytes": 40, "diskFreeBytes": 9,
                    "observedAt": "2026-01-01T00:00:30Z"},
                "net": {"interfaces": [{"name": "e0", "addrs": ["10.0.0.1"], "defaultRoute": true,
                    "rdma": ["mlx5_0"]}], "memlockUnlimited": true},
                "encoder": {"state": "encoding", "activeSecondsTotal": 7}}})
    }

    fn nodes_report_simple(spec: &Value, nodes: &[Value], now: DateTime<Utc>) -> Vec<Value> {
        let mut cache = HashMap::new();
        nodes_report(spec, nodes, &[], &[], &mut cache, now)
    }

    #[test]
    fn nodes_report_the_model_engine_even_when_the_agent_has_a_different_version() {
        let spec = json!({"engine": {"image": "ghcr.io/kindlingai/tessera:0.8.0"}});
        let report = nodes_report_simple(&spec, &[node()], Utc::now());
        assert_eq!(report[0]["tesserax_version"], "0.8.0");
        let report = nodes_report_simple(&Value::Null, &[node()], Utc::now());
        assert_eq!(report[0]["tesserax_version"], "0.9.0");
    }

    #[test]
    fn nodes_report_the_donation_policy() {
        let now = Utc::now();
        let mut cpu = node();
        cpu["metadata"]["name"] = json!("cpu-1");
        cpu["status"]["inventory"]["backend"] = json!("host");
        let mut cuda = node();
        cuda["status"]["inventory"]["backend"] = json!("cuda");
        let spec = json!({"_donationPolicy": {"spark-1": "legacy", "cpu-1": "portal"}});
        let r = nodes_report_simple(&spec, &[cuda, cpu], now);
        assert_eq!(r[0]["donation_policy"], "legacy");
        assert_eq!(r[1]["donation_policy"], "unsupported");
    }

    #[test]
    fn nodes_are_reported_in_agent_shapes() {
        let now = DateTime::parse_from_rfc3339("2026-01-01T00:00:50Z")
            .unwrap()
            .with_timezone(&Utc);
        let mut bare = node();
        bare["metadata"]["name"] = json!("fresh");
        bare["status"]["inventory"] = Value::Null;
        let report = nodes_report_simple(&Value::Null, &[node(), bare], now);
        assert_eq!(report.len(), 1);
        let n = &report[0];
        assert_eq!(n["name"], "spark-1");
        assert_eq!(
            (n["ready"].as_bool(), n["schedulable"].as_bool()),
            (Some(true), Some(true))
        );
        assert_eq!(n["machine"]["hostname"], "spark-1");
        assert_eq!(n["machine"]["device_arch"], "sm_121");
        assert_eq!(n["machine"]["shares_host_memory"], true);
        assert_eq!(n["live"]["device_free_bytes"], 40);
        assert_eq!(n["net"]["interfaces"][0]["rdma"], json!(["mlx5_0"]));
        assert_eq!(
            n["encoder"],
            json!({"kind": "donate", "id": null, "state": "waiting", "active_s_total": 0})
        );

        // Cache telemetry is optional and reported only when complete.
        assert!(n["live"].get("cache").is_none());
        let mut with = node();
        with["status"]["components"]["modelLoader"]["cache"] = json!({"usedBytes": 5, "budgetBytes": 10,
            "evictableBytes": 2, "minFreeBytes": 1});
        assert_eq!(
            nodes_report_simple(&Value::Null, &[with.clone()], now)[0]["live"]["cache"],
            json!({"used_bytes": 5, "budget_bytes": 10, "evictable_bytes": 2, "min_free_bytes": 1})
        );
        with["status"]["components"]["modelLoader"]["cache"]["usedBytes"] = Value::Null;
        assert!(
            nodes_report_simple(&Value::Null, &[with], now)[0]["live"]
                .get("cache")
                .is_none()
        );

        // Live figures older than a minute are withheld rather than reported as current.
        let later = now + chrono::Duration::seconds(120);
        assert!(nodes_report_simple(&Value::Null, &[node()], later)[0]["live"].is_null());

        // Host CPU nodes normalize shares_host_memory and fall back zero deviceMemoryBytes to host RAM.
        let mut cpu = node();
        cpu["metadata"]["name"] = json!("cpu-1");
        cpu["status"]["inventory"]["backend"] = json!("host");
        cpu["status"]["inventory"]["device"] = json!("CPU");
        cpu["status"]["inventory"]["deviceArch"] = json!("cpu");
        cpu["status"]["inventory"]["sharesHostMemory"] = json!(false);
        cpu["status"]["inventory"]["deviceMemoryBytes"] = json!(0);
        cpu["status"]["inventory"]["hostMemoryBytes"] = json!(32);
        let cpu_rep = &nodes_report_simple(&Value::Null, &[cpu], now)[0]["machine"];
        assert_eq!(cpu_rep["shares_host_memory"], true);
        assert_eq!(cpu_rep["device_memory_bytes"], 32);
        assert_eq!(cpu_rep["host_memory_bytes"], 32);
        assert!(cpu_rep.get("class").is_none() && cpu_rep.get("ram_step").is_none());

        // Metal normalizes shares_host_memory and forwards machine class + ram_step when present.
        let mut mac = node();
        mac["status"]["inventory"]["backend"] = json!("metal");
        mac["status"]["inventory"]["sharesHostMemory"] = json!(false);
        mac["status"]["inventory"]["class"] = json!("metal-apple9-128g");
        mac["status"]["inventory"]["ramStep"] = json!(128);
        let mac_rep = &nodes_report_simple(&Value::Null, &[mac], now)[0]["machine"];
        assert_eq!(mac_rep["shares_host_memory"], true);
        assert_eq!(mac_rep["class"], "metal-apple9-128g");
        assert_eq!(mac_rep["ram_step"], 128);
    }

    #[test]
    fn nodes_report_headroom_and_allocatable_bytes_without_downloading_pod_poisoning() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let now = DateTime::parse_from_rfc3339("2026-01-01T00:00:50Z")
            .unwrap()
            .with_timezone(&Utc);
        let make_spark = |node_name: &str, free_gib: u64| {
            let mut n = node();
            n["metadata"]["name"] = json!(node_name);
            n["status"]["inventory"]["deviceMemoryBytes"] = json!(124 * GIB);
            n["status"]["inventory"]["hostMemoryBytes"] = json!(124 * GIB);
            n["status"]["live"]["deviceFreeBytes"] = json!(free_gib * GIB);
            n["status"]["live"]["hostAvailableBytes"] = json!(free_gib * GIB);
            n
        };

        // 1. Idle Spark: exact live_free - default headroom (2 GiB).
        let mut cache = HashMap::new();
        let spark0 = make_spark("spark-0", 111);
        let spark3 = make_spark("spark-3", 111);
        let r = nodes_report(
            &Value::Null,
            &[spark0.clone(), spark3.clone()],
            &[],
            &[],
            &mut cache,
            now,
        );
        assert_eq!(r[0]["headroom_bytes"], 2 * GIB);
        assert_eq!(r[0]["live"]["allocatable_bytes"], 109 * GIB);
        assert_eq!(r[1]["live"]["allocatable_bytes"], 109 * GIB);

        // 2. Downloading/fetching pod on spark-3 (40 GiB budget, 0 resident): NEVER inflates
        // allocatable_bytes to 122 GiB; keeps cached clean 109 GiB baseline.
        let fetching_model = json!({
            "metadata": {"name": "qwen4-live"},
            "spec": {"memoryBytes": 40 * GIB},
            "status": {"replicas": [{
                "index": 0, "state": "fetching",
                "ranks": [{"rank": 0, "node": "spark-3", "pod": "qwen4-live-0-0", "state": "fetching"}]
            }]}
        });
        let r2 = nodes_report(
            &Value::Null,
            &[spark0.clone(), spark3.clone()],
            std::slice::from_ref(&fetching_model),
            &[],
            &mut cache,
            now,
        );
        assert_eq!(r2[1]["live"]["allocatable_bytes"], 109 * GIB);

        // 3. Fresh operator restart (empty cache) while spark-3 is fetching: omits allocatable_bytes
        // on spark-3 rather than poisoning the class; idle spark-0 still reports 109 GiB.
        let mut fresh_cache = HashMap::new();
        let r3 = nodes_report(
            &Value::Null,
            &[spark0.clone(), spark3.clone()],
            &[fetching_model],
            &[],
            &mut fresh_cache,
            now,
        );
        assert_eq!(r3[0]["live"]["allocatable_bytes"], 109 * GIB);
        assert!(r3[1]["live"].get("allocatable_bytes").is_none());

        // 4. Steady-state running single-rank pod with measured residentBytes (38 GiB, budget 40 GiB)
        // on spark-3 (73 GiB free): reconstructs 73 + 38 - 2 = 109 GiB (not 73 + 40 - 2 = 111 GiB).
        let spark3_busy = make_spark("spark-3", 73);
        let running_model = json!({
            "metadata": {"name": "qwen4-live"},
            "spec": {"memoryBytes": 40 * GIB},
            "status": {"replicas": [{
                "index": 0, "state": "running",
                "ranks": [{"rank": 0, "node": "spark-3", "pod": "qwen4-live-0-0", "state": "running", "residentBytes": 38 * GIB}]
            }]}
        });
        let running_pod = json!({
            "metadata": {"name": "qwen4-live-0-0", "labels": {"kindlingai.dev/model": "qwen4-live"}},
            "spec": {"nodeName": "spark-3"},
            "status": {"phase": "Running"}
        });
        let r4 = nodes_report(
            &Value::Null,
            &[spark3_busy],
            &[running_model],
            &[running_pod],
            &mut fresh_cache,
            now,
        );
        assert_eq!(r4[0]["live"]["allocatable_bytes"], 109 * GIB);

        // 5. Custom nodeClasses[*].headroomBytes (8 GiB) flows directly into headroom_bytes and allocatable_bytes.
        let custom_spec = json!({"nodeClasses": [{"name": "dgx", "headroomBytes": 8 * GIB}]});
        let r5 = nodes_report(&custom_spec, &[spark0], &[], &[], &mut fresh_cache, now);
        assert_eq!(r5[0]["headroom_bytes"], 8 * GIB);
        assert_eq!(r5[0]["live"]["allocatable_bytes"], 103 * GIB);
    }

    #[test]
    fn encoder_kind_follows_the_reservation() {
        let mut n = node();
        n["status"]["reservedFor"] = json!("contribution/c9");
        assert_eq!(crate::encoder::report(&n)["kind"], "contribution");
        assert_eq!(crate::encoder::report(&n)["id"], "c9");
        n["status"]["encoder"]["kind"] = json!("donate");
        assert_eq!(crate::encoder::report(&n)["kind"], "donate");
        n["status"]["encoder"]["state"] = Value::Null;
        assert!(crate::encoder::report(&n).is_null());
    }

    #[test]
    fn reports_startup_blocks_without_cluster_details() {
        let c = cluster();
        let desired = json!({"deployments": [deployment("d1", "qwen")]});
        let mut m = portal_model("d1", "qwen", "c1");
        m["metadata"]["generation"] = json!(2);
        m["status"] = json!({"observedGeneration": 2, "conditions": [
            {"type":"Ready","status":"False","reason":"storage_unavailable","message":"private claim"}],
            "replicas":[{"index":0,"state":"pending","reason":"waiting_for_catalog",
                "catalogWait":[{"node":"a","reason":"catalog_missing","repo":"private repo"}],
                "ranks":[{"rank":0,"node":"a","instanceId":"abc"}]}]});
        let report = replicas_report(&c, std::slice::from_ref(&m), &desired, &HashMap::new());
        assert_eq!(report.len(), 2);
        assert_eq!(
            report[1],
            json!({"deployment_id":"d1","replica":1,"start_seq":2,
            "state":"failed","reason":"storage_unavailable","ranks":[]})
        );
        m["metadata"]["generation"] = json!(3);
        let report = replicas_report(&c, &[m], &desired, &HashMap::new());
        assert_eq!(report[0]["ranks"][0]["reason"], "catalog_missing");
        assert!(!json!(report).to_string().contains("private"));
    }

    #[test]
    fn replicas_report_the_engine_they_fell_back_to() {
        let mut c = cluster();
        c["spec"]["engine"]["image"] = json!("ghcr.io/kindlingai/tessera:0.8.24");
        let desired = json!({"deployments": [deployment("d1", "qwen")]});
        let mut m = portal_model("d1", "qwen", "c1");
        let seq = m["spec"]["startSeq"].as_u64().unwrap_or(1);
        let (good, bad) = (
            "ghcr.io/kindlingai/tessera:0.8.23",
            "ghcr.io/kindlingai/tessera:0.8.24",
        );
        m["status"] = json!({"replicas": [
            {"index": 0, "startSeq": seq, "state": "running", "goodImage": good,
                "blocked": {"image": bad, "message": "the engine keeps crashing: boom"}},
            {"index": 1, "startSeq": seq, "state": "running", "goodImage": good},
            {"index": 2, "startSeq": seq, "state": "running", "goodImage": bad},
            {"index": 3, "startSeq": seq, "state": "pending"}]});
        let report = |c: &Value, m: &Value| {
            replicas_report(c, std::slice::from_ref(m), &desired, &HashMap::new())
        };

        let r = report(&c, &m);
        let engine = json!({"version": "0.8.23", "blocked": {"version": "0.8.24",
            "message": "the engine keeps crashing: boom"}});
        assert_eq!(r[0]["engine"], engine);
        // Only the replica that failed records the block. It holds its siblings back too.
        assert_eq!(r[1]["engine"], engine);
        // This replica runs the new image, and the last one has no image to fall back to.
        assert!(r[2].get("engine").is_none() && r[3].get("engine").is_none());

        // A replica that is still starting the working image reports it as well.
        m["status"]["replicas"][0]["state"] = json!("loading");
        assert_eq!(report(&c, &m)[0]["engine"], engine);

        // A tag without a release has no version to show.
        m["status"]["replicas"][0]["goodImage"] = json!("registry.local/tessera@sha256:abc");
        let r = report(&c, &m);
        assert!(r[0]["engine"]["version"].is_null());
        assert_eq!(r[0]["engine"]["blocked"]["version"], "0.8.24");

        // A new target or a new start tries again, so the old block no longer applies.
        let mut restarted = m.clone();
        restarted["spec"]["startSeq"] = json!(seq + 1);
        assert!(report(&c, &restarted)[0].get("engine").is_none());
        c["spec"]["engine"]["image"] = json!("ghcr.io/kindlingai/tessera:0.8.25");
        assert!(report(&c, &m)[0].get("engine").is_none());
    }

    #[test]
    fn replicas_cover_portal_models_the_portal_still_lists() {
        let c = cluster();
        let desired = json!({"deployments": [deployment("d1", "qwen")]});
        let mut live = portal_model("d1", "qwen", "c1");
        live["status"] = json!({"replicas": [{"index": 1, "startSeq": 2, "state": "loading", "ranks": [
            {"rank": 0, "node": "spark-1", "instanceId": "abc", "progress": {"done": 5, "total": 9}},
            {"rank": 1, "node": "spark-2"}]}]});
        let removed = portal_model("d2", "gone", "c1");
        let handwritten =
            json!({"metadata": {"name": "mine"}, "status": {"replicas": [{"index": 0}]}});
        let report = replicas_report(&c, &[live, removed, handwritten], &desired, &HashMap::new());
        assert_eq!(report.len(), 1);
        let r = &report[0];
        assert_eq!(
            (
                r["deployment_id"].as_str(),
                r["replica"].as_u64(),
                r["state"].as_str()
            ),
            (Some("d1"), Some(1), Some("loading"))
        );
        assert_eq!(
            r["ranks"].as_array().unwrap().len(),
            1,
            "a rank without an instance id is not reported"
        );
        assert_eq!(r["ranks"][0]["state"], "loading");
        assert_eq!(r["ranks"][0]["progress"], json!({"done": 5, "total": 9}));
    }

    #[test]
    fn manual_models_are_reported_read_only() {
        let manual = |n: &str, spec: Value| json!({"metadata": {"name": n}, "spec": spec});
        let mut running = manual(
            "run",
            json!({"workload": "embed", "replicas": 2, "memoryBytes": 7}),
        );
        running["status"] = json!({"replicas": [
            {"index": 0, "state": "running", "ranks": [
                {"rank": 0, "node": "a", "state": "running", "residentBytes": 5},
                {"rank": 1, "node": "b", "residentBytes": 0}]},
            {"index": 1, "state": "loading", "ranks": [{"rank": 0, "node": "c"}]},
            {"index": 2, "state": "running", "ranks": [{"rank": 0, "node": "gone"}]}]});
        let zero = manual(
            "zero",
            json!({"replicas": 0, "placement": {"nodes": [["a"]]}}),
        );
        let fresh = manual(
            "fresh",
            json!({"placement": {"mode": "Manual", "nodes": [["d"]]}}),
        );
        let auto = manual("auto", json!({"placement": {"mode": "Auto"}}));
        let mut portal = manual("p", json!({}));
        portal["metadata"]["labels"] = json!({LABEL_OWNER: OWNER_PORTAL});
        let mut deleting = manual("del", json!({}));
        deleting["metadata"]["deletionTimestamp"] = json!("2026-01-01T00:00:00Z");

        let r = manual_models_report(&[running, zero, fresh, auto, portal, deleting]);
        let names: Vec<_> = r.iter().map(|m| m["name"].as_str().unwrap()).collect();
        assert_eq!(names, ["run", "zero", "fresh"]);
        assert_eq!(
            (&r[0]["workload"], &r[0]["replicas"], &r[0]["memory_bytes"]),
            (&json!("embed"), &json!(2), &json!(7))
        );
        assert_eq!(
            r[0]["ranks"],
            json!([
                {"node": "a", "replica": 0, "rank": 0, "state": "running", "resident_bytes": 5},
                {"node": "b", "replica": 0, "rank": 1, "state": "running", "resident_bytes": null},
                {"node": "c", "replica": 1, "rank": 0, "state": "loading", "resident_bytes": null}])
        );
        assert_eq!((&r[1]["ranks"], &r[1]["replicas"]), (&json!([]), &json!(0)));
        assert_eq!(r[2]["workload"], "llm");
        assert!(r[2]["memory_bytes"].is_null());
        assert_eq!(
            r[2]["ranks"],
            json!([{"node": "d", "replica": 0, "rank": 0, "state": "pending", "resident_bytes": null}])
        );
    }

    #[test]
    fn response_handling() {
        let mut p = Portal::default();
        let resp = json!({"generation": 3, "interval_s": 1, "cluster_id": "k1", "nodes": {"spark-1": "m1"},
            "desired": {"deployments": []}});
        assert!(p.absorb(&resp).unwrap().is_some());
        assert_eq!(
            (p.generation, p.interval),
            (Some(3), Some(Duration::from_secs(5)))
        );
        let mut nodes = [node()];
        assign_machines(&mut nodes, &resp["nodes"]);
        assert_eq!(nodes[0]["status"]["machineId"], "m1");

        p.applied = 3;
        let same = json!({"generation": 3, "interval_s": 10, "cluster_id": "k1", "desired": null});
        assert!(p.absorb(&same).unwrap().is_none());
        assert_eq!(p.applied, 3);

        // The token moved to a different portal cluster: ask for its state again at once.
        let other = json!({"generation": 3, "interval_s": 10, "cluster_id": "k2", "desired": null});
        assert!(p.absorb(&other).unwrap().is_none());
        assert_eq!((p.applied, p.immediate), (0, true));

        for bad in [
            json!({"cluster_id": "k1"}),
            json!({"generation": 1}),
            json!({"generation": 1, "cluster_id": "k1", "desired": {"deployments": 4}}),
        ] {
            assert!(p.absorb(&bad).is_err());
        }
    }

    #[test]
    fn state_secret_round_trip_and_rejections() {
        let desired = json!({"deployments": [deployment("d1", "qwen")]});
        let enc = |s: &Value| json!({"data": {"state": STANDARD.encode(s.to_string())}});
        let good =
            json!({"url": "https://p", "cluster_id": "k1", "generation": 4, "desired": desired});
        let (g, id, d) = parse_state(&enc(&good), "https://p").unwrap();
        assert_eq!((g, id.as_deref(), d), (4, Some("k1"), desired.clone()));
        assert!(parse_state(&enc(&good), "https://other").is_none());
        assert!(
            parse_state(
                &enc(&json!({"url": "https://p", "generation": 4, "desired": {}})),
                "https://p"
            )
            .is_none()
        );
        assert!(parse_state(&json!({"data": {"state": "!!"}}), "https://p").is_none());
    }

    #[test]
    fn status_and_condition_report_the_link() {
        let mut p = Portal {
            configured: true,
            ..Default::default()
        };
        assert_eq!(p.condition(&Value::Null)["reason"], "Connecting");
        p.link = Link::Unauthorized;
        let c = p.condition(&Value::Null);
        assert_eq!(
            (c["status"].as_str(), c["reason"].as_str()),
            (Some("False"), Some("Unauthorized"))
        );
        p.link = Link::Unsupported("upgrade".into());
        assert_eq!(p.condition(&Value::Null)["message"], "upgrade");
        p.link = Link::Linked;
        p.cluster_id = Some("k1".into());
        p.generation = Some(2);
        p.applied = 2;
        p.notes = vec!["x: collision".into()];
        assert_eq!(p.condition(&Value::Null)["status"], "True");
        let s = p.status();
        assert_eq!(s["clusterId"], "k1");
        assert_eq!(s["appliedGeneration"], 2);
        assert_eq!(s["error"], "x: collision");
        assert_eq!(
            Portal::default().condition(&Value::Null)["reason"],
            "Offline"
        );
    }

    /// Answers each connection with the next canned response after reading the whole request.
    async fn serve(replies: Vec<String>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            for reply in replies {
                let (mut s, _) = listener.accept().await.unwrap();
                let mut buf = vec![];
                let mut chunk = [0u8; 4096];
                loop {
                    let n = s.read(&mut chunk).await.unwrap();
                    buf.extend_from_slice(&chunk[..n]);
                    let text = String::from_utf8_lossy(&buf).to_lowercase();
                    if let Some(end) = text.find("\r\n\r\n") {
                        let len = text[..end]
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length: "))
                            .and_then(|v| v.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if buf.len() >= end + 4 + len || n == 0 {
                            break;
                        }
                    } else if n == 0 {
                        break;
                    }
                }
                s.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        format!("http://{addr}")
    }

    fn reply(status: &str, headers: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\n{headers}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    #[tokio::test]
    async fn sync_replies_are_classified() {
        let url = serve(vec![
            reply("200 OK", "", r#"{"generation":1}"#),
            reply("401 Unauthorized", "", r#"{"error":"bad token"}"#),
            reply(
                "426 Upgrade Required",
                "X-Protocol-Versions: 2,3\r\n",
                r#"{"error":"old"}"#,
            ),
            reply("500 Internal Server Error", "", r#"{"error":"boom"}"#),
        ])
        .await;
        let http = reqwest::Client::new();
        let go = || async {
            post(
                &http,
                &format!("{url}/api/v1/kubernetes/sync"),
                "kdk_x",
                &json!({}),
            )
            .await
        };
        assert!(matches!(go().await, Reply::Ok(v) if v["generation"] == 1));
        assert!(matches!(go().await, Reply::Unauthorized));
        assert!(matches!(go().await, Reply::Unsupported(m) if m.contains("2,3")));
        assert!(matches!(go().await, Reply::Rejected(500, m) if m == "boom"));
        // A port nobody listens on.
        let closed = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let refused = post(&http, &format!("http://{closed}/x"), "kdk_x", &json!({})).await;
        assert!(matches!(refused, Reply::Failed(m) if m.contains("unreachable")));
    }

    #[tokio::test]
    async fn encoder_key_outcomes() {
        let url = serve(vec![
            reply("200 OK", "", r#"{"key":"cf_abc"}"#),
            reply("403 Forbidden", "", r#"{"error":"donation_disabled"}"#),
            reply("429 Too Many Requests", "", r#"{"error":"rate_limited"}"#),
            reply("502 Bad Gateway", "", r#"{"error":"campfire_unavailable"}"#),
            reply("200 OK", "", r#"{}"#),
        ])
        .await;
        let http = reqwest::Client::new();
        let key = || mint_key(&http, &url, "kdk_x", "spark-1");
        assert_eq!(key().await.unwrap().as_deref(), Some("cf_abc"));
        assert_eq!(key().await.unwrap(), None);
        assert!(key().await.unwrap_err().to_string().contains("429"));
        assert!(key().await.unwrap_err().to_string().contains("502"));
        assert!(key().await.is_err());
    }

    #[test]
    fn apply_errors_and_rank_details_flow_to_portal_report() {
        let c = cluster();
        let desired = json!({
            "deployments": [deployment("d1", "qwen"), deployment("d2", "clef")]
        });
        let mut live = portal_model("d1", "qwen", "c1");
        live["status"] = json!({
            "replicas": [
                {
                    "index": 0,
                    "startSeq": 2,
                    "state": "loading",
                    "ranks": [{
                        "rank": 0,
                        "node": "spark-1",
                        "instanceId": "abc123456789",
                        "state": "loading",
                        "progress": {"done": 5, "total": 10},
                        "step": "Loading weights",
                        "detail": "Loading weights"
                    }]
                },
                {
                    "index": 1,
                    "startSeq": 2,
                    "state": "pending",
                    "reason": "no_fit",
                    "message": "spark-1: 32.5 GiB free (need 94.3 GiB)",
                    "ranks": []
                }
            ]
        });
        let mut apply_errors = HashMap::new();
        apply_errors.insert("d2".to_string(), "spec.workload invalid".to_string());
        let report = replicas_report(&c, &[live], &desired, &apply_errors);
        assert_eq!(report[0]["ranks"][0]["step"], "Loading weights");
        assert_eq!(report[0]["ranks"][0]["detail"], "Loading weights");
        assert_eq!(
            report[1]["detail"],
            "spark-1: 32.5 GiB free (need 94.3 GiB)"
        );
        let d2_reps: Vec<&Value> = report
            .iter()
            .filter(|r| r["deployment_id"] == "d2")
            .collect();
        assert_eq!(d2_reps.len(), 2);
        assert_eq!(d2_reps[0]["state"], "failed");
        assert_eq!(d2_reps[0]["reason"], "apply_failed");
        assert_eq!(d2_reps[0]["detail"], "spec.workload invalid");
    }

    #[test]
    fn maintenance_from_portal_precedence_validation_and_sync_report() {
        let now: DateTime<Utc> = "2026-06-15T12:00:00Z".parse().unwrap();
        let mut c = cluster();
        c["spec"]["portal"] = json!({"url": "https://app.kindlingai.dev"});
        let desired = json!({
            "deployments": [],
            "rollout": {
                "maintenance": {
                    "windows": [{"days": ["sat"], "start": "02:00", "duration_minutes": 240}]
                }
            }
        });

        // Without spec.maintenance, desired.rollout.maintenance is used and reported in sync.
        let eff = maintenance::resolve(&c["spec"], &desired, now);
        assert_eq!(eff.source, kindling_api::MaintenanceSource::Portal);
        assert_eq!(eff.state, kindling_api::MaintenanceState::Closed);
        let pending = PendingVersions {
            engine: Some("0.8.4".into()),
            ..Default::default()
        };
        let body = sync_body(
            &c,
            &[],
            &[],
            &[],
            &mut HashMap::new(),
            &desired,
            &HashMap::new(),
            "v1.34.1",
            1,
            false,
            json!([]),
            vec![],
            &eff,
            &pending,
            now,
        );
        assert_eq!(body["channel"], "stable");
        let rc = &body["rollout_control"];
        assert_eq!(rc["ha"], json!({"source": "none", "default": false}));
        assert_eq!(rc["maintenance"]["source"], "portal");
        assert_eq!(rc["maintenance"]["state"], "closed");
        assert_eq!(
            rc["maintenance"]["windows"],
            json!([{"days": ["sat"], "start": "02:00", "duration_minutes": 240}])
        );
        assert_eq!(
            rc["maintenance"]["pending"],
            json!({"engine": "0.8.4", "model_loader": null, "mentat": null})
        );
        assert!(rc["maintenance"]["next_start"].is_i64());

        // When spec.maintenance is set, it wins over desired.rollout.maintenance.
        let mut with_spec = c.clone();
        with_spec["spec"]["channel"] = json!("canary");
        with_spec["spec"]["maintenance"] = json!({
            "windows": [{"start": "11:00", "durationMinutes": 120}]
        });
        let eff = maintenance::resolve(&with_spec["spec"], &desired, now);
        assert_eq!(eff.source, kindling_api::MaintenanceSource::Cluster);
        assert_eq!(eff.state, kindling_api::MaintenanceState::Open);
        let body = sync_body(
            &with_spec,
            &[],
            &[],
            &[],
            &mut HashMap::new(),
            &desired,
            &HashMap::new(),
            "v1.34.1",
            1,
            false,
            json!([]),
            vec![],
            &eff,
            &PendingVersions::default(),
            now,
        );
        assert_eq!(body["channel"], "canary");
        assert_eq!(body["rollout_control"]["maintenance"]["source"], "cluster");
        assert_eq!(body["rollout_control"]["maintenance"]["state"], "open");
        with_spec["spec"]["channel"] = json!("pinned");
        let body = sync_body(
            &with_spec,
            &[],
            &[],
            &[],
            &mut HashMap::new(),
            &desired,
            &HashMap::new(),
            "v1.34.1",
            1,
            false,
            json!([]),
            vec![],
            &eff,
            &PendingVersions::default(),
            now,
        );
        assert_eq!(body["channel"], "stable");

        // An invalid portal schedule is reported in status.portal.error without being applied.
        let bad_desired = json!({
            "deployments": [],
            "rollout": {
                "maintenance": {
                    "windows": [{"days": ["sat"], "start": "25:00", "duration_minutes": 60}]
                }
            }
        });
        let p = plan(&c, &[], &bad_desired);
        assert_eq!(p.notes.len(), 1);
        assert!(p.notes[0].contains("rollout.maintenance"));
        let mut portal = Portal {
            configured: true,
            notes: p.notes,
            ..Default::default()
        };
        assert!(
            portal.status()["error"]
                .as_str()
                .unwrap()
                .contains("rollout.maintenance")
        );
        let eff = maintenance::resolve(&c["spec"], &bad_desired, now);
        assert!(!eff.is_open());
        assert_eq!(eff.state, kindling_api::MaintenanceState::Invalid);
        assert!(eff.schedule.is_none());
        portal.notes.clear();
        assert!(portal.status().get("error").is_none());
    }

    #[test]
    fn ha_deployment_mapping_cluster_default_precedence_and_successor_reporting() {
        let now = DateTime::parse_from_rfc3339("2026-06-15T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        // 1. Deployment `ha` maps to `spec.rollout.highAvailability`, tracks drift, rejects bad types.
        let mut d = deployment("d1", "qwen");
        let inherit = render(&d).unwrap();
        assert!(inherit["spec"].get("rollout").is_none());

        d["ha"] = json!(true);
        let on = render(&d).unwrap();
        assert_eq!(on["spec"]["rollout"]["highAvailability"], true);
        d["ha"] = json!(false);
        let off = render(&d).unwrap();
        assert_eq!(off["spec"]["rollout"]["highAvailability"], false);

        let mut live_defaulted = inherit.clone();
        live_defaulted["spec"]["rollout"] = json!(null);
        assert!(!differs(&live_defaulted, &inherit));
        live_defaulted["spec"]["rollout"] = json!({"highAvailability": null});
        assert!(!differs(&live_defaulted, &inherit));
        assert!(differs(&live_defaulted, &on));
        assert!(differs(&live_defaulted, &off));
        assert!(differs(&on, &off));
        assert!(differs(&off, &inherit));

        d["ha"] = json!("yes");
        assert!(render(&d).is_err());

        // 2. Cluster default resolves: model override > cluster spec > desired.rollout.ha > false.
        let mut c = cluster();
        c["spec"]["portal"] = json!({"url": "https://app.kindlingai.dev"});
        let desired_none = json!({"deployments": []});
        let desired_portal_on = json!({"deployments": [], "rollout": {"ha": true}});
        let desired_portal_off = json!({"deployments": [], "rollout": {"ha": false}});

        assert_eq!(
            maintenance::resolve_ha(&c["spec"], &desired_none).portal_report(),
            json!({"source": "none", "default": false})
        );
        assert_eq!(
            maintenance::resolve_ha(&c["spec"], &desired_portal_on).portal_report(),
            json!({"source": "portal", "default": true})
        );
        assert_eq!(
            maintenance::resolve_ha(&c["spec"], &desired_portal_off).portal_report(),
            json!({"source": "portal", "default": false})
        );

        // Cluster spec wins over portal desired.rollout.ha.
        let mut c_spec_off = c.clone();
        c_spec_off["spec"]["rollout"] = json!({"highAvailability": false});
        assert_eq!(
            maintenance::resolve_ha(&c_spec_off["spec"], &desired_portal_on).portal_report(),
            json!({"source": "cluster", "default": false})
        );
        let mut c_spec_on = c.clone();
        c_spec_on["spec"]["rollout"] = json!({"highAvailability": true});
        assert_eq!(
            maintenance::resolve_ha(&c_spec_on["spec"], &desired_portal_off).portal_report(),
            json!({"source": "cluster", "default": true})
        );

        // Model override wins over cluster and portal defaults.
        maintenance::resolve_ha(&c["spec"], &desired_portal_on).apply_to_spec(&mut c["spec"]);
        assert!(maintenance::effective_ha(&c, &inherit));
        assert!(!maintenance::effective_ha(&c, &off));
        assert!(!maintenance::effective_ha(&c_spec_off, &inherit));
        assert!(maintenance::effective_ha(&c_spec_off, &on));

        // Sync body carries rollout_control.ha.
        let eff = maintenance::resolve(&c["spec"], &desired_portal_on, now);
        let body = sync_body(
            &c,
            &[],
            &[],
            &[],
            &mut HashMap::new(),
            &desired_portal_on,
            &HashMap::new(),
            "v1.34.1",
            1,
            false,
            json!([]),
            vec![],
            &eff,
            &PendingVersions::default(),
            now,
        );
        assert_eq!(
            body["rollout_control"]["ha"],
            json!({"source": "portal", "default": true})
        );

        // Invalid desired.rollout.ha is noted in plan.notes.
        let bad_ha = json!({"deployments": [], "rollout": {"ha": "on"}});
        let p = plan(&c, &[], &bad_ha);
        assert!(p.notes.iter().any(|n| n.contains("rollout.ha")));

        // 3. replicas_report keeps reporting the serving primary replica alongside a separate
        // `next` object carrying the successor's trigger, node, state, progress, step, and detail.
        let desired = json!({"deployments": [deployment("d1", "qwen")]});
        let mut live = portal_model("d1", "qwen", "c1");
        let long_detail = "x".repeat(300);
        live["status"] = json!({
            "replicas": [
                {
                    "index": 0,
                    "startSeq": 2,
                    "state": "running",
                    "endpoint": "10.1.1.1:8080",
                    "ranks": [{"rank": 0, "node": "spark-1", "pod": "qwen-0-0", "instanceId": "inst00000001", "state": "running"}],
                    "next": {
                        "reason": "restart",
                        "startSeq": 4,
                        "state": "loading",
                        "ranks": [{
                            "rank": 0,
                            "node": "spark-5",
                            "pod": "qwen-0-0-b",
                            "state": "loading",
                            "progress": {"done": 6, "total": 10},
                            "step": "Loading weights",
                            "detail": long_detail
                        }]
                    }
                },
                {
                    "index": 1,
                    "startSeq": 2,
                    "state": "running",
                    "endpoint": "10.1.1.2:8080",
                    "ranks": [{"rank": 0, "node": "spark-2", "pod": "qwen-1-0", "instanceId": "inst00000002", "state": "running"}],
                    "next": {
                        "reason": "rebalance",
                        "startSeq": 4,
                        "state": "pending",
                        "message": "spark-2: 20.0 GiB free (need 40.0 GiB)",
                        "ranks": []
                    }
                }
            ]
        });
        let report = replicas_report(&c, &[live], &desired, &HashMap::new());
        assert_eq!(report.len(), 2);
        let r0 = &report[0];
        assert_eq!(r0["start_seq"], 2);
        assert_eq!(r0["state"], "running");
        assert_eq!(r0["ranks"][0]["node"], "spark-1");
        assert_eq!(r0["ranks"][0]["instance_id"], "inst00000001");
        assert_eq!(r0["ranks"][0]["state"], "running");
        let n0 = &r0["next"];
        assert_eq!(n0["trigger"], "restart");
        assert_eq!(n0["start_seq"], 4);
        assert_eq!(n0["state"], "loading");
        assert_eq!(n0["node"], "spark-5");
        assert_eq!(n0["progress"], json!({"done": 6, "total": 10}));
        assert_eq!(n0["step"], "Loading weights");
        let detail = n0["detail"].as_str().unwrap();
        assert!(
            detail.chars().count() <= 260,
            "len={}",
            detail.chars().count()
        );

        let r1 = &report[1];
        assert_eq!(r1["start_seq"], 2);
        assert_eq!(r1["state"], "running");
        assert_eq!(r1["ranks"][0]["node"], "spark-2");
        let n1 = &r1["next"];
        assert_eq!(n1["trigger"], "rebalance");
        assert_eq!(n1["start_seq"], 4);
        assert_eq!(n1["state"], "pending");
        assert_eq!(n1["reason"], "no_fit");
        assert!(n1.get("node").is_none());
        assert_eq!(n1["detail"], "spark-2: 20.0 GiB free (need 40.0 GiB)");
    }

    #[test]
    fn render_maps_and_validates_variants_and_tracks_drift() {
        let mut d = deployment("d1", "clef-2");
        d["variants"] = json!([
            {
                "catalog_id": "clef-2-spark",
                "revision": 4,
                "recipe_toml": "name = \"clef-2\"\n",
                "budget_bytes": 22_687_642_240u64,
                "disk_bytes": 0,
                "min_tesserax": "0.8.0",
                "profile": null,
                "knobs": {"max_model_len": 8192, "slots": null},
                "match": {"backend": "cuda", "device_match": "GB10", "min_memory_bytes": null}
            },
            {
                "catalog_id": "clef-2-strix-halo",
                "revision": 2,
                "recipe_toml": "name = \"clef-2\"\n[profile.fast]\n",
                "budget_bytes": 25_802_822_272u64,
                "disk_bytes": 0,
                "min_tesserax": "0.8.0",
                "profile": "fast",
                "knobs": {"slots": 4, "default_reasoning_effort": "low"},
                "match": {"backend": "rocm", "arch_match": "gfx1151"}
            }
        ]);
        let want = render(&d).unwrap();
        // Top-level fields stay as they are.
        assert_eq!(want["spec"]["memoryBytes"], 1000);
        assert_eq!(want["spec"]["recipe"]["toml"], "[model]\nname=\"x\"");
        let vars = want["spec"]["variants"].as_array().unwrap();
        assert_eq!(vars.len(), 2);
        assert_eq!(vars[0]["name"], "clef-2-spark");
        assert_eq!(vars[0]["memoryBytes"], 22_687_642_240u64);
        assert_eq!(vars[0]["knobs"], json!({"maxModelLen": 8192}));
        assert_eq!(
            vars[0]["match"],
            json!({"backend": "cuda", "device_match": "GB10"})
        );
        assert_eq!(vars[0]["minTesserax"], "0.8.0");
        assert!(vars[0].get("profile").is_none());
        assert_eq!(vars[1]["name"], "clef-2-strix-halo");
        assert_eq!(vars[1]["profile"], "fast");
        assert_eq!(
            vars[1]["knobs"],
            json!({"slots": 4, "defaultReasoningEffort": "low"})
        );

        // Round-tripping through ModelSpec (as main.rs does) causes no spurious drift.
        let mut live = want.clone();
        let typed: kindling_api::ModelSpec = serde_json::from_value(live["spec"].clone()).unwrap();
        live["spec"] = serde_json::to_value(typed).unwrap();
        assert!(!differs(&live, &want));

        // Changing a variant's budget or dropping variants counts as drift.
        let mut edited = live.clone();
        edited["spec"]["variants"][1]["memoryBytes"] = json!(30_000_000_000u64);
        assert!(differs(&edited, &want));
        let plain = render(&deployment("d1", "clef-2")).unwrap();
        assert!(plain["spec"].get("variants").is_none());
        assert!(differs(&live, &plain) && differs(&plain, &live));

        // Invalid variants are rejected.
        for bad in [
            json!("not-a-list"),
            json!([{"catalog_id": "", "recipe_toml": "x", "budget_bytes": 1}]),
            json!([{"catalog_id": "../bad", "recipe_toml": "x", "budget_bytes": 1}]),
            json!([{"catalog_id": "a", "recipe_toml": "x", "budget_bytes": 0}]),
            json!([
                {"catalog_id": "dup", "recipe_toml": "x", "budget_bytes": 1},
                {"catalog_id": "dup", "recipe_toml": "x", "budget_bytes": 1}
            ]),
            json!([{"catalog_id": "a", "recipe_toml": "x", "budget_bytes": 1, "match": "cuda"}]),
        ] {
            let mut bad_d = deployment("d1", "clef-2");
            bad_d["variants"] = bad.clone();
            assert!(render(&bad_d).is_err(), "{bad}");
        }
    }

    #[test]
    fn sync_announces_float_control_and_reports_replica_catalog_id() {
        let c = cluster();
        let mut d_float = deployment("d1", "clef");
        d_float["variants"] = json!([
            {"catalog_id": "clef-spark", "recipe_toml": "x", "budget_bytes": 1000, "match": {"backend": "cuda"}},
            {"catalog_id": "clef-strix", "recipe_toml": "y", "budget_bytes": 2000, "match": {"backend": "rocm"}}
        ]);
        let d_pinned = deployment("d2", "qwen");
        let desired = json!({"deployments": [d_float.clone(), d_pinned.clone()]});

        let mut m_float = render(&d_float).unwrap();
        m_float["metadata"]["ownerReferences"] = json!([{"controller": true, "uid": "c1"}]);
        m_float["status"] = json!({
            "replicas": [
                {
                    "index": 0, "startSeq": 2, "state": "running", "variant": "clef-spark",
                    "ranks": [{"rank": 0, "node": "spark-1", "instanceId": "inst00000001", "state": "running"}]
                },
                {
                    "index": 1, "startSeq": 2, "state": "running", "variant": "clef-spark",
                    "ranks": [{"rank": 0, "node": "spark-2", "instanceId": "inst00000002", "state": "running"}],
                    "next": {
                        "reason": "move", "startSeq": 2, "state": "loading", "variant": "clef-strix",
                        "ranks": [{"rank": 0, "node": "strix-1", "state": "loading"}]
                    }
                }
            ]
        });

        let mut m_pinned = portal_model("d2", "qwen", "c1");
        m_pinned["status"] = json!({
            "replicas": [{
                "index": 0, "startSeq": 2, "state": "running",
                "ranks": [{"rank": 0, "node": "spark-1", "instanceId": "inst00000003", "state": "running"}]
            }]
        });

        let now = Utc::now();
        let maint = maintenance::resolve(&c["spec"], &desired, now);
        let body = sync_body(
            &c,
            &[],
            &[m_float, m_pinned],
            &[],
            &mut HashMap::new(),
            &desired,
            &HashMap::new(),
            "v1.34.1",
            1,
            false,
            json!([]),
            vec![],
            &maint,
            &PendingVersions::default(),
            now,
        );
        assert_eq!(body["float_control"], true);
        assert_eq!(body["recipe_json"], true);
        let reps = body["replicas"].as_array().unwrap();
        assert_eq!(reps.len(), 3);
        assert_eq!(reps[0]["catalog_id"], "clef-spark");
        assert_eq!(reps[1]["catalog_id"], "clef-spark");
        assert_eq!(reps[1]["next"]["catalog_id"], "clef-strix");
        assert_eq!(reps[1]["next"]["node"], "strix-1");
        assert_eq!(reps[1]["next"]["trigger"], "move");
        assert!(reps[2].get("catalog_id").is_none());
    }

    #[test]
    fn render_maps_recipe_json_beside_or_instead_of_recipe_toml() {
        let deployment = |recipe: Value, variant: Value| {
            let mut d = json!({"deployment_id": "d", "name": "a", "budget_bytes": 1000,
                "variants": [{"catalog_id": "v", "budget_bytes": 10}]});
            d.as_object_mut()
                .unwrap()
                .extend(recipe.as_object().unwrap().clone());
            d["variants"][0]
                .as_object_mut()
                .unwrap()
                .extend(variant.as_object().unwrap().clone());
            render(&d)
        };
        let want = deployment(json!({"recipe_toml": "t"}), json!({"recipe_toml": "v"})).unwrap();
        // The TOML alone renders as it always did.
        assert_eq!(want["spec"]["recipe"], json!({"toml": "t"}));
        assert_eq!(want["spec"]["variants"][0]["recipe"], json!({"toml": "v"}));
        let want = deployment(
            json!({"recipe_toml": "t", "recipe_json": "{}"}),
            json!({"recipe_toml": "v", "recipe_json": "{\"v\":1}"}),
        )
        .unwrap();
        assert_eq!(want["spec"]["recipe"], json!({"toml": "t", "json": "{}"}));
        assert_eq!(
            want["spec"]["variants"][0]["recipe"],
            json!({"toml": "v", "json": "{\"v\":1}"})
        );
        let want = deployment(
            json!({"recipe_toml": "", "recipe_json": "{}"}),
            json!({"recipe_json": "{\"v\":1}"}),
        )
        .unwrap();
        assert_eq!(want["spec"]["recipe"], json!({"json": "{}"}));
        assert_eq!(
            want["spec"]["variants"][0]["recipe"],
            json!({"json": "{\"v\":1}"})
        );
        assert!(deployment(json!({}), json!({"recipe_json": "{}"})).is_err());
        assert!(deployment(json!({"recipe_json": "{}"}), json!({})).is_err());
    }

    #[test]
    fn a_recipe_sent_as_json_is_a_change_only_when_the_texts_change() {
        let d = |extra: Value| {
            let mut d = json!({"deployment_id": "d", "name": "a", "budget_bytes": 1000,
                "recipe_toml": "t"});
            d.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            d
        };
        let live = render(&d(json!({}))).unwrap();
        assert!(!differs(&live, &render(&d(json!({}))).unwrap()));
        assert!(differs(
            &live,
            &render(&d(json!({"recipe_json": "{}"}))).unwrap()
        ));
        let both = render(&d(json!({"recipe_json": "{}"}))).unwrap();
        assert!(!differs(
            &both,
            &render(&d(json!({"recipe_json": "{}"}))).unwrap()
        ));
        let json_only = render(&d(json!({"recipe_toml": "", "recipe_json": "{}"}))).unwrap();
        assert!(differs(&both, &json_only));
    }

    #[test]
    fn render_maps_optional_host_memory_bytes_on_deployment_and_variants() {
        // Absent host memory stays omitted (backward-compatible).
        let base = render(&deployment("d1", "gemma")).unwrap();
        assert!(base["spec"].get("hostMemoryBytes").is_none());

        // Accepts either `host_memory_bytes` or `host_bytes` on deployments and variants.
        let mut d = deployment("d1", "gemma");
        d["host_memory_bytes"] = json!(42_949_672_960u64);
        d["variants"] = json!([
            {
                "catalog_id": "gemma-discrete",
                "recipe_toml": "name = \"gemma\"\n",
                "budget_bytes": 24_000_000_000u64,
                "host_bytes": 40_000_000_000u64,
            },
            {
                "catalog_id": "gemma-unified",
                "recipe_toml": "name = \"gemma\"\n",
                "budget_bytes": 64_000_000_000u64,
                "host_memory_bytes": 0,
            }
        ]);
        let want = render(&d).unwrap();
        assert_eq!(want["spec"]["hostMemoryBytes"], 42_949_672_960u64);
        assert_eq!(
            want["spec"]["variants"][0]["hostMemoryBytes"],
            40_000_000_000u64
        );
        assert!(want["spec"]["variants"][1].get("hostMemoryBytes").is_none());

        // Top-level `host_bytes` alias works too.
        let mut d_alias = deployment("d1", "gemma");
        d_alias["host_bytes"] = json!(42_949_672_960u64);
        let want_alias = render(&d_alias).unwrap();
        assert_eq!(want_alias["spec"]["hostMemoryBytes"], 42_949_672_960u64);

        // Round-trip through ModelSpec causes no drift; changing hostMemoryBytes triggers drift.
        let mut live = want.clone();
        let typed: kindling_api::ModelSpec = serde_json::from_value(live["spec"].clone()).unwrap();
        live["spec"] = serde_json::to_value(typed).unwrap();
        assert!(!differs(&live, &want));

        let mut edited = live.clone();
        edited["spec"]["hostMemoryBytes"] = json!(10_000_000_000u64);
        assert!(differs(&edited, &want));

        let mut edited_var = live.clone();
        edited_var["spec"]["variants"][0]["hostMemoryBytes"] = json!(30_000_000_000u64);
        assert!(differs(&edited_var, &want));

        // Non-integer values are rejected.
        let mut bad = deployment("d1", "gemma");
        bad["host_bytes"] = json!("40Gi");
        assert!(render(&bad).is_err());

        // Variant match maps `shares_host_memory` -> `sharesHostMemory` and accepts v2 IDs.
        let mut dv = deployment("d1", "qwen");
        dv["variants"] = json!([{
            "catalog_id": "qwen/cuda-sm_121:exlr8",
            "recipe_toml": "name = \"qwen\"\n",
            "budget_bytes": 16_000_000_000u64,
            "match": {"backend": "cuda", "shares_host_memory": true}
        }]);
        let want = render(&dv).unwrap();
        assert_eq!(
            want["spec"]["variants"][0]["name"],
            "qwen/cuda-sm_121:exlr8"
        );
        assert_eq!(
            want["spec"]["variants"][0]["match"]["sharesHostMemory"],
            true
        );
        assert!(
            want["spec"]["variants"][0]["match"]
                .get("shares_host_memory")
                .is_none()
        );
        let mut live = want.clone();
        let typed: kindling_api::ModelSpec = serde_json::from_value(live["spec"].clone()).unwrap();
        live["spec"] = serde_json::to_value(typed).unwrap();
        assert!(!differs(&live, &want));

        dv["variants"][0]["match"]["shares_host_memory"] = json!("yes");
        assert!(render(&dv).is_err());

        // Top-level match normalizes shares_host_memory -> sharesHostMemory, strips nulls, and rejects bad types.
        let mut dm = deployment("d1", "qwen");
        dm["match"] = json!({"backend": "cuda", "shares_host_memory": true, "arch_match": null});
        let want_m = render(&dm).unwrap();
        let ann: Value = serde_json::from_str(
            want_m["metadata"]["annotations"][ANNOTATION_MATCH]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(ann, json!({"backend": "cuda", "sharesHostMemory": true}));

        dm["match"] = json!({"shares_host_memory": "yes"});
        assert!(render(&dm).is_err());
        dm["match"] = json!("cuda");
        assert!(render(&dm).is_err());
    }
}
