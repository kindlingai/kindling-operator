//! Usage for the portal sync (portal mode only).
//!
//! Gateways only route and count: each serves `GET :9090/internal/usage` with its boot id and its
//! bucket snapshots, and never forgets them. The operator keeps the latest snapshot per
//! `(boot id, instance, start)`, sums them across boot ids, joins the sum with the token counts it
//! scrapes from each running portal model's `/metrics` (bearer: the internal key), and hands the
//! result to the portal sync. The portal replaces a bucket by `(instance, start)`, so every bucket
//! carries cumulative totals and is sent again only when it differs from the last acknowledged copy.
//!
//! shortcut: merged request buckets and token counts live in memory; if the operator and a gateway
//! both restart inside one 5-minute bucket that bucket undercounts. Persist the cache if billing
//! ever depends on request counts.
//! shortcut: a scraped token delta lands in the bucket current at scrape time, so a request that
//! finishes just before a bucket edge can put its tokens one bucket late (at most one sync interval).

use crate::kubernetes::{Context, array};
use anyhow::{Context as _, Result, ensure};
use kindling_api::{LABEL_OWNER, OWNER_PORTAL};
use kindling_core::metrics::{
    BUCKET_SECS, bucket_start_for, now_epoch_ms, parse_prometheus_tokens,
};
use kindling_core::proto::UsageBucket;
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;
use tracing::warn;

const INTERNAL_KEY_SECRET: &str = "kindling-internal-key";
const INTERNAL_KEY_FIELD: &str = "api-key";
const GATEWAY_LABEL: &str = "kindling-gateway";
const GATEWAY_PORT: u16 = 9090;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
/// Cache entries (and sent records) older than this are dropped.
const KEEP_SECS: u64 = 26 * 3600;
/// The portal rejects buckets older than 25 h; stop sending a little before that.
const SEND_SECS: u64 = 25 * 3600 - 600;
/// A bucket cannot be busy for longer than it is long.
const MAX_BUSY_MS: u64 = BUCKET_SECS * 1000;

type Cell = (String, u64);

#[derive(Deserialize)]
struct Snapshot {
    boot_id: String,
    buckets: Vec<UsageBucket>,
}

struct Target {
    base: String,
    key: String,
    last: Option<(u64, u64)>,
    /// Last `tessera:prompt_tokens_cached_total` reading. `None` until the engine reports it.
    last_cached: Option<u64>,
    /// The pod started after the operator did: its first counter value is all new. A pod that was
    /// already running at operator start only sets the baseline.
    fresh: bool,
}

impl Target {
    /// Token delta since the previous scrape; a counter that went down restarted from zero.
    /// Cached is `None` when the engine predates the counter; that scrape adds no cache hits.
    fn observe(&mut self, prompt: u64, generation: u64, cached: Option<u64>) -> (u64, u64, u64) {
        let d = |cur: u64, prev: u64| if cur >= prev { cur - prev } else { cur };
        let (dp, dg) = match self.last {
            Some((p, g)) => (d(prompt, p), d(generation, g)),
            None if self.fresh => (prompt, generation),
            None => (0, 0),
        };
        let dc = match (cached, self.last_cached) {
            (None, _) => 0,
            (Some(cur), Some(prev)) => d(cur, prev),
            (Some(cur), None) if self.fresh && self.last.is_none() => cur,
            (Some(_), None) => 0,
        };
        self.last = Some((prompt, generation));
        if let Some(cur) = cached {
            self.last_cached = Some(cur);
        }
        (dp, dg, dc)
    }
}

pub struct Usage {
    first_pass: bool,
    targets: HashMap<String, Target>,
    /// Latest snapshot per gateway boot.
    gateway: HashMap<(String, String, u64), UsageBucket>,
    tokens: HashMap<Cell, (u64, u64, u64)>,
    /// Serialized copy last acknowledged by the portal.
    sent: HashMap<Cell, String>,
    pending: Vec<(Cell, String)>,
}

impl Default for Usage {
    fn default() -> Self {
        Self {
            first_pass: true,
            targets: HashMap::new(),
            gateway: HashMap::new(),
            tokens: HashMap::new(),
            sent: HashMap::new(),
            pending: Vec::new(),
        }
    }
}

/// `(running head instance id -> base URL, every head instance id)` of portal-managed models.
fn replicas(models: &[Value]) -> (BTreeMap<String, String>, HashSet<String>) {
    let (mut running, mut known) = (BTreeMap::new(), HashSet::new());
    for m in models
        .iter()
        .filter(|m| m["metadata"]["labels"][LABEL_OWNER] == OWNER_PORTAL)
    {
        for r in array(&m["status"]["replicas"]) {
            let Some(id) = array(&r["ranks"])
                .iter()
                .find(|k| k["rank"].as_u64().unwrap_or(0) == 0)
                .and_then(|k| k["instanceId"].as_str())
            else {
                continue;
            };
            known.insert(id.to_owned());
            if r["state"] == "running"
                && let Some(ep) = r["endpoint"].as_str().filter(|e| !e.is_empty())
            {
                running.insert(id.to_owned(), format!("http://{ep}"));
            }
        }
    }
    (running, known)
}

fn gateway_urls(pods: &[Value]) -> Vec<String> {
    pods.iter()
        .filter(|p| {
            p["metadata"]["labels"]["app.kubernetes.io/name"] == GATEWAY_LABEL
                && p["status"]["phase"] == "Running"
        })
        .filter_map(|p| p["status"]["podIP"].as_str().filter(|i| !i.is_empty()))
        .map(|ip| format!("http://{ip}:{GATEWAY_PORT}/internal/usage"))
        .collect()
}

async fn get(http: &reqwest::Client, url: &str, bearer: Option<&str>) -> Result<String> {
    let mut req = http.get(url).timeout(REQUEST_TIMEOUT);
    if let Some(b) = bearer {
        req = req.bearer_auth(b);
    }
    let resp = req.send().await?;
    ensure!(resp.status().is_success(), "{url}: {}", resp.status());
    Ok(resp.text().await?)
}

async fn scrape(http: &reqwest::Client, base: &str, key: &str) -> Result<(u64, u64, Option<u64>)> {
    Ok(parse_prometheus_tokens(
        &get(http, &format!("{base}/metrics"), Some(key)).await?,
    ))
}

async fn fetch_gateway(http: &reqwest::Client, url: &str) -> Result<Snapshot> {
    serde_json::from_str(&get(http, url, None).await?).with_context(|| url.to_owned())
}

fn add_hist(into: &mut [u64; 13], from: &[u64; 13]) {
    for (a, b) in into.iter_mut().zip(from) {
        *a = a.saturating_add(*b);
    }
}

impl Usage {
    /// Buckets for the next sync: those that changed since the last acknowledged copy.
    pub async fn prepare(
        &mut self,
        ctx: &Context,
        models: &[Value],
        pods: &[Value],
    ) -> Result<Vec<UsageBucket>> {
        let now_ms = now_epoch_ms();
        let (running, known) = replicas(models);
        let key = if running.is_empty() {
            None
        } else {
            ctx.secret(INTERNAL_KEY_SECRET, INTERNAL_KEY_FIELD)
                .await
                .map_err(|e| warn!("usage: token scrape skipped: {e:#}"))
                .ok()
        };
        // Replicas that are gone still get one last scrape: what they served since the previous one.
        let gone: HashSet<String> = self
            .targets
            .keys()
            .filter(|i| !running.contains_key(*i))
            .cloned()
            .collect();
        for (id, base) in &running {
            match (self.targets.get_mut(id), &key) {
                (Some(t), Some(k)) if t.base == *base => t.key.clone_from(k),
                (_, Some(k)) => {
                    // New replica, or the same instance on a new pod with fresh counters.
                    self.targets.insert(
                        id.clone(),
                        Target {
                            base: base.clone(),
                            key: k.clone(),
                            last: None,
                            last_cached: None,
                            fresh: !self.first_pass,
                        },
                    );
                }
                _ => {}
            }
        }
        if running.is_empty() || key.is_some() {
            self.first_pass = false;
        }
        let live: Vec<(String, Target)> = self.targets.drain().collect();
        let results =
            futures::future::join_all(live.iter().map(|(_, t)| scrape(&ctx.http, &t.base, &t.key)))
                .await;
        let start = bucket_start_for(now_ms / 1000);
        for ((id, mut t), res) in live.into_iter().zip(results) {
            match res {
                Ok((p, g, c)) => {
                    let (dp, dg, dc) = t.observe(p, g, c);
                    let e = self.tokens.entry((id.clone(), start)).or_default();
                    e.0 = e.0.saturating_add(dp);
                    e.1 = e.1.saturating_add(dg);
                    // Cached is a subset of prompt; clamp so a skewed scrape never reports more.
                    e.2 = e.2.saturating_add(dc).min(e.0);
                }
                Err(e) => warn!("usage: scrape {id}: {e:#}"),
            }
            if !gone.contains(&id) {
                self.targets.insert(id, t);
            }
        }
        let urls = gateway_urls(pods);
        for (url, res) in urls
            .iter()
            .zip(futures::future::join_all(urls.iter().map(|u| fetch_gateway(&ctx.http, u))).await)
        {
            match res {
                Ok(s) => self.ingest(s),
                Err(e) => warn!("usage: gateway {url}: {e:#}"),
            }
        }
        Ok(self.collect(&known, now_ms / 1000))
    }

    /// The portal accepted the last `prepare` output.
    pub fn ack(&mut self) {
        self.sent.extend(self.pending.drain(..));
    }

    fn ingest(&mut self, s: Snapshot) {
        for b in s.buckets {
            self.gateway
                .insert((s.boot_id.clone(), b.instance_id.clone(), b.start), b);
        }
    }

    fn collect(&mut self, known: &HashSet<String>, now: u64) -> Vec<UsageBucket> {
        self.gateway.retain(|(_, _, s), _| s + KEEP_SECS > now);
        self.tokens.retain(|(_, s), _| s + KEEP_SECS > now);
        self.sent.retain(|(_, s), _| s + KEEP_SECS > now);

        let mut merged: BTreeMap<Cell, UsageBucket> = BTreeMap::new();
        for ((_, id, start), b) in &self.gateway {
            let out = merged
                .entry((id.clone(), *start))
                .or_insert_with(|| UsageBucket {
                    instance_id: id.clone(),
                    start: *start,
                    prompt_tokens: 0,
                    generation_tokens: 0,
                    cached_prompt_tokens: 0,
                    busy_ms: 0,
                    routes: vec![],
                    by_key: BTreeMap::new(),
                    voice: None,
                });
            out.busy_ms = out.busy_ms.saturating_add(b.busy_ms).min(MAX_BUSY_MS);
            if let Some(v) = &b.voice {
                let voice = out.voice.get_or_insert_default();
                // The portal accepts only JSON-safe integer counts.
                let add = |n: &mut u64, delta| *n = n.saturating_add(delta).min((1 << 53) - 1);
                add(&mut voice.sessions, v.sessions);
                add(&mut voice.asr_chunks, v.asr_chunks);
                add(&mut voice.asr_misses, v.asr_misses);
                add(&mut voice.barge_ins, v.barge_ins);
                for (dst, src) in voice
                    .voice_to_voice_hist
                    .iter_mut()
                    .zip(v.voice_to_voice_hist)
                {
                    add(dst, src);
                }
            }
            for (k, n) in &b.by_key {
                let e = out.by_key.entry(k.clone()).or_default();
                *e = e.saturating_add(*n);
            }
            for r in &b.routes {
                match out.routes.iter_mut().find(|o| o.route == r.route) {
                    Some(o) => {
                        o.r2xx = o.r2xx.saturating_add(r.r2xx);
                        o.r4xx = o.r4xx.saturating_add(r.r4xx);
                        o.r5xx = o.r5xx.saturating_add(r.r5xx);
                        add_hist(&mut o.duration_hist, &r.duration_hist);
                        add_hist(&mut o.ttfb_hist, &r.ttfb_hist);
                    }
                    None => out.routes.push(r.clone()),
                }
            }
        }
        for (cell, (p, g, c)) in &self.tokens {
            let b = merged.entry(cell.clone()).or_insert_with(|| UsageBucket {
                instance_id: cell.0.clone(),
                start: cell.1,
                prompt_tokens: 0,
                generation_tokens: 0,
                cached_prompt_tokens: 0,
                busy_ms: 0,
                routes: vec![],
                by_key: BTreeMap::new(),
                voice: None,
            });
            b.prompt_tokens = *p;
            b.generation_tokens = *g;
            b.cached_prompt_tokens = (*c).min(*p);
        }

        self.pending.clear();
        let mut out = Vec::new();
        for (cell, mut b) in merged {
            // The portal drops buckets of unknown instances and of the wrong age.
            if !known.contains(&cell.0) || cell.1 + SEND_SECS <= now || cell.1 % BUCKET_SECS != 0 {
                continue;
            }
            b.routes.sort_by(|a, b| a.route.cmp(&b.route));
            let text = serde_json::to_string(&b).expect("bucket serializes");
            if self.sent.get(&cell) != Some(&text) {
                self.pending.push((cell, text));
                out.push(b);
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kindling_core::proto::RouteBucket;
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    const NOW: u64 = 1_000_000 * BUCKET_SECS;

    fn route(name: &str, ok: u64, slot: usize) -> RouteBucket {
        let mut h = [0; 13];
        h[slot] = ok;
        RouteBucket {
            route: name.into(),
            r2xx: ok,
            r4xx: 1,
            r5xx: 0,
            duration_hist: h,
            ttfb_hist: h,
        }
    }

    fn bucket(id: &str, start: u64, busy: u64, ok: u64, keys: &[(&str, u64)]) -> UsageBucket {
        UsageBucket {
            instance_id: id.into(),
            start,
            prompt_tokens: 0,
            generation_tokens: 0,
            cached_prompt_tokens: 0,
            busy_ms: busy,
            routes: vec![route("/v1/chat/completions", ok, 2)],
            by_key: keys.iter().map(|(k, n)| (k.to_string(), *n)).collect(),
            voice: None,
        }
    }

    fn snap(boot: &str, buckets: Vec<UsageBucket>) -> Snapshot {
        Snapshot {
            boot_id: boot.into(),
            buckets,
        }
    }

    fn known(ids: &[&str]) -> HashSet<String> {
        ids.iter().map(|i| i.to_string()).collect()
    }

    fn collect(u: &mut Usage, ids: &[&str]) -> Vec<UsageBucket> {
        u.collect(&known(ids), NOW)
    }

    #[test]
    fn merges_voice_counts_across_gateways_without_recounting_retries() {
        let mut u = Usage::default();
        let mut b = bucket("live", NOW, 0, 0, &[]);
        let voice = b.voice.get_or_insert_default();
        voice.sessions = 2;
        voice.voice_to_voice_hist[1] = 1;
        voice.asr_chunks = (1 << 53) - 1;
        for boot in ["a", "a", "b"] {
            u.ingest(snap(boot, vec![b.clone()]));
        }
        let merged = collect(&mut u, &["live"])[0].voice.unwrap();
        assert_eq!(merged.sessions, 4);
        assert_eq!(merged.voice_to_voice_hist[1], 2);
        assert_eq!(merged.asr_chunks, (1 << 53) - 1);
    }

    #[test]
    fn sums_gateways_and_ignores_duplicate_snapshots() {
        let mut u = Usage::default();
        let s = NOW - 600;
        u.ingest(snap(
            "a",
            vec![bucket("i1", s, 1000, 3, &[("key_1", 2), ("key_2", 1)])],
        ));
        u.ingest(snap("b", vec![bucket("i1", s, 2000, 4, &[("key_1", 5)])]));
        // The same gateway reports the same bucket again (never acknowledged), grown by one request.
        u.ingest(snap(
            "a",
            vec![bucket("i1", s, 1000, 3, &[("key_1", 2), ("key_2", 1)])],
        ));
        u.ingest(snap(
            "a",
            vec![bucket("i1", s, 1500, 4, &[("key_1", 3), ("key_2", 1)])],
        ));
        let out = collect(&mut u, &["i1"]);
        assert_eq!(out.len(), 1);
        let b = &out[0];
        assert_eq!(b.busy_ms, 3500);
        assert_eq!(b.by_key["key_1"], 8);
        assert_eq!(b.by_key["key_2"], 1);
        assert_eq!(b.routes.len(), 1);
        let r = &b.routes[0];
        assert_eq!((r.r2xx, r.r4xx), (8, 2));
        assert_eq!(r.duration_hist[2], 8);
        assert_eq!(r.ttfb_hist[2], 8);
    }

    #[test]
    fn keeps_a_restarted_gateways_earlier_counts() {
        let mut u = Usage::default();
        let s = NOW - 300;
        u.ingest(snap("old", vec![bucket("i1", s, 0, 10, &[])]));
        u.ingest(snap("new", vec![bucket("i1", s, 0, 2, &[])]));
        assert_eq!(collect(&mut u, &["i1"])[0].routes[0].r2xx, 12);
    }

    #[test]
    fn busy_time_is_clamped_to_the_bucket_length() {
        let mut u = Usage::default();
        let s = NOW - 300;
        u.ingest(snap("a", vec![bucket("i1", s, 250_000, 1, &[])]));
        u.ingest(snap("b", vec![bucket("i1", s, 250_000, 1, &[])]));
        assert_eq!(collect(&mut u, &["i1"])[0].busy_ms, 300_000);
    }

    #[test]
    fn merges_distinct_routes() {
        let mut u = Usage::default();
        let s = NOW - 300;
        let mut b = bucket("i1", s, 0, 1, &[]);
        b.routes.push(route("/v1/embeddings", 5, 0));
        u.ingest(snap("a", vec![b]));
        u.ingest(snap("b", vec![bucket("i1", s, 0, 1, &[])]));
        let r = &collect(&mut u, &["i1"])[0].routes;
        let names: Vec<_> = r.iter().map(|r| (r.route.as_str(), r.r2xx)).collect();
        assert_eq!(names, [("/v1/chat/completions", 2), ("/v1/embeddings", 5)]);
    }

    #[test]
    fn tokens_join_requests_and_survive_request_only_updates() {
        let mut u = Usage::default();
        let s = bucket_start_for(NOW);
        u.tokens.insert(("i1".into(), s), (100, 40, 70));
        // Tokens without any gateway traffic (client reached the pod directly).
        u.tokens.insert(("i2".into(), s), (7, 3, 2));
        u.ingest(snap("a", vec![bucket("i1", s, 10, 2, &[])]));
        let out = collect(&mut u, &["i1", "i2"]);
        assert_eq!(out.len(), 2);
        let i1 = out.iter().find(|b| b.instance_id == "i1").unwrap();
        assert_eq!(
            (
                i1.prompt_tokens,
                i1.generation_tokens,
                i1.cached_prompt_tokens,
                i1.routes[0].r2xx
            ),
            (100, 40, 70, 2)
        );
        let i2 = out.iter().find(|b| b.instance_id == "i2").unwrap();
        assert_eq!(
            (
                i2.prompt_tokens,
                i2.generation_tokens,
                i2.cached_prompt_tokens,
                i2.routes.len()
            ),
            (7, 3, 2, 0)
        );
        u.ack();
        // More requests arrive, no new tokens: the resent bucket must still carry the tokens.
        u.ingest(snap("a", vec![bucket("i1", s, 10, 3, &[])]));
        let out = collect(&mut u, &["i1", "i2"]);
        assert_eq!(out.len(), 1);
        assert_eq!(
            (
                out[0].prompt_tokens,
                out[0].cached_prompt_tokens,
                out[0].routes[0].r2xx
            ),
            (100, 70, 3)
        );
    }

    #[test]
    fn sends_again_until_acknowledged_and_only_when_changed() {
        let mut u = Usage::default();
        let s = NOW - 600;
        u.ingest(snap("a", vec![bucket("i1", s, 0, 1, &[])]));
        assert_eq!(collect(&mut u, &["i1"]).len(), 1);
        // Sync failed: no ack, same bucket again.
        assert_eq!(collect(&mut u, &["i1"]).len(), 1);
        u.ack();
        assert!(collect(&mut u, &["i1"]).is_empty());
        u.ingest(snap("a", vec![bucket("i1", s, 0, 2, &[])]));
        assert_eq!(collect(&mut u, &["i1"]).len(), 1);
        // Ack applies to the copy that was prepared last, not to later changes.
        u.ack();
        u.ingest(snap("a", vec![bucket("i1", s, 0, 3, &[])]));
        assert_eq!(collect(&mut u, &["i1"])[0].routes[0].r2xx, 3);
    }

    #[test]
    fn ack_without_prepare_changes_nothing() {
        let mut u = Usage::default();
        u.ack();
        assert!(u.sent.is_empty());
    }

    #[test]
    fn drops_unknown_instances_and_ages_out() {
        let mut u = Usage::default();
        let fresh = NOW - 300;
        let stale_for_portal = NOW - SEND_SECS - BUCKET_SECS;
        let expired = NOW - KEEP_SECS - BUCKET_SECS;
        u.ingest(snap(
            "a",
            vec![
                bucket("i1", fresh, 0, 1, &[]),
                bucket("gone", fresh, 0, 1, &[]),
                bucket("i1", stale_for_portal, 0, 1, &[]),
                bucket("i1", expired, 0, 1, &[]),
            ],
        ));
        u.tokens.insert(("i1".into(), expired), (1, 1, 0));
        let out = collect(&mut u, &["i1"]);
        assert_eq!(out.iter().map(|b| b.start).collect::<Vec<_>>(), [fresh]);
        assert_eq!(
            u.gateway.len(),
            3,
            "expired entry dropped, aged-for-portal kept until 26h"
        );
        assert!(u.tokens.is_empty());
        u.ack();
        u.collect(&known(&["i1"]), NOW + KEEP_SECS);
        assert!(u.gateway.is_empty() && u.sent.is_empty());
    }

    #[test]
    fn token_deltas_baseline_existing_pods_and_follow_restarts() {
        let mut existing = Target {
            base: String::new(),
            key: String::new(),
            last: None,
            last_cached: None,
            fresh: false,
        };
        assert_eq!(existing.observe(5_000, 900, Some(4_000)), (0, 0, 0));
        assert_eq!(existing.observe(5_100, 950, Some(4_080)), (100, 50, 80));
        assert_eq!(
            existing.observe(20, 5, Some(10)),
            (20, 5, 10),
            "counter reset: pod restarted"
        );
        // A scrape without the cached counter adds no hits and keeps the last reading.
        assert_eq!(existing.observe(30, 8, None), (10, 3, 0));
        assert_eq!(existing.observe(40, 9, Some(15)), (10, 1, 5));
        let mut new = Target {
            base: String::new(),
            key: String::new(),
            last: None,
            last_cached: None,
            fresh: true,
        };
        assert_eq!(new.observe(30, 10, Some(12)), (30, 10, 12));
        assert_eq!(new.observe(30, 10, Some(12)), (0, 0, 0));
    }

    #[test]
    fn reads_portal_replicas_only() {
        let model = |owner: Option<&str>, state: &str, ep: Option<&str>, id: &str| {
            let mut r = json!({"index":0,"state":state,"ranks":[{"rank":1,"instanceId":"follower"},{"rank":0,"instanceId":id}]});
            if let Some(ep) = ep {
                r["endpoint"] = ep.into();
            }
            let labels = owner.map(|o| json!({LABEL_OWNER: o})).unwrap_or(json!({}));
            json!({"metadata":{"labels":labels},"status":{"replicas":[r]}})
        };
        let (running, all) = replicas(&[
            model(Some("portal"), "running", Some("10.0.0.1:8080"), "a"),
            model(Some("portal"), "loading", None, "b"),
            model(Some("portal"), "running", None, "c"),
            model(None, "running", Some("10.0.0.2:8080"), "hand"),
        ]);
        assert_eq!(
            running,
            BTreeMap::from([("a".into(), "http://10.0.0.1:8080".into())])
        );
        assert_eq!(all, known(&["a", "b", "c"]));
    }

    #[test]
    fn selects_running_gateway_pods() {
        let pod = |name: &str, phase: &str, ip: &str| json!({"metadata":{"labels":{"app.kubernetes.io/name":name}},"status":{"phase":phase,"podIP":ip}});
        let urls = gateway_urls(&[
            pod("kindling-gateway", "Running", "10.0.0.5"),
            pod("kindling-gateway", "Pending", ""),
            pod("kindling-gateway", "Running", ""),
            pod("kindling-operator", "Running", "10.0.0.6"),
        ]);
        assert_eq!(urls, ["http://10.0.0.5:9090/internal/usage"]);
    }

    /// Answers every request with `body`, but 401 unless the request carries `bearer` (when given).
    async fn serve(body: String, bearer: Option<&'static str>) -> String {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut c, _) = l.accept().await.unwrap();
                let body = body.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0; 4096];
                    let n = c.read(&mut buf).await.unwrap();
                    let req = String::from_utf8_lossy(&buf[..n]).to_lowercase();
                    let ok =
                        bearer.is_none_or(|b| req.contains(&format!("authorization: bearer {b}")));
                    let (status, body) = if ok {
                        ("200 OK", body)
                    } else {
                        ("401 Unauthorized", String::new())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    c.write_all(resp.as_bytes()).await.unwrap();
                });
            }
        });
        format!("http://{addr}")
    }

    fn http() -> reqwest::Client {
        reqwest::Client::builder().no_proxy().build().unwrap()
    }

    #[tokio::test]
    async fn scrapes_tokens_with_the_internal_key() {
        let metrics = "# TYPE x counter\ntessera:prompt_tokens_total 12\ntessera:generation_tokens_total 34\ntessera:prompt_tokens_cached_total 9\n";
        let base = serve(metrics.into(), Some("secret")).await;
        assert_eq!(
            scrape(&http(), &base, "secret").await.unwrap(),
            (12, 34, Some(9))
        );
        assert!(scrape(&http(), &base, "wrong").await.is_err());
        let legacy = serve(
            "tessera:prompt_tokens_total 12\ntessera:generation_tokens_total 34\n".into(),
            Some("secret"),
        )
        .await;
        assert_eq!(
            scrape(&http(), &legacy, "secret").await.unwrap(),
            (12, 34, None)
        );
    }

    #[tokio::test]
    async fn fetches_gateway_snapshots() {
        let body = serde_json::to_string(&json!({
            "boot_id": "boot-1",
            "buckets": [bucket("i1", NOW - 300, 5, 1, &[("key_1", 1)])],
        }))
        .unwrap();
        let base = serve(body, None).await;
        let s = fetch_gateway(&http(), &format!("{base}/internal/usage"))
            .await
            .unwrap();
        assert_eq!((s.boot_id.as_str(), s.buckets.len()), ("boot-1", 1));
        assert!(
            fetch_gateway(&http(), "http://127.0.0.1:1/internal/usage")
                .await
                .is_err()
        );
        let garbage = serve("not json".into(), None).await;
        assert!(fetch_gateway(&http(), &garbage).await.is_err());
    }
}
