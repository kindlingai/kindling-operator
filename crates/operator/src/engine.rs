//! Resolve signed component channels (`stable` / `canary`) into concrete image tags for
//! Tessera, model-loader, and Mentat before reconciling workloads.
use crate::maintenance::{self, PendingVersions};
use crate::{Context, condition, name};
use anyhow::{Result, ensure};
use kindling::components::{
    COMPONENT_MENTAT, COMPONENT_MODEL_LOADER, COMPONENT_TESSERAX,
    resolve_channel_version_with_fallback,
};
use kube::api::{Patch, PatchParams};
use semver::Version;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tracing::warn;

const ENGINE_IMAGE_PREFIX: &str = "ghcr.io/kindlingai/tessera:";
const LOADER_IMAGE_PREFIX: &str = "ghcr.io/kindlingai/model-loader:";
const MENTAT_IMAGE_PREFIX: &str = "ghcr.io/kindlingai/mentatd:";
const INTERVAL: Duration = Duration::from_secs(300);

#[derive(Default)]
pub struct Updates {
    checked: Option<Instant>,
    uid: String,
    generation: i64,
    engine: Option<Version>,
    loader: Option<Version>,
    mentat: Option<Version>,
}

// Only numeric release tags can become part of a pull reference.
fn release(tag: &str) -> Option<Version> {
    Version::parse(tag)
        .ok()
        .filter(|v| v.pre.is_empty() && v.build.is_empty())
}

fn base_version(image: Option<&str>, prefix: &str) -> Option<Version> {
    release(image?.strip_prefix(prefix)?)
}

fn selected(
    base: Version,
    channel: &str,
    status_channel: &Value,
    status_version: &Value,
    offered: Option<&Version>,
) -> Version {
    let mut version = base;
    // Keep serving the previous version during an outage, even when switching channels.
    if (*status_channel == channel || offered.is_none())
        && let Some(previous) = status_version.as_str().and_then(release)
    {
        version = version.max(previous);
    }
    if let Some(new) = offered
        && new > &version
    {
        version = new.clone();
    }
    version
}

fn choose(
    base: Version,
    channel: &str,
    status_channel: &Value,
    status_version: &Value,
    offered: Option<&Version>,
    window_open: bool,
) -> (Version, Option<Version>, bool) {
    let want = selected(
        base.clone(),
        channel,
        status_channel,
        status_version,
        offered,
    );
    if window_open {
        return (want, None, false);
    }
    // A cluster with no recorded version adopts at once; otherwise keep what is recorded.
    let Some(previous) = status_version.as_str().and_then(release) else {
        return (want, None, false);
    };
    let kept = base.max(previous);
    if offered.is_some() && want != kept {
        (kept, Some(want), true)
    } else {
        (kept, None, false)
    }
}

fn cluster_channel(spec: &Value) -> &str {
    spec["channel"].as_str().unwrap_or("stable")
}

fn effective_engine_channel(spec: &Value) -> Option<&str> {
    if let Some(ch) = spec["engine"]["channel"].as_str() {
        return Some(ch);
    }
    match cluster_channel(spec) {
        "pinned" => None,
        ch => Some(ch),
    }
}

fn effective_cluster_channel(spec: &Value) -> Option<&str> {
    match cluster_channel(spec) {
        "pinned" => None,
        ch => Some(ch),
    }
}

async fn fetch_component(
    http: &reqwest::Client,
    url: &str,
    component: &str,
    channel: Option<&str>,
) -> Option<Version> {
    let channel = channel?;
    let request = resolve_channel_version_with_fallback(
        http,
        url,
        component,
        channel,
        kindling::update::release_keyring(),
    );
    let resolved = match tokio::time::timeout(Duration::from_secs(5), request).await {
        Ok(Ok(tag)) => release(&tag),
        _ => None,
    };
    if resolved.is_none() {
        warn!(
            component,
            channel, "could not verify component channel; keeping the last version"
        );
    }
    resolved
}

#[derive(Default)]
struct ResolvedPatch {
    channel: Value,
    engine_channel: Value,
    engine_version: Value,
    loader_version: Value,
    mentat_version: Value,
    pending: PendingVersions,
    any_active: bool,
    any_unavailable: bool,
}

impl Updates {
    async fn refresh(
        &mut self,
        ctx: &Context,
        cluster: &Value,
        url: &str,
        engine_ch: Option<&str>,
        loader_ch: Option<&str>,
        mentat_ch: Option<&str>,
    ) {
        let uid = cluster["metadata"]["uid"].as_str().unwrap_or_default();
        let generation = cluster["metadata"]["generation"]
            .as_i64()
            .unwrap_or_default();
        if self.uid == uid
            && self.generation == generation
            && self.checked.is_some_and(|t| t.elapsed() < INTERVAL)
        {
            return;
        }
        self.uid = uid.to_owned();
        self.generation = generation;
        self.checked = Some(Instant::now());
        let (engine, loader, mentat) = tokio::join!(
            fetch_component(&ctx.http, url, COMPONENT_TESSERAX, engine_ch),
            fetch_component(&ctx.http, url, COMPONENT_MODEL_LOADER, loader_ch),
            fetch_component(&ctx.http, url, COMPONENT_MENTAT, mentat_ch),
        );
        self.engine = engine;
        self.loader = loader;
        self.mentat = mentat;
    }

    fn apply_all(&self, status: &Value, spec: &mut Value) -> ResolvedPatch {
        let mut out = ResolvedPatch::default();
        let Some(_url) = spec["portal"]["url"].as_str() else {
            return out;
        };

        let window_open = maintenance::is_open(spec);
        let engine_ch = effective_engine_channel(spec).map(str::to_owned);
        let shared_ch = effective_cluster_channel(spec).map(str::to_owned);
        let mentat_enabled = spec["mentat"]["enabled"].as_bool().unwrap_or(true);

        if let (Some(ch), Some(base)) = (
            engine_ch.as_deref(),
            base_version(spec["engine"]["image"].as_str(), ENGINE_IMAGE_PREFIX),
        ) {
            out.any_active = true;
            let (version, pending, held) = choose(
                base,
                ch,
                &status["engineChannel"],
                &status["engineVersion"],
                self.engine.as_ref(),
                window_open,
            );
            if let Some(p) = pending {
                out.pending.engine = Some(p.to_string());
            }
            if self.engine.is_some() && !held {
                out.engine_channel = json!(ch);
                out.engine_version = json!(version.to_string());
            } else {
                if self.engine.is_none() {
                    out.any_unavailable = true;
                }
                out.engine_channel = status["engineChannel"].clone();
                out.engine_version = if held {
                    json!(version.to_string())
                } else {
                    status["engineVersion"].clone()
                };
            }
            spec["engine"]["image"] = json!(format!("{ENGINE_IMAGE_PREFIX}{version}"));
        }

        let mut shared_resolved = false;
        let mut shared_kept = false;
        let mut shared_held = false;

        if let (Some(ch), Some(base)) = (
            shared_ch.as_deref(),
            base_version(spec["modelStore"]["image"].as_str(), LOADER_IMAGE_PREFIX),
        ) {
            out.any_active = true;
            let (version, pending, held) = choose(
                base,
                ch,
                &status["channel"],
                &status["loaderVersion"],
                self.loader.as_ref(),
                window_open,
            );
            if let Some(p) = pending {
                out.pending.loader = Some(p.to_string());
            }
            if self.loader.is_some() && !held {
                shared_resolved = true;
                out.loader_version = json!(version.to_string());
            } else {
                if self.loader.is_none() {
                    out.any_unavailable = true;
                }
                shared_kept = true;
                shared_held |= held;
                out.loader_version = if held {
                    json!(version.to_string())
                } else {
                    status["loaderVersion"].clone()
                };
            }
            spec["modelStore"]["image"] = json!(format!("{LOADER_IMAGE_PREFIX}{version}"));
        }

        if mentat_enabled
            && let (Some(ch), Some(base)) = (
                shared_ch.as_deref(),
                base_version(spec["mentat"]["image"].as_str(), MENTAT_IMAGE_PREFIX),
            )
        {
            out.any_active = true;
            let (version, pending, held) = choose(
                base,
                ch,
                &status["channel"],
                &status["mentatVersion"],
                self.mentat.as_ref(),
                window_open,
            );
            if let Some(p) = pending {
                out.pending.mentat = Some(p.to_string());
            }
            if self.mentat.is_some() && !held {
                shared_resolved = true;
                out.mentat_version = json!(version.to_string());
            } else {
                if self.mentat.is_none() {
                    out.any_unavailable = true;
                }
                shared_kept = true;
                shared_held |= held;
                out.mentat_version = if held {
                    json!(version.to_string())
                } else {
                    status["mentatVersion"].clone()
                };
            }
            spec["mentat"]["image"] = json!(format!("{MENTAT_IMAGE_PREFIX}{version}"));
        }

        if let Some(ch) = shared_ch.as_deref() {
            // A held component still runs the old channel's version. Recording the new channel
            // now would turn its pending switch into a same-channel downgrade, which is refused.
            if shared_resolved && !shared_held {
                out.channel = json!(ch);
            } else if shared_kept {
                out.channel = status["channel"].clone();
            }
        }

        out
    }

    pub async fn resolve(
        &mut self,
        ctx: &Context,
        cluster: &Value,
        spec: &mut Value,
    ) -> Result<(Value, PendingVersions)> {
        let status = &cluster["status"];
        let portal_url = spec["portal"]["url"].as_str().map(str::to_owned);
        if let Some(url) = portal_url.as_deref() {
            let engine_ch = effective_engine_channel(spec)
                .filter(|_| {
                    base_version(spec["engine"]["image"].as_str(), ENGINE_IMAGE_PREFIX).is_some()
                })
                .map(str::to_owned);
            let shared_ch = effective_cluster_channel(spec).map(str::to_owned);
            let loader_ch = shared_ch.as_deref().filter(|_| {
                base_version(spec["modelStore"]["image"].as_str(), LOADER_IMAGE_PREFIX).is_some()
            });
            let mentat_enabled = spec["mentat"]["enabled"].as_bool().unwrap_or(true);
            let mentat_ch = shared_ch.as_deref().filter(|_| {
                mentat_enabled
                    && base_version(spec["mentat"]["image"].as_str(), MENTAT_IMAGE_PREFIX).is_some()
            });
            if engine_ch.is_some() || loader_ch.is_some() || mentat_ch.is_some() {
                self.refresh(
                    ctx,
                    cluster,
                    url,
                    engine_ch.as_deref(),
                    loader_ch,
                    mentat_ch,
                )
                .await;
            }
        }

        let resolved = self.apply_all(status, spec);

        let changed = status["channel"] != resolved.channel
            || status["engineChannel"] != resolved.engine_channel
            || status["engineVersion"] != resolved.engine_version
            || status["loaderVersion"] != resolved.loader_version
            || status["mentatVersion"] != resolved.mentat_version;

        if changed {
            // Save before rolling. Separate ownership keeps this checkpoint across error status writes.
            let patch = json!({
                "metadata": {"resourceVersion": cluster["metadata"]["resourceVersion"]},
                "status": {
                    "channel": resolved.channel,
                    "engineChannel": resolved.engine_channel,
                    "engineVersion": resolved.engine_version,
                    "loaderVersion": resolved.loader_version,
                    "mentatVersion": resolved.mentat_version,
                }
            });
            let saved = ctx
                .api("KindlingCluster")
                .patch_status(name(cluster), &PatchParams::default(), &Patch::Merge(patch))
                .await?;
            ensure!(
                saved.data["status"]["channel"] == resolved.channel
                    && saved.data["status"]["engineChannel"] == resolved.engine_channel
                    && saved.data["status"]["engineVersion"] == resolved.engine_version
                    && saved.data["status"]["loaderVersion"] == resolved.loader_version
                    && saved.data["status"]["mentatVersion"] == resolved.mentat_version,
                "KindlingCluster did not retain the resolved component versions; update the CRDs"
            );
        }

        let (ok, reason) = if portal_url.is_none() {
            (true, "Offline")
        } else if !resolved.any_active {
            (true, "Pinned")
        } else if resolved.any_unavailable {
            (false, "ChannelUnavailable")
        } else {
            (true, "Resolved")
        };

        Ok((
            condition(status, "ChannelsReady", ok, reason),
            resolved.pending,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_updates_only_official_release_tags() {
        for image in [
            "other/tessera:0.7.7",
            "ghcr.io/kindlingai/tessera:0.7.7@sha256:abc",
            "ghcr.io/kindlingai/tessera:latest",
            "ghcr.io/kindlingai/tessera:0.8.0-rc1",
            "ghcr.io/kindlingai/tessera:v0.7.7",
        ] {
            assert_eq!(
                base_version(Some(image), ENGINE_IMAGE_PREFIX),
                None,
                "{image}"
            );
        }
        assert_eq!(
            base_version(
                Some("ghcr.io/kindlingai/tessera:0.7.7"),
                ENGINE_IMAGE_PREFIX
            ),
            Some(Version::new(0, 7, 7))
        );
        assert_eq!(
            base_version(
                Some("ghcr.io/kindlingai/model-loader:0.3.2"),
                LOADER_IMAGE_PREFIX
            ),
            Some(Version::new(0, 3, 2))
        );
        assert_eq!(
            base_version(
                Some("ghcr.io/kindlingai/mentatd:0.29.0"),
                MENTAT_IMAGE_PREFIX
            ),
            Some(Version::new(0, 29, 0))
        );
    }

    #[test]
    fn default_stable_channel_resolves_all_three_components() {
        let updates = Updates {
            engine: Some(Version::new(0, 8, 0)),
            loader: Some(Version::new(0, 3, 3)),
            mentat: Some(Version::new(0, 30, 0)),
            ..Default::default()
        };
        let mut spec = json!({
            "portal": {"url": "https://app.kindlingai.dev"},
            "engine": {"image": "ghcr.io/kindlingai/tessera:0.7.7"},
            "modelStore": {"image": "ghcr.io/kindlingai/model-loader:0.3.2"},
            "mentat": {"enabled": true, "image": "ghcr.io/kindlingai/mentatd:0.29.0"},
        });
        let patch = updates.apply_all(&Value::Null, &mut spec);
        assert!(patch.any_active);
        assert!(!patch.any_unavailable);
        assert_eq!(spec["engine"]["image"], "ghcr.io/kindlingai/tessera:0.8.0");
        assert_eq!(
            spec["modelStore"]["image"],
            "ghcr.io/kindlingai/model-loader:0.3.3"
        );
        assert_eq!(spec["mentat"]["image"], "ghcr.io/kindlingai/mentatd:0.30.0");
        assert_eq!(patch.channel, "stable");
        assert_eq!(patch.engine_channel, "stable");
        assert_eq!(patch.engine_version, "0.8.0");
        assert_eq!(patch.loader_version, "0.3.3");
        assert_eq!(patch.mentat_version, "0.30.0");
    }

    #[test]
    fn pinned_and_offline_modes_leave_images_untouched() {
        let updates = Updates {
            engine: Some(Version::new(0, 8, 0)),
            loader: Some(Version::new(0, 3, 3)),
            mentat: Some(Version::new(0, 30, 0)),
            ..Default::default()
        };

        let mut offline = json!({
            "engine": {"image": "ghcr.io/kindlingai/tessera:0.7.7"},
            "modelStore": {"image": "ghcr.io/kindlingai/model-loader:0.3.2"},
            "mentat": {"enabled": true, "image": "ghcr.io/kindlingai/mentatd:0.29.0"},
        });
        let patch = updates.apply_all(&Value::Null, &mut offline);
        assert!(!patch.any_active);
        assert_eq!(
            offline["engine"]["image"],
            "ghcr.io/kindlingai/tessera:0.7.7"
        );
        assert_eq!(
            offline["modelStore"]["image"],
            "ghcr.io/kindlingai/model-loader:0.3.2"
        );

        let mut pinned = json!({
            "channel": "pinned",
            "portal": {"url": "https://app.kindlingai.dev"},
            "engine": {"image": "ghcr.io/kindlingai/tessera:0.7.7"},
            "modelStore": {"image": "ghcr.io/kindlingai/model-loader:0.3.2"},
            "mentat": {"enabled": true, "image": "ghcr.io/kindlingai/mentatd:0.29.0"},
        });
        let patch = updates.apply_all(&Value::Null, &mut pinned);
        assert!(!patch.any_active);
        assert_eq!(
            pinned["engine"]["image"],
            "ghcr.io/kindlingai/tessera:0.7.7"
        );
        assert_eq!(
            pinned["modelStore"]["image"],
            "ghcr.io/kindlingai/model-loader:0.3.2"
        );
    }

    #[test]
    fn per_component_pin_and_engine_channel_override_work_together() {
        let updates = Updates {
            engine: Some(Version::new(0, 8, 1)),
            loader: Some(Version::new(0, 3, 3)),
            mentat: Some(Version::new(0, 30, 0)),
            ..Default::default()
        };
        let mut spec = json!({
            "channel": "stable",
            "portal": {"url": "https://app.kindlingai.dev"},
            "engine": {"image": "ghcr.io/kindlingai/tessera:0.7.7", "channel": "canary"},
            "modelStore": {"image": "ghcr.io/kindlingai/model-loader:0.3.2@sha256:deadbeef"},
            "mentat": {"enabled": false, "image": "ghcr.io/kindlingai/mentatd:0.29.0"},
        });
        let patch = updates.apply_all(&Value::Null, &mut spec);
        assert_eq!(spec["engine"]["image"], "ghcr.io/kindlingai/tessera:0.8.1");
        assert_eq!(patch.engine_channel, "canary");
        assert_eq!(
            spec["modelStore"]["image"],
            "ghcr.io/kindlingai/model-loader:0.3.2@sha256:deadbeef"
        );
        assert_eq!(patch.loader_version, Value::Null);
        assert_eq!(spec["mentat"]["image"], "ghcr.io/kindlingai/mentatd:0.29.0");
        assert_eq!(patch.mentat_version, Value::Null);
    }

    #[test]
    fn channel_rolls_forward_and_keeps_the_recorded_release_across_outages() {
        let pin = Version::new(0, 7, 7);
        let old = Version::new(0, 7, 5);
        let stable = Version::new(0, 8, 0);
        let canary = Version::new(0, 8, 1);
        let state = json!({"engineChannel": "canary", "engineVersion": "0.8.1"});
        let pick = |ch, st: &Value, target| {
            selected(
                pin.clone(),
                ch,
                &st["engineChannel"],
                &st["engineVersion"],
                target,
            )
        };
        assert_eq!(pick("stable", &Value::Null, Some(&stable)), stable);
        assert_eq!(pick("stable", &Value::Null, Some(&old)), pin);
        assert_eq!(pick("canary", &state, Some(&stable)), canary);
        assert_eq!(pick("canary", &state, None), canary);
        assert_eq!(pick("stable", &state, None), canary);
        assert_eq!(pick("stable", &state, Some(&stable)), stable);
    }

    #[test]
    fn channel_switch_held_by_the_window_survives_later_passes() {
        // Stable offers an older loader than the recorded canary one, and the same mentat.
        let updates = Updates {
            loader: Some(Version::new(0, 3, 3)),
            mentat: Some(Version::new(0, 29, 1)),
            ..Default::default()
        };
        let spec = |open: bool| {
            json!({
                "portal": {"url": "https://app.kindlingai.dev"},
                "channel": "stable",
                "engine": {"image": "custom/tessera:1"},
                "modelStore": {"image": "ghcr.io/kindlingai/model-loader:0.3.2"},
                "mentat": {"enabled": true, "image": "ghcr.io/kindlingai/mentatd:0.29.0"},
                "_maintenance": {"open": open},
            })
        };
        let mut status =
            json!({"channel": "canary", "loaderVersion": "0.3.4", "mentatVersion": "0.29.1"});
        for _ in 0..2 {
            let mut closed = spec(false);
            let patch = updates.apply_all(&status, &mut closed);
            assert_eq!(patch.channel, "canary");
            assert_eq!(patch.loader_version, "0.3.4");
            assert_eq!(patch.pending.loader.as_deref(), Some("0.3.3"));
            status = json!({"channel": patch.channel, "loaderVersion": patch.loader_version,
                "mentatVersion": patch.mentat_version});
        }
        let mut open = spec(true);
        let patch = updates.apply_all(&status, &mut open);
        assert_eq!(patch.channel, "stable");
        assert_eq!(
            open["modelStore"]["image"],
            "ghcr.io/kindlingai/model-loader:0.3.3"
        );
        assert!(patch.pending.is_empty());
    }

    #[test]
    fn maintenance_window_holds_newer_versions_and_adopts_initial_at_once() {
        let updates = Updates {
            engine: Some(Version::new(0, 8, 4)),
            loader: Some(Version::new(0, 3, 4)),
            mentat: Some(Version::new(0, 30, 0)),
            ..Default::default()
        };
        let base_spec = |open: bool| {
            json!({
                "portal": {"url": "https://app.kindlingai.dev"},
                "engine": {"image": "ghcr.io/kindlingai/tessera:0.7.7"},
                "modelStore": {"image": "ghcr.io/kindlingai/model-loader:0.3.2"},
                "mentat": {"enabled": true, "image": "ghcr.io/kindlingai/mentatd:0.29.0"},
                "_maintenance": {"open": open, "nextStart": "2026-06-20T02:00:00Z"},
            })
        };
        let recorded = json!({
            "channel": "stable",
            "engineChannel": "stable",
            "engineVersion": "0.8.0",
            "loaderVersion": "0.3.3",
            "mentatVersion": "0.29.1",
        });

        // Outside the window: keep recorded versions and report offered versions as pending.
        let mut closed = base_spec(false);
        let patch = updates.apply_all(&recorded, &mut closed);
        assert!(!patch.any_unavailable);
        assert_eq!(
            closed["engine"]["image"],
            "ghcr.io/kindlingai/tessera:0.8.0"
        );
        assert_eq!(
            closed["modelStore"]["image"],
            "ghcr.io/kindlingai/model-loader:0.3.3"
        );
        assert_eq!(
            closed["mentat"]["image"],
            "ghcr.io/kindlingai/mentatd:0.29.1"
        );
        assert_eq!(patch.engine_version, "0.8.0");
        assert_eq!(patch.loader_version, "0.3.3");
        assert_eq!(patch.mentat_version, "0.29.1");
        assert_eq!(patch.pending.engine.as_deref(), Some("0.8.4"));
        assert_eq!(patch.pending.loader.as_deref(), Some("0.3.4"));
        assert_eq!(patch.pending.mentat.as_deref(), Some("0.30.0"));

        // Inside the window: adopt offered versions and clear pending.
        let mut open = base_spec(true);
        let patch = updates.apply_all(&recorded, &mut open);
        assert_eq!(open["engine"]["image"], "ghcr.io/kindlingai/tessera:0.8.4");
        assert_eq!(
            open["modelStore"]["image"],
            "ghcr.io/kindlingai/model-loader:0.3.4"
        );
        assert_eq!(open["mentat"]["image"], "ghcr.io/kindlingai/mentatd:0.30.0");
        assert!(patch.pending.is_empty());

        // Cluster with no recorded version adopts at once even outside the window.
        let mut fresh = base_spec(false);
        let patch = updates.apply_all(&Value::Null, &mut fresh);
        assert_eq!(fresh["engine"]["image"], "ghcr.io/kindlingai/tessera:0.8.4");
        assert_eq!(
            fresh["modelStore"]["image"],
            "ghcr.io/kindlingai/model-loader:0.3.4"
        );
        assert_eq!(
            fresh["mentat"]["image"],
            "ghcr.io/kindlingai/mentatd:0.30.0"
        );
        assert!(patch.pending.is_empty());
    }
}
