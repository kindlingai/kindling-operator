//! Resolve a channel into the same concrete image the normal model rollout uses.
use crate::{Context, condition, name};
use anyhow::{Result, ensure};
use kindling::components::{COMPONENT_TESSERAX, resolve_channel_version_with_fallback};
use kube::api::{Patch, PatchParams};
use semver::Version;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tracing::warn;

const IMAGE: &str = "ghcr.io/kindlingai/tessera:";
const INTERVAL: Duration = Duration::from_secs(300);

#[derive(Default)]
pub struct Updates {
    checked: Option<Instant>,
    uid: String,
    generation: i64,
    release: Option<Version>,
}

// Only numeric release tags can become part of a pull reference.
fn release(tag: &str) -> Option<Version> {
    Version::parse(tag)
        .ok()
        .filter(|v| v.pre.is_empty() && v.build.is_empty())
}

fn base(spec: &Value) -> Option<Version> {
    release(spec["engine"]["image"].as_str()?.strip_prefix(IMAGE)?)
}

fn selected(base: Version, channel: &str, status: &Value, offered: Option<&Version>) -> Version {
    let mut version = base;
    // Keep serving the previous channel during an outage, even when switching channels.
    if (status["engineChannel"] == channel || offered.is_none())
        && let Some(previous) = status["engineVersion"].as_str().and_then(release)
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

impl Updates {
    async fn refresh(&mut self, ctx: &Context, cluster: &Value, url: &str, channel: &str) {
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
        let request = resolve_channel_version_with_fallback(
            &ctx.http,
            url,
            COMPONENT_TESSERAX,
            channel,
            kindling::update::release_keyring(),
        );
        self.release = match tokio::time::timeout(Duration::from_secs(5), request).await {
            Ok(Ok(tag)) => release(&tag),
            _ => None,
        };
        if self.release.is_none() {
            warn!(
                channel,
                "could not verify the engine channel; keeping the last version"
            );
        }
    }

    pub async fn resolve(
        &mut self,
        ctx: &Context,
        cluster: &Value,
        spec: &mut Value,
    ) -> Result<Value> {
        let status = &cluster["status"];
        let channel = spec["engine"]["channel"].as_str();
        let mut record = Value::Null;
        let mut recorded_version = Value::Null;
        let reason = match (channel, base(spec), spec["portal"]["url"].as_str()) {
            (None, _, _) => "Pinned",
            (_, None, _) => "ImagePinned",
            (_, _, None) => "PortalRequired",
            (Some(channel), Some(base), Some(url)) => {
                self.refresh(ctx, cluster, url, channel).await;
                let version = selected(base, channel, status, self.release.as_ref());
                if self.release.is_some() {
                    record = json!(channel);
                    recorded_version = json!(version.to_string());
                } else {
                    record = status["engineChannel"].clone();
                    recorded_version = status["engineVersion"].clone();
                }
                spec["engine"]["image"] = json!(format!("{IMAGE}{version}"));
                if self.release.is_some() {
                    "Resolved"
                } else {
                    "ChannelUnavailable"
                }
            }
        };
        if status["engineChannel"] != record || status["engineVersion"] != recorded_version {
            // Save before rolling. Separate ownership keeps this checkpoint across error status writes.
            let patch = json!({
                "metadata": {"resourceVersion": cluster["metadata"]["resourceVersion"]},
                "status": {"engineChannel": record, "engineVersion": recorded_version}
            });
            let saved = ctx
                .api("KindlingCluster")
                .patch_status(name(cluster), &PatchParams::default(), &Patch::Merge(patch))
                .await?;
            ensure!(
                saved.data["status"]["engineChannel"] == record
                    && saved.data["status"]["engineVersion"] == recorded_version,
                "KindlingCluster did not retain the engine selection; update the CRDs"
            );
        }
        Ok(condition(
            status,
            "EngineChannelReady",
            matches!(reason, "Resolved" | "Pinned"),
            reason,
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
        ] {
            assert_eq!(base(&json!({"engine":{"image":image}})), None);
        }
        assert!(release("0.8.1-rc.1").is_none());
        assert!(release("0.8.1+build").is_none());
    }

    #[test]
    fn an_explicit_model_image_wins_over_the_resolved_cluster_default() {
        let cluster = json!({"spec":{"engine":{"image":"ghcr.io/kindlingai/tessera:0.8.0"}}});
        let pinned = json!({"spec":{"image":"registry.example.com/engine:0.7.7"}});
        assert_eq!(
            crate::model_pod::image(&pinned, &cluster),
            "registry.example.com/engine:0.7.7"
        );
        assert_eq!(
            crate::model_pod::image(&Value::Null, &cluster),
            "ghcr.io/kindlingai/tessera:0.8.0"
        );
    }

    #[test]
    fn channel_rolls_forward_and_keeps_the_recorded_release_across_outages() {
        let pin = Version::new(0, 7, 7);
        let old = Version::new(0, 7, 5);
        let stable = Version::new(0, 8, 0);
        let canary = Version::new(0, 8, 1);
        let state = json!({"engineChannel":"canary", "engineVersion":"0.8.1"});
        let pick = |channel, status: &Value, target| selected(pin.clone(), channel, status, target);
        assert_eq!(pick("stable", &Value::Null, Some(&stable)), stable);
        assert_eq!(pick("stable", &Value::Null, Some(&old)), pin);
        assert_eq!(pick("canary", &state, Some(&stable)), canary);
        assert_eq!(pick("canary", &state, None), canary);
        assert_eq!(pick("stable", &state, None), canary);
        assert_eq!(pick("stable", &state, Some(&stable)), stable);
    }
}
