use std::collections::BTreeMap;

/// Resolved `[weights]` fields of a recipe (optionally overlaid by `[profile.<profile>.weights]`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResolvedWeights<'a> {
    pub hf: Option<&'a str>,
    pub magnet: Option<&'a str>,
    pub revision: Option<&'a str>,
    pub extra: BTreeMap<&'a str, &'a str>,
    pub extra_magnets: BTreeMap<&'a str, &'a str>,
}

/// `hf`, `magnet`, `revision`, `extra`, and `extra_magnets` of `[weights]`, overlaid per key by
/// `[profile.<profile>.weights]`.
///
/// If a profile overrides `hf` (or `extra.<k>`) to a different value without specifying its own
/// `magnet` (or `extra_magnets.<k>`), the base magnet is not inherited (since it pins the base
/// weights, not the overridden ones). `[profile.<profile>.unset]` applies only to `[serve]` and
/// does not clear `[weights]` keys.
pub fn resolve_weights<'a>(recipe: &'a toml::Table, profile: Option<&str>) -> ResolvedWeights<'a> {
    let base = recipe.get("weights");
    let over = profile.and_then(|p| recipe.get("profile")?.get(p)?.get("weights"));
    let base_hf = base
        .and_then(|w| w.get("hf")?.as_str())
        .filter(|s| !s.is_empty());
    let over_hf = over
        .and_then(|w| w.get("hf")?.as_str())
        .filter(|s| !s.is_empty());
    let hf = over_hf.or(base_hf);
    let base_magnet = base
        .and_then(|w| w.get("magnet")?.as_str())
        .filter(|s| !s.is_empty());
    let over_magnet = over.and_then(|w| w.get("magnet")?.as_str());
    let magnet = match over_magnet {
        Some(m) => (!m.is_empty()).then_some(m),
        None if over_hf.is_some() && over_hf != base_hf => None,
        None => base_magnet,
    };
    let base_revision = base
        .and_then(|w| w.get("revision")?.as_str())
        .filter(|s| !s.is_empty());
    let over_revision = over.and_then(|w| w.get("revision")?.as_str());
    let revision = over_revision.or(base_revision).filter(|s| !s.is_empty());
    let table_of = |w: Option<&'a toml::Value>, key: &str| {
        w.and_then(|w| w.get(key)?.as_table()).into_iter().flatten()
    };
    let mut extra = BTreeMap::new();
    for (k, v) in table_of(base, "extra") {
        extra.insert(k.as_str(), v.as_str().unwrap_or_default());
    }
    let mut extra_magnets = BTreeMap::new();
    for (k, v) in table_of(base, "extra_magnets") {
        if let Some(m) = v.as_str().filter(|s| !s.is_empty()) {
            extra_magnets.insert(k.as_str(), m);
        }
    }
    for (k, v) in table_of(over, "extra") {
        let val = v.as_str().unwrap_or_default();
        if extra.get(k.as_str()).copied() != Some(val) {
            extra_magnets.remove(k.as_str());
        }
        extra.insert(k.as_str(), val);
    }
    for (k, v) in table_of(over, "extra_magnets") {
        match v.as_str() {
            Some(m) if !m.is_empty() => {
                extra_magnets.insert(k.as_str(), m);
            }
            Some(_) => {
                extra_magnets.remove(k.as_str());
            }
            None => {}
        }
    }
    ResolvedWeights {
        hf,
        magnet,
        revision,
        extra,
        extra_magnets,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_extras_overlay_base_per_key() {
        let t: toml::Table = r#"
            [weights]
            hf = "a/b@0000000000000000000000000000000000000000"
            [weights.extra]
            asr = "a/asr@1111111111111111111111111111111111111111"
            tts = "a/tts@2222222222222222222222222222222222222222"
            [profile.p.weights.extra]
            tts = "a/tts2@3333333333333333333333333333333333333333"
        "#
        .parse()
        .unwrap();
        let base = resolve_weights(&t, None);
        assert!(base.extra["tts"].contains("a/tts@"));
        assert_eq!(base.magnet, None);
        let p = resolve_weights(&t, Some("p"));
        assert!(p.hf.unwrap().starts_with("a/b@"));
        assert!(p.extra["asr"].contains("a/asr@") && p.extra["tts"].contains("a/tts2@"));
    }

    #[test]
    fn magnet_resolves_and_respects_profile_overrides() {
        let m1 = format!("magnet:?xt=urn:btmh:1220{}", "a".repeat(64));
        let m2 = format!("magnet:?xt=urn:btmh:1220{}", "b".repeat(64));
        let t: toml::Table = format!(
            r#"
            [weights]
            hf = "org/base@0000000000000000000000000000000000000000"
            magnet = "{m1}"

            [profile.inherit.serve]
            slots = 2

            [profile.override_magnet.weights]
            magnet = "{m2}"

            [profile.override_both.weights]
            hf = "org/other@1111111111111111111111111111111111111111"
            magnet = "{m2}"

            [profile.override_hf_only.weights]
            hf = "org/other@1111111111111111111111111111111111111111"

            [profile.clear_magnet.weights]
            magnet = ""
            "#
        )
        .parse()
        .unwrap();

        let base = resolve_weights(&t, None);
        assert_eq!(base.magnet, Some(m1.as_str()));

        let inherit = resolve_weights(&t, Some("inherit"));
        assert_eq!(inherit.hf, base.hf);
        assert_eq!(inherit.magnet, Some(m1.as_str()));

        let over_m = resolve_weights(&t, Some("override_magnet"));
        assert_eq!(over_m.hf, base.hf);
        assert_eq!(over_m.magnet, Some(m2.as_str()));

        let over_both = resolve_weights(&t, Some("override_both"));
        assert!(over_both.hf.unwrap().starts_with("org/other@"));
        assert_eq!(over_both.magnet, Some(m2.as_str()));

        // Overriding hf without magnet must not inherit base magnet for a different model.
        let over_hf = resolve_weights(&t, Some("override_hf_only"));
        assert!(over_hf.hf.unwrap().starts_with("org/other@"));
        assert_eq!(over_hf.magnet, None);

        let cleared = resolve_weights(&t, Some("clear_magnet"));
        assert_eq!(cleared.hf, base.hf);
        assert_eq!(cleared.magnet, None);
    }

    #[test]
    fn revision_and_extra_magnets_overlay_and_drop_stale_base_magnets() {
        let m1 = format!("magnet:?xt=urn:btmh:1220{}", "a".repeat(64));
        let m2 = format!("magnet:?xt=urn:btmh:1220{}", "b".repeat(64));
        let m_asr = format!("magnet:?xt=urn:btmh:1220{}", "c".repeat(64));
        let m_tts = format!("magnet:?xt=urn:btmh:1220{}", "d".repeat(64));
        let m_tts2 = format!("magnet:?xt=urn:btmh:1220{}", "e".repeat(64));
        let m_draft = format!("magnet:?xt=urn:btmh:1220{}", "f".repeat(64));
        let t: toml::Table = format!(
            r#"
            [weights]
            hf = "org/base@0000000000000000000000000000000000000000"
            magnet = "{m1}"
            revision = "v1"
            [weights.extra]
            asr = "org/asr@1111111111111111111111111111111111111111"
            tts = "org/tts@2222222222222222222222222222222222222222"
            [weights.extra_magnets]
            asr = "{m_asr}"
            tts = "{m_tts}"

            [profile.inherit.serve]
            slots = 2
            [profile.inherit]
            unset = ["magnet", "revision"]

            [profile.over.weights]
            magnet = "{m2}"
            revision = "v2"
            [profile.over.weights.extra_magnets]
            tts = "{m_tts2}"
            draft = "{m_draft}"

            [profile.swap_extra.weights.extra]
            tts = "org/tts2@3333333333333333333333333333333333333333"

            [profile.clear.weights]
            revision = ""
            [profile.clear.weights.extra_magnets]
            tts = ""
            "#
        )
        .parse()
        .unwrap();

        let base = resolve_weights(&t, None);
        assert_eq!(base.revision, Some("v1"));
        assert_eq!(base.extra_magnets.get("asr"), Some(&m_asr.as_str()));
        assert_eq!(base.extra_magnets.get("tts"), Some(&m_tts.as_str()));

        // `unset` applies only to `[serve]`, not `[weights]`.
        let inherit = resolve_weights(&t, Some("inherit"));
        assert_eq!(inherit, base);

        let over = resolve_weights(&t, Some("over"));
        assert_eq!(over.magnet, Some(m2.as_str()));
        assert_eq!(over.revision, Some("v2"));
        assert_eq!(over.extra_magnets.get("asr"), Some(&m_asr.as_str()));
        assert_eq!(over.extra_magnets.get("tts"), Some(&m_tts2.as_str()));
        assert_eq!(over.extra_magnets.get("draft"), Some(&m_draft.as_str()));

        // Changing extra.tts without extra_magnets.tts drops the stale base extra_magnet.
        let swapped = resolve_weights(&t, Some("swap_extra"));
        assert_eq!(swapped.extra_magnets.get("tts"), None);
        assert_eq!(swapped.extra_magnets.get("asr"), Some(&m_asr.as_str()));

        let cleared = resolve_weights(&t, Some("clear"));
        assert_eq!(cleared.revision, None);
        assert_eq!(cleared.extra_magnets.get("tts"), None);
        assert_eq!(cleared.extra_magnets.get("asr"), Some(&m_asr.as_str()));
    }
}
