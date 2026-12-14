use std::collections::BTreeMap;

/// `hf` and `extra` of `[weights]`, overlaid per key by `[profile.<profile>.weights]`.
pub fn resolve_weights<'a>(
    recipe: &'a toml::Table,
    profile: Option<&str>,
) -> (Option<&'a str>, BTreeMap<&'a str, &'a str>) {
    let base = recipe.get("weights");
    let over = profile.and_then(|p| recipe.get("profile")?.get(p)?.get("weights"));
    let hf = [over, base]
        .into_iter()
        .flatten()
        .find_map(|w| w.get("hf")?.as_str());
    let mut extra = BTreeMap::new();
    for w in [base, over].into_iter().flatten() {
        for (k, v) in w
            .get("extra")
            .and_then(|e| e.as_table())
            .into_iter()
            .flatten()
        {
            extra.insert(k.as_str(), v.as_str().unwrap_or_default());
        }
    }
    (hf, extra)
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
        let (_, base) = resolve_weights(&t, None);
        assert!(base["tts"].contains("a/tts@"));
        let (hf, p) = resolve_weights(&t, Some("p"));
        assert!(hf.unwrap().starts_with("a/b@"));
        assert!(p["asr"].contains("a/asr@") && p["tts"].contains("a/tts2@"));
    }
}
