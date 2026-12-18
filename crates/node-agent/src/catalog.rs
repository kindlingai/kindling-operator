//! Reads the model-loader catalog over the loader's local socket (`GET /catalog`) and reduces it
//! to `kindling_api::catalog_source_pin_hash` values, so `KindlingNode.status.catalog` names no
//! repos, magnet URIs, or URLs.

use kindling_api::{catalog_pin_hash, catalog_source_pin_hash};
use serde_json::Value;
use std::path::Path;
use std::time::Duration;

const SOCKET: &str = "model-loader.sock";
const TIMEOUT: Duration = Duration::from_secs(3);

/// Client that talks to the loader's default local socket in the store directory.
pub fn client(store: &Path) -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .unix_socket(store.join(SOCKET))
        .timeout(TIMEOUT)
        .build()
}

/// Sorted pin hashes of the catalog, or `None` when the loader does not answer.
pub async fn pins(client: &reqwest::Client) -> Option<Vec<String>> {
    let body: Value = client
        .get("http://loader/catalog")
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .json()
        .await
        .ok()?;
    Some(hashes(&body))
}

fn hashes(body: &Value) -> Vec<String> {
    fn opt_str(v: &Value) -> Option<&str> {
        v.as_str().filter(|s| !s.is_empty())
    }
    let mut out: Vec<String> = body["models"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|m| {
            let s = &m["source"];
            let name = m["name"].as_str().unwrap_or_default();
            let rev = m["revision"].as_str().unwrap_or_default();
            let repo = opt_str(&s["repo"]);
            let url = opt_str(&s["url"]);
            let magnet = opt_str(&s["magnet"]);
            if repo.is_none() && url.is_none() && magnet.is_none() {
                catalog_pin_hash(name, rev, s["type"].as_str().unwrap_or_default(), "")
            } else {
                catalog_source_pin_hash(name, rev, repo, url, magnet)
            }
        })
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn hashes_are_sorted_stable_and_hide_the_source() {
        let m = format!("magnet:?xt=urn:btmh:1220{}", "a".repeat(64));
        let body = json!({"models": [
            {"name": "b", "revision": "2", "source": {"type": "http", "url": "https://files.example/x"}},
            {"name": "a--b", "revision": "1", "source": {"type": "huggingface", "repo": "a/b"}},
            {"name": "a--b", "revision": "1", "source": {"type": "huggingface", "repo": "a/b"}},
            {"name": "p2p-only", "revision": "3", "source": {"type": "p2p", "magnet": m}},
            {"name": "dual--m", "revision": "4", "source": {"type": "huggingface", "repo": "dual/m", "magnet": m}},
        ]});
        let h = hashes(&body);
        assert_eq!(h.len(), 4);
        assert!(h.windows(2).all(|w| w[0] < w[1]));
        assert!(h.contains(&catalog_pin_hash("a--b", "1", "huggingface", "a/b")));
        assert!(h.contains(&catalog_pin_hash(
            "b",
            "2",
            "http",
            "https://files.example/x"
        )));
        assert!(h.contains(&catalog_pin_hash("p2p-only", "3", "p2p", &m)));
        assert!(h.contains(&catalog_source_pin_hash(
            "dual--m",
            "4",
            Some("dual/m"),
            None,
            Some(&m)
        )));
        assert!(
            h.iter()
                .all(|x| x.len() == 16 && !x.contains("example") && !x.contains("magnet"))
        );
        assert!(hashes(&json!({})).is_empty());
    }
}
