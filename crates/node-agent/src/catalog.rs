//! Reads the model-loader catalog over the loader's local socket (`GET /catalog`) and reduces it
//! to `kindling_api::catalog_pin_hash` values, so `KindlingNode.status.catalog` names no repos or URLs.

use kindling_api::catalog_pin_hash;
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
    fn text(v: &Value) -> &str {
        v.as_str().unwrap_or_default()
    }
    let mut out: Vec<String> = body["models"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|m| {
            let s = &m["source"];
            let locator = if s["type"] == "http" {
                &s["url"]
            } else {
                &s["repo"]
            };
            catalog_pin_hash(
                text(&m["name"]),
                text(&m["revision"]),
                text(&s["type"]),
                text(locator),
            )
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
        let body = json!({"models": [
            {"name": "b", "revision": "2", "source": {"type": "http", "url": "https://files.example/x"}},
            {"name": "a--b", "revision": "1", "source": {"type": "huggingface", "repo": "a/b"}},
            {"name": "a--b", "revision": "1", "source": {"type": "huggingface", "repo": "a/b"}},
        ]});
        let h = hashes(&body);
        assert_eq!(h.len(), 2);
        assert!(h.windows(2).all(|w| w[0] < w[1]));
        assert!(h.contains(&catalog_pin_hash("a--b", "1", "huggingface", "a/b")));
        assert!(h.contains(&catalog_pin_hash(
            "b",
            "2",
            "http",
            "https://files.example/x"
        )));
        assert!(h.iter().all(|x| x.len() == 16 && !x.contains("example")));
        assert!(hashes(&json!({})).is_empty());
    }
}
