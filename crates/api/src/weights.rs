use k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::Condition;

/// Weights for workloads the operator does not run, pre-seeded on chosen nodes.
#[derive(CustomResource, Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[kube(
    group = "kindlingai.dev",
    version = "v1alpha1",
    kind = "KindlingWeights",
    plural = "kindlingweights",
    namespaced,
    status = "WeightsStatus",
    printcolumn = r#"{"name":"Revision","type":"string","jsonPath":".spec.revision"}"#,
    printcolumn = r#"{"name":"Ready","type":"string","jsonPath":".status.conditions[?(@.type==\"Ready\")].status"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct WeightsSpec {
    /// Valid combinations: `huggingFace` alone, `p2p` alone, `huggingFace` and `p2p` together,
    /// or `http` alone.
    pub source: WeightsSource,
    /// Pinned revision.
    pub revision: String,
    /// Catalog name; defaults to the Hugging Face repo with `/` replaced by `--`, or the object
    /// name for `http` and `p2p`-only sources.
    #[serde(default)]
    pub name: String,
    /// Globs; both lists empty means the whole revision.
    #[serde(default)]
    pub include: Vec<String>,
    #[serde(default)]
    pub exclude: Vec<String>,
    #[serde(default)]
    pub segment_sizes: Vec<SegmentSize>,
    /// Empty targets no node (catalog only).
    #[serde(default)]
    pub nodes: WeightsNodes,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WeightsSource {
    #[serde(default)]
    pub hugging_face: Option<HuggingFaceSource>,
    #[serde(default)]
    pub http: Option<HttpSource>,
    /// Peer-to-peer source. May be used alone or alongside `huggingFace`.
    #[serde(default)]
    pub p2p: Option<P2pSource>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct HuggingFaceSource {
    /// `org/name`.
    pub repo: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct HttpSource {
    pub url: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct P2pSource {
    /// Peer-to-peer magnet URI (`magnet:?xt=urn:btmh:1220...` or `magnet:?xt=urn:btih:...`).
    pub magnet: String,
}

impl WeightsSource {
    /// Validates the source combination and locators.
    ///
    /// Valid combinations: `huggingFace` alone, `p2p` alone, `huggingFace` + `p2p` together,
    /// or `http` alone.
    pub fn validate(&self) -> Result<(), String> {
        let has_hf = match &self.hugging_face {
            Some(hf) if hf.repo.is_empty() => {
                return Err("huggingFace.repo must not be empty".into());
            }
            Some(_) => true,
            None => false,
        };
        let has_http = match &self.http {
            Some(http) if http.url.is_empty() => {
                return Err("http.url must not be empty".into());
            }
            Some(_) => true,
            None => false,
        };
        let has_p2p = match &self.p2p {
            Some(p2p) => {
                validate_magnet(&p2p.magnet)?;
                true
            }
            None => false,
        };
        if has_http && (has_hf || has_p2p) {
            return Err("http source cannot be combined with huggingFace or p2p".into());
        }
        if !has_hf && !has_http && !has_p2p {
            return Err("source must specify huggingFace, p2p, or http".into());
        }
        Ok(())
    }
}

/// Validates a peer-to-peer magnet URI, requiring `magnet:?` and at least one valid
/// `xt=urn:btmh:1220<64-hex>` or `xt=urn:btih:<40-hex|32-base32>` hash parameter.
pub fn validate_magnet(uri: &str) -> Result<(), String> {
    parse_magnet_primary_hash(uri).map(|_| ())
}

/// Extracts the canonical primary info-hash (64-char lowercase hex v2 if present, else 40-char
/// lowercase hex v1) from a valid peer-to-peer magnet URI.
pub fn magnet_primary_hash(uri: &str) -> Option<String> {
    parse_magnet_primary_hash(uri).ok()
}

fn parse_magnet_primary_hash(uri: &str) -> Result<String, String> {
    if uri.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err("peer-to-peer magnet URI must not contain control characters".into());
    }
    let trimmed = uri.trim();
    let Some(query) = trimmed.strip_prefix("magnet:?") else {
        return Err("peer-to-peer magnet URI must start with \"magnet:?\"".into());
    };
    let mut v2: Option<String> = None;
    let mut v1: Option<String> = None;
    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k != "xt" && !k.starts_with("xt.") {
            continue;
        }
        let val = percent_decode(v);
        if let Some(rest) = val.strip_prefix("urn:btmh:1220") {
            if rest.len() == 64 && rest.bytes().all(|b| b.is_ascii_hexdigit()) {
                v2 = Some(rest.to_ascii_lowercase());
            } else {
                return Err(
                    "invalid v2 info-hash in peer-to-peer magnet URI: expected 64 hex chars after urn:btmh:1220"
                        .into(),
                );
            }
        } else if let Some(rest) = val.strip_prefix("urn:btih:") {
            if rest.len() == 40 && rest.bytes().all(|b| b.is_ascii_hexdigit()) {
                v1 = Some(rest.to_ascii_lowercase());
            } else if rest.len() == 32 && is_base32(rest) {
                let decoded = decode_base32_20(rest).ok_or_else(|| {
                    "invalid base32 v1 info-hash in peer-to-peer magnet URI".to_string()
                })?;
                v1 = Some(hex::encode(decoded));
            } else {
                return Err(
                    "invalid v1 info-hash in peer-to-peer magnet URI: expected 40 hex or 32 base32 chars"
                        .into(),
                );
            }
        }
    }
    v2.or(v1).ok_or_else(|| {
        "peer-to-peer magnet URI must include at least one xt=urn:btmh:1220<sha256> or xt=urn:btih:<sha1> hash"
            .into()
    })
}

fn decode_base32_20(s: &str) -> Option<[u8; 20]> {
    let mut out = [0u8; 20];
    let mut bits: u32 = 0;
    let mut nbits: u8 = 0;
    let mut idx = 0usize;
    for b in s.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a',
            b'2'..=b'7' => b - b'2' + 26,
            _ => return None,
        };
        bits = (bits << 5) | u32::from(val);
        nbits += 5;
        if nbits >= 8 {
            nbits -= 8;
            if idx < 20 {
                out[idx] = ((bits >> nbits) & 0xff) as u8;
                idx += 1;
            }
        }
    }
    (idx == 20).then_some(out)
}

fn is_base32(s: &str) -> bool {
    s.bytes()
        .all(|b| matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'2'..=b'7'))
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct SegmentSize {
    pub path: String,
    pub size: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
pub struct WeightsNodes {
    #[serde(default)]
    pub names: Vec<String>,
    #[serde(default)]
    pub selector: Option<LabelSelector>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct WeightsStatus {
    /// Relative to the node's store path: `models/<name>/<revision>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default)]
    pub nodes: Vec<WeightsNodeStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    /// `Ready`, `Conflict`, ...
    #[serde(default)]
    pub conditions: Vec<Condition>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-preserve-unknown-fields" = true))]
pub struct WeightsNodeStatus {
    #[serde(default)]
    pub name: String,
    /// Model-loader state, passed through.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_done: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_total: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_v2() -> String {
        format!("magnet:?xt=urn:btmh:1220{}", "a".repeat(64))
    }

    fn valid_v1_hex() -> String {
        format!(
            "magnet:?xt=urn:btih:{}",
            "0123456789abcdef".repeat(2) + "01234567"
        )
    }

    fn valid_v1_b32() -> String {
        format!("magnet:?xt=urn:btih:{}", "A".repeat(32))
    }

    #[test]
    fn magnet_validation_accepts_valid_and_rejects_invalid_uris() {
        assert!(validate_magnet(&valid_v2()).is_ok());
        assert!(validate_magnet(&valid_v1_hex()).is_ok());
        assert!(validate_magnet(&valid_v1_b32()).is_ok());
        // Hybrid v2 + v1 and percent-encoded colons with extra query params.
        let hybrid = format!(
            "magnet:?xt=urn%3Abtmh%3A1220{}&xt.1=urn:btih:{}&dn=model",
            "f".repeat(64),
            "b".repeat(40)
        );
        assert!(validate_magnet(&hybrid).is_ok());

        for bad in [
            "",
            "https://example.com/model",
            "magnet:",
            "magnet:?",
            "magnet:?dn=only-name",
            "magnet:?xt=urn:btmh:1220abcd",
            &format!("magnet:?xt=urn:btmh:1220{}", "g".repeat(64)),
            "magnet:?xt=urn:btih:1234",
            &format!("magnet:?xt=urn:btih:{}", "0".repeat(32)), // 0 is not valid base32
            &format!("magnet:?xt=urn:btmh:1220{}&xt=urn:btih:bad", "a".repeat(64)),
            &format!("magnet:?xt=urn:btmh:1220{}\n", "a".repeat(64)),
        ] {
            assert!(validate_magnet(bad).is_err(), "should reject {bad:?}");
            assert_eq!(magnet_primary_hash(bad), None);
        }

        // Primary hash prefers lowercase v2 over v1, and decodes base32 v1 to 40-char hex.
        assert_eq!(magnet_primary_hash(&valid_v2()), Some("a".repeat(64)));
        assert_eq!(magnet_primary_hash(&hybrid), Some("f".repeat(64)));
        assert_eq!(
            magnet_primary_hash(&valid_v1_hex()),
            Some("0123456789abcdef".repeat(2) + "01234567")
        );
        assert_eq!(magnet_primary_hash(&valid_v1_b32()), Some("0".repeat(40)));
    }

    #[test]
    fn weights_source_validates_allowed_combinations() {
        let hf = Some(HuggingFaceSource {
            repo: "org/model".into(),
        });
        let p2p = Some(P2pSource { magnet: valid_v2() });
        let http = Some(HttpSource {
            url: "https://files.example/model".into(),
        });

        assert!(
            WeightsSource {
                hugging_face: hf.clone(),
                http: None,
                p2p: None
            }
            .validate()
            .is_ok()
        );
        assert!(
            WeightsSource {
                hugging_face: None,
                http: None,
                p2p: p2p.clone()
            }
            .validate()
            .is_ok()
        );
        assert!(
            WeightsSource {
                hugging_face: hf.clone(),
                http: None,
                p2p: p2p.clone()
            }
            .validate()
            .is_ok()
        );
        assert!(
            WeightsSource {
                hugging_face: None,
                http: http.clone(),
                p2p: None
            }
            .validate()
            .is_ok()
        );

        // Reject all empty, http combinations, and empty fields.
        assert!(WeightsSource::default().validate().is_err());
        assert!(
            WeightsSource {
                hugging_face: hf.clone(),
                http: http.clone(),
                p2p: None
            }
            .validate()
            .is_err()
        );
        assert!(
            WeightsSource {
                hugging_face: None,
                http: http.clone(),
                p2p: p2p.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            WeightsSource {
                hugging_face: hf,
                http,
                p2p
            }
            .validate()
            .is_err()
        );
        assert!(
            WeightsSource {
                hugging_face: Some(HuggingFaceSource {
                    repo: String::new()
                }),
                http: None,
                p2p: None,
            }
            .validate()
            .is_err()
        );
        assert!(
            WeightsSource {
                hugging_face: None,
                http: Some(HttpSource { url: String::new() }),
                p2p: None,
            }
            .validate()
            .is_err()
        );
        assert!(
            WeightsSource {
                hugging_face: None,
                http: None,
                p2p: Some(P2pSource {
                    magnet: "not-a-magnet".into()
                }),
            }
            .validate()
            .is_err()
        );
    }
}
