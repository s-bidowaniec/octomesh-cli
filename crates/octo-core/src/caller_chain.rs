//! Encode and decode the caller chain passed to child processes.

use serde::Deserialize;

/// Legacy comma-separated caller chain. Lossy for peer names that contain a
/// comma or leading/trailing whitespace; kept for existing sessions and tools.
pub const CALLER_CHAIN_ENV: &str = "OCTOMESH_CALLER_CHAIN";
/// Lossless caller chain, encoded as `{"v":1,"chain":["peer", ...]}` and
/// specified by `schemas/caller-chain.v1.schema.json`.
pub const CALLER_CHAIN_JSON_ENV: &str = "OCTOMESH_CALLER_CHAIN_JSON";

/// Encode `chain` for [`CALLER_CHAIN_JSON_ENV`].
pub fn encode_caller_chain_json(chain: &[String]) -> String {
    serde_json::json!({ "v": 1, "chain": chain }).to_string()
}

/// Decode the caller chain from the values of [`CALLER_CHAIN_JSON_ENV`] and
/// [`CALLER_CHAIN_ENV`].
///
/// The lossless value wins while it is valid and the legacy value is absent or
/// is exactly its comma join, so it cannot go stale after someone overrides
/// only the legacy variable. A lossless value that does not match the v1
/// schema, including one with unknown fields, is ignored. Otherwise the legacy
/// value is split on commas.
pub fn decode_caller_chain(json: Option<&str>, legacy: Option<&str>) -> Vec<String> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Encoded {
        v: u32,
        chain: Vec<String>,
    }
    // Keep every element, including the empty name that `[peers.""]` allows.
    let lossless = json
        .and_then(|raw| serde_json::from_str::<Encoded>(raw).ok())
        .filter(|encoded| encoded.v == 1)
        .map(|encoded| encoded.chain);
    match (lossless, legacy) {
        (Some(chain), None) => chain,
        (Some(chain), Some(raw)) if raw == chain.join(",") => chain,
        (_, Some(raw)) => raw
            .split(',')
            .map(str::trim)
            .filter(|peer| !peer.is_empty())
            .map(String::from)
            .collect(),
        (None, None) => Vec::new(),
    }
}

/// Tests against the golden vectors shared with `tests/contract`.
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use std::path::{Path, PathBuf};

    fn repo_root() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
    }

    fn examples(kind: &str) -> Vec<(PathBuf, String)> {
        let dir = repo_root()
            .join("schemas/examples/caller-chain/v1")
            .join(kind);
        let mut paths: Vec<_> = std::fs::read_dir(&dir)
            .unwrap_or_else(|err| panic!("{}: {err}", dir.display()))
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
            .collect();
        paths.sort();
        assert!(!paths.is_empty(), "no {kind} caller-chain examples");
        paths
            .into_iter()
            .map(|path| {
                let raw = std::fs::read_to_string(&path).unwrap();
                (path, raw.trim_end().to_owned())
            })
            .collect()
    }

    #[test]
    fn valid_examples_decode_and_encode_losslessly() {
        for (path, raw) in examples("valid") {
            let expected: Vec<String> = serde_json::from_value(
                serde_json::from_str::<Value>(&raw).unwrap()["chain"].clone(),
            )
            .unwrap();
            assert_eq!(decode_caller_chain(Some(&raw), None), expected, "{path:?}");
            let legacy = expected.join(",");
            assert_eq!(
                decode_caller_chain(Some(&raw), Some(&legacy)),
                expected,
                "{path:?}"
            );
            let encoded = encode_caller_chain_json(&expected);
            assert_eq!(
                serde_json::from_str::<Value>(&encoded).unwrap(),
                serde_json::from_str::<Value>(&raw).unwrap(),
                "{path:?}"
            );
        }
    }

    #[test]
    fn invalid_examples_fall_back_to_the_legacy_value() {
        for (path, raw) in examples("invalid") {
            assert_eq!(
                decode_caller_chain(Some(&raw), None),
                Vec::<String>::new(),
                "{path:?}"
            );
            assert_eq!(
                decode_caller_chain(Some(&raw), Some(" a ,b,")),
                ["a", "b"],
                "{path:?}"
            );
        }
    }

    #[test]
    fn decode_vectors_follow_the_documented_fallback() {
        #[derive(Deserialize)]
        struct Vector {
            name: String,
            json: Option<String>,
            legacy: Option<String>,
            chain: Vec<String>,
        }
        let path = repo_root().join("tests/contract/fixtures/caller-chain-decode.v1.json");
        let vectors: Vec<Vector> =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        assert!(!vectors.is_empty());
        for vector in vectors {
            assert_eq!(
                decode_caller_chain(vector.json.as_deref(), vector.legacy.as_deref()),
                vector.chain,
                "{}",
                vector.name
            );
        }
    }
}
