use crate::protocol::RequestMode;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("Failed to read config file {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("Failed to parse TOML config: {0}")]
    Parse(#[from] toml::de::Error),
    #[error("Invalid configuration: {0}")]
    Validation(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerConfig {
    pub adapter: String,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default)]
    pub agent_timeout_secs: Option<u64>,
    #[serde(default)]
    pub agent_args: Vec<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub cooldown_secs: Option<u64>,
    #[serde(default)]
    pub max_concurrent: Option<u32>,
    #[serde(default)]
    pub env: HashMap<String, String>,
}

fn default_timeout_secs() -> u64 {
    120
}

fn default_agent_timeout_secs() -> u64 {
    5400
}

fn default_max_depth() -> u32 {
    2
}

fn default_cooldown_secs() -> u64 {
    300
}

fn default_queue_timeout_secs() -> u64 {
    1800
}

pub(crate) fn default_max_concurrent(peer: &str) -> u32 {
    if peer == "codex" {
        2
    } else {
        1
    }
}

fn default_adapter_runner() -> Vec<String> {
    vec![
        "uv".to_string(),
        "run".to_string(),
        "--project".to_string(),
        "adapters".to_string(),
        "python".to_string(),
        "-m".to_string(),
        "octomesh_adapters.runner".to_string(),
    ]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshConfig {
    #[serde(default = "default_max_depth")]
    pub max_depth: u32,
    #[serde(default = "default_cooldown_secs")]
    pub default_cooldown_secs: u64,
    #[serde(default = "default_adapter_runner")]
    pub adapter_runner: Vec<String>,
    #[serde(default)]
    pub adapter_runner_dir: Option<PathBuf>,
    #[serde(default)]
    pub deny_paths: Vec<PathBuf>,
    #[serde(default = "default_agent_timeout_secs")]
    pub agent_timeout_secs: u64,
    #[serde(default)]
    pub agent_memory_max: Option<String>,
    #[serde(default = "default_queue_timeout_secs")]
    pub queue_timeout_secs: u64,
    #[serde(default)]
    pub failover_when_busy: bool,
    #[serde(default)]
    pub roles: HashMap<String, Vec<String>>,
    #[serde(default)]
    pub peers: HashMap<String, PeerConfig>,
    /// File the config was loaded from. The router re-reads `max_concurrent`
    /// from it while jobs wait for a slot; every other setting is fixed when
    /// the job starts. The path is absolute but keeps its symlink components,
    /// so retargeting a symlinked config takes effect.
    #[serde(skip)]
    pub source_path: Option<PathBuf>,
}

impl MeshConfig {
    pub fn load_from_path(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path_ref = path.as_ref();
        let raw = fs::read_to_string(path_ref).map_err(|source| ConfigError::Io {
            path: path_ref.to_path_buf(),
            source,
        })?;
        let mut cfg = Self::parse(&raw)?;
        cfg.source_path = Some(std::path::absolute(path_ref).unwrap_or_else(|_| path_ref.into()));
        Ok(cfg)
    }

    /// Parse and validate config text. `source_path` is left unset.
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        let cfg: MeshConfig = toml::from_str(raw)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_depth == u32::MAX {
            return Err(ConfigError::Validation(
                "max_depth must leave room to represent a rejected hop".into(),
            ));
        }
        if self.adapter_runner.is_empty() {
            return Err(ConfigError::Validation(
                "adapter_runner must contain at least one executable token".to_string(),
            ));
        }
        if self.peers.is_empty() {
            return Err(ConfigError::Validation(
                "at least one peer must be defined under [peers]".to_string(),
            ));
        }
        if self.deny_paths.iter().any(|path| !path.is_absolute()) {
            return Err(ConfigError::Validation(
                "deny_paths must contain absolute paths".to_string(),
            ));
        }
        if !(1..=u32::MAX as u64).contains(&self.queue_timeout_secs) {
            return Err(ConfigError::Validation(
                "queue_timeout_secs must be between 1 and 4294967295 seconds".into(),
            ));
        }
        for (name, peer) in &self.peers {
            if peer.max_concurrent == Some(0) {
                return Err(ConfigError::Validation(format!(
                    "peer '{name}' max_concurrent must be positive"
                )));
            }
            for secs in [
                peer.timeout_secs,
                self.timeout_for(peer, RequestMode::Agent),
            ] {
                if !(1..=u32::MAX as u64).contains(&secs) {
                    return Err(ConfigError::Validation(format!(
                        "peer '{name}' timeout must be between 1 and {} seconds",
                        u32::MAX
                    )));
                }
            }
        }
        if self.peers.contains_key("*") || self.roles.contains_key("*") {
            return Err(ConfigError::Validation(
                "name '*' is reserved for mailbox broadcasts".to_string(),
            ));
        }
        for (role, chain) in &self.roles {
            if chain.is_empty() {
                return Err(ConfigError::Validation(format!(
                    "role '{role}' has an empty failover chain"
                )));
            }
            for peer_name in chain {
                if !self.peers.contains_key(peer_name) {
                    return Err(ConfigError::Validation(format!(
                        "role '{role}' references undefined peer '{peer_name}'"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Resolve a target string into an ordered list of candidate peer names.
    /// If `target` matches a configured role, returns its failover chain.
    /// If `target` matches a configured peer name, returns a single-element list.
    pub fn resolve_candidates(&self, target: &str) -> Option<Vec<String>> {
        if let Some(chain) = self.roles.get(target) {
            return Some(chain.clone());
        }
        if self.peers.contains_key(target) {
            return Some(vec![target.to_string()]);
        }
        None
    }

    pub fn cooldown_for_peer(&self, peer_name: &str) -> u64 {
        self.peers
            .get(peer_name)
            .and_then(|p| p.cooldown_secs)
            .unwrap_or(self.default_cooldown_secs)
    }

    pub fn max_concurrent_for_peer(&self, peer_name: &str) -> u32 {
        self.peers
            .get(peer_name)
            .and_then(|peer| peer.max_concurrent)
            .unwrap_or_else(|| default_max_concurrent(peer_name))
    }

    pub fn timeout_for(&self, peer: &PeerConfig, mode: RequestMode) -> u64 {
        match mode {
            RequestMode::Quick => peer.timeout_secs,
            RequestMode::Agent => peer.agent_timeout_secs.unwrap_or(self.agent_timeout_secs),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_with(peer_name: &str, role_name: &str) -> MeshConfig {
        let mut peers = HashMap::new();
        peers.insert(
            peer_name.to_string(),
            PeerConfig {
                adapter: "mock".to_string(),
                command: None,
                args: vec![],
                timeout_secs: 5,
                agent_timeout_secs: None,
                model: None,
                agent_args: vec![],
                cooldown_secs: None,
                max_concurrent: None,
                env: HashMap::new(),
            },
        );
        let mut roles = HashMap::new();
        roles.insert(role_name.to_string(), vec![peer_name.to_string()]);
        MeshConfig {
            max_depth: 2,
            default_cooldown_secs: 60,
            adapter_runner: vec!["true".to_string()],
            adapter_runner_dir: None,
            deny_paths: vec![],
            agent_timeout_secs: 5400,
            agent_memory_max: None,
            queue_timeout_secs: 300,
            failover_when_busy: false,
            roles,
            peers,
            source_path: None,
        }
    }

    #[test]
    fn reserves_only_the_broadcast_target() {
        assert!(cfg_with("*", "reviewer").validate().is_err());
        assert!(cfg_with("agy", "*").validate().is_err());
        assert!(cfg_with("all", "reviewer").validate().is_ok());
    }
}
