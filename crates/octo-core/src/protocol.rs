use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestMode {
    #[default]
    Quick,
    Agent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AdapterErrorCode {
    Ok,
    RateLimited,
    Timeout,
    Transient,
    AuthError,
    CliNotFound,
    ExecError,
}

impl AdapterErrorCode {
    pub fn should_failover(&self) -> bool {
        matches!(
            self,
            AdapterErrorCode::RateLimited
                | AdapterErrorCode::Timeout
                | AdapterErrorCode::Transient
                | AdapterErrorCode::AuthError
                | AdapterErrorCode::CliNotFound
                | AdapterErrorCode::ExecError
        )
    }

    pub fn triggers_cooldown(&self) -> bool {
        matches!(
            self,
            AdapterErrorCode::RateLimited
                | AdapterErrorCode::Timeout
                | AdapterErrorCode::AuthError
                | AdapterErrorCode::CliNotFound
        )
    }

    pub fn is_transient(self) -> bool {
        matches!(self, Self::Transient)
    }

    /// Job event name for this status (the `Debug` spelling).
    pub fn event_name(self) -> &'static str {
        match self {
            Self::Ok => "Ok",
            Self::RateLimited => "RateLimited",
            Self::Timeout => "Timeout",
            Self::Transient => "Transient",
            Self::AuthError => "AuthError",
            Self::CliNotFound => "CliNotFound",
            Self::ExecError => "ExecError",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdapterRequest {
    pub peer: String,
    pub adapter: String,
    pub prompt: String,
    pub caller: String,
    pub depth: u32,
    pub include_diff: bool,
    pub readonly: bool,
    #[serde(default)]
    pub mode: RequestMode,
    #[serde(default)]
    pub deny_paths: Vec<String>,
    #[serde(default)]
    pub model: Option<String>,
    pub timeout_secs: u64,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub working_dir: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdapterResponse {
    pub status: AdapterErrorCode,
    #[serde(default)]
    pub output: String,
    #[serde(default)]
    pub error_message: Option<String>,
    #[serde(default)]
    pub peer: String,
    #[serde(default)]
    pub adapter: String,
    #[serde(default)]
    pub duration_ms: u64,
}
