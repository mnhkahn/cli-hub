//! Configuration schema, TOML loading, path expansion, and validation.

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

/// Top-level `cli-hub` configuration.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HubConfig {
    /// Global hub settings (state directory, default workspace, etc.).
    #[serde(default)]
    pub hub: HubSettings,
    /// Registered external CLIs keyed by logical ID (e.g. `lark`, `cyeam`).
    #[serde(default)]
    pub clis: BTreeMap<String, CliConfig>,
    /// Global Skill Hub settings.
    #[serde(default)]
    pub skills: SkillsConfig,
    /// Registered system Agents keyed by logical ID (e.g. `antigravity`, `kilo`).
    #[serde(default)]
    pub agents: BTreeMap<String, AgentConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubSettings {
    /// Directory where cli-hub persists state such as `injected-manifest.json` and `skills-registry.json`.
    #[serde(default = "default_state_dir")]
    pub state_dir: String,
    /// Default working directory for spawned CLI/Agent processes when not overridden.
    #[serde(default)]
    pub default_workspace: Option<String>,
}

impl Default for HubSettings {
    fn default() -> Self {
        Self {
            state_dir: default_state_dir(),
            default_workspace: None,
        }
    }
}

fn default_state_dir() -> String {
    "~/.local/state/cli-hub".to_string()
}

/// Configuration for a registered external CLI tool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CliConfig {
    /// Executable name in `PATH` or absolute path.
    pub bin: String,
    /// Human-readable description.
    #[serde(default)]
    pub description: String,
    /// Default working directory for this CLI.
    #[serde(default)]
    pub cwd: Option<String>,
    /// Extra environment variables injected when executing this CLI.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Map of `<target_env> = "<host_env_name>"` copied from the host environment at runtime
    /// so secrets never need to be stored in plain text inside `hub.toml`.
    #[serde(default)]
    pub env_from: BTreeMap<String, String>,
    /// Environment variables explicitly removed before spawning.
    #[serde(default)]
    pub remove_env: Vec<String>,
    /// Default timeout in seconds for `exec` / `action` calls.
    #[serde(default = "default_cli_timeout_secs")]
    pub timeout_secs: u64,
    /// Directories containing skills bundled with or related to this CLI.
    #[serde(default)]
    pub skills_dirs: Vec<String>,
    /// Optional glob filters (e.g. `["lark-*"]`) applied when scanning `skills_dirs`.
    #[serde(default)]
    pub skill_filter: Vec<String>,
    /// Optional command used by `skill update` / `cli update`.
    #[serde(default)]
    pub update_cmd: Vec<String>,
    /// Declarative named actions wrapping common subcommands and streams.
    #[serde(default)]
    pub actions: BTreeMap<String, ActionConfig>,
}

fn default_cli_timeout_secs() -> u64 {
    60
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActionKind {
    #[default]
    Exec,
    Stream,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
    #[default]
    Text,
    Json,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StreamFraming {
    #[default]
    Ndjson,
    Lines,
}

/// Declarative action definition under `[clis.<id>.actions.<name>]`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionConfig {
    #[serde(default)]
    pub kind: ActionKind,
    /// Argument templates, e.g. `["im", "+messages-send", "--receive-id", "{{receive_id}}"]`.
    #[serde(default)]
    pub args: Vec<String>,
    /// Conditional arguments appended when the named parameter is present and truthy/non-null.
    ///
    /// Example: `thread = ["--reply-in-thread"]`, `file = ["--file", "{{file}}"]`.
    #[serde(default)]
    pub optional_args: BTreeMap<String, Vec<String>>,
    /// Optional template rendered and written to the child process stdin (useful for large JSON payloads).
    #[serde(default)]
    pub stdin: Option<String>,
    /// Expected output format for `exec` actions.
    #[serde(default)]
    pub output_format: OutputFormat,
    /// Framing mode for `stream` actions.
    #[serde(default)]
    pub framing: StreamFraming,
    /// Optional timeout override in seconds for `exec` actions.
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    /// Optional stderr marker indicating a streaming process is ready.
    #[serde(default)]
    pub ready_stderr_marker: Option<String>,
    /// Whether a streaming process should auto-restart on unexpected exit with exponential backoff.
    #[serde(default)]
    pub restart_on_exit: bool,
    /// Initial backoff in milliseconds before restarting an exited stream (default: 1000, max: 30000).
    #[serde(default = "default_restart_backoff_ms")]
    pub restart_backoff_ms: u64,
    /// Extra environment variables for this action.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

fn default_restart_backoff_ms() -> u64 {
    1000
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConflictPolicy {
    #[default]
    Skip,
    Backup,
}

/// Global Skill Hub configuration.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SkillsConfig {
    /// Additional local directories to scan for `SKILL.md` directories.
    #[serde(default)]
    pub scan_dirs: Vec<String>,
    /// Directories containing markdown prompt snippets to inject alongside skills.
    #[serde(default)]
    pub prompt_dirs: Vec<String>,
    /// How to handle an existing non-managed file/dir at a symlink target.
    #[serde(default)]
    pub conflict_policy: ConflictPolicy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AgentProtocol {
    #[default]
    Acp,
    AppServer,
    Http,
}

/// Configuration for a registered system Agent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentConfig {
    /// Display name (defaults to agent ID if empty).
    #[serde(default)]
    pub name: String,
    /// Wire protocol (`acp` is natively supported for stdio JSON-RPC agents).
    #[serde(default)]
    pub protocol: AgentProtocol,
    /// Executable name in `PATH` or absolute path (for stdio protocols).
    #[serde(default)]
    pub bin: String,
    /// Arguments passed when spawning the agent (e.g. `["acp"]` or `["--acp"]`).
    #[serde(default)]
    pub args: Vec<String>,
    /// Endpoint URL for HTTP-based agents (e.g. OpenCode `http://127.0.0.1:4096`).
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Optional Basic Auth username for HTTP-based agents (e.g. `"opencode"`).
    #[serde(default)]
    pub username: Option<String>,
    /// Optional Basic Auth password for HTTP-based agents (prefer `password_env` in config files).
    #[serde(default)]
    pub password: Option<String>,
    /// Optional environment variable name holding the HTTP agent's Basic Auth password.
    #[serde(default)]
    pub password_env: Option<String>,
    /// Optional sub-agent profile name (e.g. `"build"` for OpenCode).
    #[serde(default)]
    pub agent_name: Option<String>,
    /// Extra environment variables passed to the agent process.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Map of `<target_env> = "<host_env_name>"` copied from the host environment at runtime.
    #[serde(default)]
    pub env_from: BTreeMap<String, String>,
    /// Environment variables explicitly removed before spawning the agent.
    #[serde(default)]
    pub remove_env: Vec<String>,
    /// Timeout in seconds for `initialize` handshake (e.g. 90s for Kilo cold start).
    #[serde(default = "default_init_timeout_secs")]
    pub init_timeout_secs: u64,
    /// Optional ACP `authenticate` method ID (e.g. `"oauth-personal"` for Antigravity).
    #[serde(default)]
    pub auth_method: Option<String>,
    /// Optional default model ID to select via `session/set_model` after session creation.
    #[serde(default)]
    pub default_model: Option<String>,
    /// Auto-approve `session/request_permission` requests (`allow_once`) for unattended runs.
    #[serde(default = "default_true")]
    pub auto_approve_permissions: bool,
    /// Target directory where `cli-hub` creates symlinks for injected skills.
    #[serde(default)]
    pub skills_target: Option<String>,
    /// Optional markdown file where `cli-hub` injects a managed prompt block.
    #[serde(default)]
    pub prompt_target: Option<String>,
    /// Glob patterns selecting which skills to inject (default: `["*"]`).
    #[serde(default = "default_inject_skills")]
    pub inject_skills: Vec<String>,
}

fn default_init_timeout_secs() -> u64 {
    30
}

fn default_true() -> bool {
    true
}

fn default_inject_skills() -> Vec<String> {
    vec!["*".to_string()]
}

impl HubConfig {
    /// Load and validate a `HubConfig` from a TOML file.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config file: {}", path.display()))?;
        let cfg = Self::from_toml_str(&raw)
            .with_context(|| format!("failed to parse config file: {}", path.display()))?;
        Ok(cfg)
    }

    /// Parse and validate a `HubConfig` from a TOML string.
    pub fn from_toml_str(raw: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(raw).context("invalid TOML configuration")?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validate structural invariants of the configuration.
    pub fn validate(&self) -> Result<()> {
        for (id, cli) in &self.clis {
            ensure!(!id.trim().is_empty(), "CLI id cannot be empty");
            ensure!(
                !cli.bin.trim().is_empty(),
                "CLI '{id}' must specify a non-empty `bin`"
            );
            ensure!(
                cli.timeout_secs > 0,
                "CLI '{id}' `timeout_secs` must be greater than 0"
            );
        }
        for (id, agent) in &self.agents {
            ensure!(!id.trim().is_empty(), "Agent id cannot be empty");
            match agent.protocol {
                AgentProtocol::Acp | AgentProtocol::AppServer => {
                    ensure!(
                        !agent.bin.trim().is_empty(),
                        "Agent '{id}' ({:?}) must specify a non-empty `bin`",
                        agent.protocol
                    );
                }
                AgentProtocol::Http => {
                    ensure!(
                        agent
                            .endpoint
                            .as_deref()
                            .is_some_and(|e| !e.trim().is_empty()),
                        "HTTP Agent '{id}' must specify `endpoint`"
                    );
                }
            }
            ensure!(
                agent.init_timeout_secs > 0,
                "Agent '{id}' `init_timeout_secs` must be greater than 0"
            );
        }
        Ok(())
    }

    /// Resolved state directory path (`~` expanded).
    pub fn state_dir(&self) -> PathBuf {
        expand_path(&self.hub.state_dir)
    }

    /// Resolved default workspace path (`~` expanded), falling back to current dir.
    pub fn default_workspace(&self) -> Result<PathBuf> {
        if let Some(ws) = &self.hub.default_workspace {
            Ok(expand_path(ws))
        } else {
            std::env::current_dir().context("failed to determine current working directory")
        }
    }

    /// Return default config path (`~/.config/cli-hub/hub.toml`).
    pub fn default_config_path() -> PathBuf {
        expand_path("~/.config/cli-hub/hub.toml")
    }
}

/// Expand leading `~` or `~/` using `HOME`.
pub fn expand_path(raw: &str) -> PathBuf {
    if raw == "~"
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home);
    }
    if let Some(rest) = raw.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(raw)
}

/// Simple wildcard matcher supporting `*` (matches any substring) and `?` (matches any single char).
pub fn matches_pattern(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0, 0);
    let (mut star_idx, mut match_idx) = (None, 0);

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Check if an executable name or path exists and is executable on Unix.
pub fn is_executable_available(bin: &str) -> bool {
    if bin.trim().is_empty() {
        return false;
    }
    let check = |path: PathBuf| -> bool {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::metadata(path)
                .is_ok_and(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0))
        }
        #[cfg(not(unix))]
        {
            std::fs::metadata(path).is_ok_and(|m| m.is_file())
        }
    };
    let expanded = expand_path(bin);
    if bin.contains('/') {
        check(expanded)
    } else {
        std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
            .any(|dir| check(dir.join(bin)))
    }
}

/// Validate that a logical name is safe for use as a filename (no path traversal).
pub fn ensure_safe_name(name: &str) -> Result<()> {
    if name.trim().is_empty()
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
    {
        bail!("invalid name '{name}': must be a single safe path segment");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_minimal_config() {
        let toml = r#"
[clis.lark]
bin = "lark-cli"
skills_dirs = ["~/.agents/skills"]
skill_filter = ["lark-*"]

[clis.lark.actions.send]
kind = "exec"
args = ["im", "+messages-send", "--receive-id", "{{receive_id}}"]
output_format = "json"

[agents.antigravity]
protocol = "acp"
bin = "agy"
args = ["acp"]
skills_target = "~/.gemini/config/skills"
"#;
        let cfg = HubConfig::from_toml_str(toml).unwrap();
        assert_eq!(cfg.clis["lark"].bin, "lark-cli");
        assert_eq!(cfg.clis["lark"].actions["send"].kind, ActionKind::Exec);
        assert_eq!(cfg.agents["antigravity"].protocol, AgentProtocol::Acp);
        assert_eq!(cfg.agents["antigravity"].inject_skills, vec!["*"]);
    }

    #[test]
    fn wildcard_matching_works() {
        assert!(matches_pattern("*", "lark-im"));
        assert!(matches_pattern("lark-*", "lark-im"));
        assert!(!matches_pattern("lark-*", "cyeam-cli"));
        assert!(matches_pattern("*-im", "lark-im"));
        assert!(matches_pattern("a?c", "abc"));
        assert!(!matches_pattern("a?c", "abbc"));
    }
}
