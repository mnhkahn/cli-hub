//! `cli-hub-core`: Embeddable Rust framework for CLI registration, Skill symlink injection,
//! and multi-protocol Agent orchestration.
//!
//! # Quick Start (Embedding in a Business System like `mr-li`)
//!
//! ```no_run
//! use cli_hub_core::{CliHub, agent::SessionOptions};
//! use serde_json::json;
//!
//! # async fn demo() -> anyhow::Result<()> {
//! let hub = CliHub::from_file("~/.config/cli-hub/hub.toml")?;
//!
//! // 1. Scan and symlink-inject registered CLI skills into system Agents.
//! let report = hub.skills().sync(None)?;
//! println!("synced {} agent(s)", report.agents.len());
//!
//! // 2. Invoke a registered CLI declarative action (e.g. lark-cli).
//! let _out = hub
//!     .cli()
//!     .action("lark", "send_message", json!({
//!         "receive_id": "ou_xxx",
//!         "content": "{\"text\":\"hello\"}"
//!     }))
//!     .await?;
//!
//! // 3. Create an ACP session on a registered system Agent and send a prompt.
//! let sid = hub.agents().create_session("antigravity", SessionOptions::default()).await?;
//! let reply = hub.agents().prompt(&sid, "Summarize today's tasks").await?;
//! println!("{reply}");
//! # Ok(())
//! # }
//! ```

pub mod agent;
pub mod cli;
pub mod config;
pub mod skill;

use agent::{AgentHub, AgentSummary};
use anyhow::{Context, Result};
use cli::{CliRuntime, CliSummary, CliUpdateResult};
use config::{HubConfig, expand_path};
use serde::{Deserialize, Serialize};
use skill::{DoctorReport, SkillHub, SyncReport};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

/// Consolidated management overview of the entire `cli-hub` instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubStatus {
    pub config_path: Option<PathBuf>,
    pub state_dir: PathBuf,
    pub clis: Vec<CliSummary>,
    pub skills_count: usize,
    pub agents: Vec<AgentSummary>,
    pub doctor: DoctorReport,
}

/// Combined report returned by [`CliHub::upgrade_all`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpgradeReport {
    pub cli_updates: Vec<CliUpdateResult>,
    pub skill_sync: SyncReport,
}

/// Main embeddable entry point combining CLI Runtime, Skill Hub, and Agent Hub.
#[derive(Clone)]
pub struct CliHub {
    cfg: Arc<HubConfig>,
    config_path: Option<PathBuf>,
    cli: CliRuntime,
    skills: SkillHub,
    agents: AgentHub,
}

impl CliHub {
    /// Construct a `CliHub` from an already-loaded [`HubConfig`].
    pub fn new(cfg: HubConfig) -> Result<Self> {
        Self::with_path(cfg, None)
    }

    fn with_path(cfg: HubConfig, config_path: Option<PathBuf>) -> Result<Self> {
        cfg.validate()?;
        let cfg = Arc::new(cfg);
        Ok(Self {
            cli: CliRuntime::new(cfg.clone()),
            skills: SkillHub::new(cfg.clone()),
            agents: AgentHub::new(cfg.clone()),
            cfg,
            config_path,
        })
    }

    /// Load a `CliHub` from a TOML configuration file (`~` is expanded automatically).
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let raw = path.as_ref().to_string_lossy();
        let expanded = expand_path(&raw);
        let cfg = HubConfig::from_file(&expanded)?;
        Self::with_path(cfg, Some(expanded))
    }

    /// Load a `CliHub` from the default configuration path (`~/.config/cli-hub/hub.toml`).
    pub fn from_default_config() -> Result<Self> {
        Self::from_file(HubConfig::default_config_path())
    }

    /// Access the underlying immutable configuration.
    pub fn config(&self) -> &HubConfig {
        &self.cfg
    }

    /// Path of the config file this `CliHub` was loaded from, if any.
    pub fn config_path(&self) -> Option<&Path> {
        self.config_path.as_deref()
    }

    /// Serialize the current effective configuration to pretty TOML.
    pub fn export_config_toml(&self) -> Result<String> {
        toml::to_string_pretty(self.cfg.as_ref()).context("failed to serialize config to TOML")
    }

    /// Serialize the current effective configuration to pretty JSON.
    pub fn export_config_json(&self) -> Result<String> {
        serde_json::to_string_pretty(self.cfg.as_ref())
            .context("failed to serialize config to JSON")
    }

    /// Return a unified management status snapshot across CLIs, Skills, Agents, and diagnostics.
    pub fn status(&self) -> Result<HubStatus> {
        let doctor = self.skills.doctor()?;
        Ok(HubStatus {
            config_path: self.config_path.clone(),
            state_dir: self.cfg.state_dir(),
            clis: self.cli.list(),
            skills_count: doctor.total_skills,
            agents: self.agents.list(),
            doctor,
        })
    }

    /// Upgrade all registered CLIs that configure `update_cmd`, then re-scan and sync Skills
    /// to all configured Agents.
    pub async fn upgrade_all(&self) -> Result<UpgradeReport> {
        let cli_updates = self.cli.update_all().await;
        let skill_sync = self.skills.sync(None)?;
        Ok(UpgradeReport {
            cli_updates,
            skill_sync,
        })
    }

    /// Access the CLI runtime (`exec`, `action`, `stream`, `update`, `update_all`).
    pub fn cli(&self) -> &CliRuntime {
        &self.cli
    }

    /// Access the Skill Hub (`scan`, `register`, `unregister`, `sync`, `doctor`).
    pub fn skills(&self) -> &SkillHub {
        &self.skills
    }

    /// Access the Agent Hub (`list`, `diagnostics`, `create_session`, `models`, `set_model`, `prompt`, `abort`).
    pub fn agents(&self) -> &AgentHub {
        &self.agents
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn status_config_export_and_upgrade_all_work() {
        let tmp = TempDir::new().unwrap();
        let state = tmp.path().join("state");
        let cfg = HubConfig::from_toml_str(&format!(
            r#"
[hub]
state_dir = "{state}"

[clis.ok_cli]
bin = "/bin/sh"
update_cmd = ["/bin/sh", "-c", "printf 'upgraded ok'"]

[clis.skip_cli]
bin = "/bin/sh"
"#,
            state = state.display()
        ))
        .unwrap();

        let hub = CliHub::new(cfg).unwrap();
        assert!(hub.export_config_toml().unwrap().contains("[clis.ok_cli]"));
        assert!(hub.export_config_json().unwrap().contains("ok_cli"));

        let status = hub.status().unwrap();
        assert_eq!(status.clis.len(), 2);

        let report = hub.upgrade_all().await.unwrap();
        assert_eq!(report.cli_updates.len(), 2);
        let ok = report
            .cli_updates
            .iter()
            .find(|r| r.cli_id == "ok_cli")
            .unwrap();
        assert!(!ok.skipped && ok.success && ok.stdout.contains("upgraded ok"));
        let skip = report
            .cli_updates
            .iter()
            .find(|r| r.cli_id == "skip_cli")
            .unwrap();
        assert!(skip.skipped && skip.success);
    }
}
