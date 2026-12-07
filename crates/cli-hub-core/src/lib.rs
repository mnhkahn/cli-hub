//! `cli-hub-core`: Embeddable Rust framework for CLI registration, Skill symlink injection,
//! and ACP Agent orchestration.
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

use agent::AgentHub;
use anyhow::Result;
use cli::CliRuntime;
use config::{HubConfig, expand_path};
use skill::SkillHub;
use std::{path::Path, sync::Arc};

/// Main embeddable entry point combining CLI Runtime, Skill Hub, and ACP Agent Hub.
#[derive(Clone)]
pub struct CliHub {
    cfg: Arc<HubConfig>,
    cli: CliRuntime,
    skills: SkillHub,
    agents: AgentHub,
}

impl CliHub {
    /// Construct a `CliHub` from an already-loaded [`HubConfig`].
    pub fn new(cfg: HubConfig) -> Result<Self> {
        cfg.validate()?;
        let cfg = Arc::new(cfg);
        Ok(Self {
            cli: CliRuntime::new(cfg.clone()),
            skills: SkillHub::new(cfg.clone()),
            agents: AgentHub::new(cfg.clone()),
            cfg,
        })
    }

    /// Load a `CliHub` from a TOML configuration file (`~` is expanded automatically).
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let raw = path.as_ref().to_string_lossy();
        let expanded = expand_path(&raw);
        let cfg = HubConfig::from_file(expanded)?;
        Self::new(cfg)
    }

    /// Load a `CliHub` from the default configuration path (`~/.config/cli-hub/hub.toml`).
    pub fn from_default_config() -> Result<Self> {
        Self::from_file(HubConfig::default_config_path())
    }

    /// Access the underlying immutable configuration.
    pub fn config(&self) -> &HubConfig {
        &self.cfg
    }

    /// Access the CLI runtime (`exec`, `action`, `stream`, `update`).
    pub fn cli(&self) -> &CliRuntime {
        &self.cli
    }

    /// Access the Skill Hub (`scan`, `register`, `unregister`, `sync`, `doctor`).
    pub fn skills(&self) -> &SkillHub {
        &self.skills
    }

    /// Access the ACP Agent Hub (`list`, `diagnostics`, `create_session`, `prompt`, `abort`).
    pub fn agents(&self) -> &AgentHub {
        &self.agents
    }
}
