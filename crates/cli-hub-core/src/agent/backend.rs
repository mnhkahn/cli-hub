//! Extensible Agent backend trait, model metadata, and interaction hooks.

use crate::config::AgentConfig;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

pub const DEFAULT_PROMPT_TIMEOUT: Duration = Duration::from_secs(30 * 60);

/// Boxed `Send` future used by async traits without requiring extra proc-macro crates.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Callback receiving cumulative text updates during an active `prompt`.
pub type ProgressObserver<'a> = dyn FnMut(&str) + Send + 'a;

/// Model entry reported by an Agent backend.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModelInfo {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub raw: Value,
}

/// Options when creating or resuming an Agent session.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SessionOptions {
    /// Working directory for the Agent session (falls back to `hub.default_workspace` or current dir).
    pub cwd: Option<PathBuf>,
    /// Optional model override (falls back to `agent.default_model`).
    pub model: Option<String>,
    /// Optional MCP server descriptors passed to the Agent.
    #[serde(default)]
    pub mcp_servers: Vec<Value>,
}

/// Result returned by [`AgentBackend::create_session`] / [`AgentBackend::resume_session`].
#[derive(Debug, Clone)]
pub struct SessionCreated {
    pub raw_session_id: String,
    pub available_models: Vec<ModelInfo>,
}

/// Prompt payload sent to an Agent session.
#[derive(Debug, Clone)]
pub struct PromptRequest {
    pub text: String,
    /// Optional image attachments.
    pub images: Vec<ImageAttachment>,
    /// Prompt execution timeout (defaults to 30 minutes).
    pub timeout: Duration,
}

impl PromptRequest {
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            images: Vec::new(),
            timeout: DEFAULT_PROMPT_TIMEOUT,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImageAttachment {
    pub mime_type: String,
    pub base64_data: String,
}

/// Permission request raised by an Agent during tool execution.
#[derive(Debug, Clone)]
pub struct PermissionRequest {
    pub session_id: String,
    pub options: Vec<Value>,
    pub raw: Value,
}

/// Decision returned by [`InteractionHandler::on_permission`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionDecision {
    SelectOption(String),
    Cancel,
}

/// Structured user-input / form question raised by an Agent.
#[derive(Debug, Clone)]
pub struct QuestionRequest {
    pub session_id: String,
    pub raw: Value,
}

/// Hook allowing a business system (e.g. `mr-li` with Feishu interactive cards) to handle
/// Agent permission prompts and structured follow-up questions asynchronously.
pub trait InteractionHandler: Send + Sync {
    fn on_permission(&self, req: PermissionRequest) -> BoxFuture<'_, PermissionDecision>;

    fn on_question(&self, _req: QuestionRequest) -> BoxFuture<'_, Option<Value>> {
        Box::pin(async { None })
    }
}

/// Default handler: selects `allow_once` if `auto_approve` is true, otherwise cancels.
#[derive(Debug, Clone)]
pub struct DefaultInteractionHandler {
    pub auto_approve: bool,
}

impl InteractionHandler for DefaultInteractionHandler {
    fn on_permission(&self, req: PermissionRequest) -> BoxFuture<'_, PermissionDecision> {
        let auto_approve = self.auto_approve;
        Box::pin(async move {
            if auto_approve
                && let Some(opt_id) = req
                    .options
                    .iter()
                    .find(|o| o["kind"] == "allow_once")
                    .and_then(|o| o["optionId"].as_str())
            {
                return PermissionDecision::SelectOption(opt_id.to_owned());
            }
            PermissionDecision::Cancel
        })
    }
}

/// Pluggable Agent protocol backend (e.g. built-in ACP, built-in AppServer, or custom HTTP/OpenCode).
pub trait AgentBackend: Send + Sync {
    fn create_session<'a>(
        &'a self,
        session_id_preview: &'a str,
        agent_id: &'a str,
        agent_cfg: &'a AgentConfig,
        opts: &'a SessionOptions,
        cwd: &'a Path,
    ) -> BoxFuture<'a, Result<SessionCreated>>;

    fn resume_session<'a>(
        &'a self,
        qualified_session_id: &'a str,
        agent_id: &'a str,
        agent_cfg: &'a AgentConfig,
        raw_session_id: &'a str,
        opts: &'a SessionOptions,
        cwd: &'a Path,
    ) -> BoxFuture<'a, Result<SessionCreated>>;

    fn is_live<'a>(&'a self, qualified_session_id: &'a str) -> BoxFuture<'a, bool>;

    fn bind_session_id<'a>(
        &'a self,
        preview_key: &'a str,
        qualified_session_id: &'a str,
    ) -> BoxFuture<'a, ()>;

    fn prompt<'a, 'b>(
        &'a self,
        qualified_session_id: &'a str,
        req: &'a PromptRequest,
        handler: Arc<dyn InteractionHandler>,
        progress: Option<&'a mut ProgressObserver<'b>>,
    ) -> BoxFuture<'a, Result<String>>;

    fn set_model<'a>(
        &'a self,
        qualified_session_id: &'a str,
        model_id: &'a str,
    ) -> BoxFuture<'a, Result<()>>;

    fn models<'a>(&'a self, qualified_session_id: &'a str)
    -> BoxFuture<'a, Result<Vec<ModelInfo>>>;

    fn abort<'a>(&'a self, qualified_session_id: &'a str) -> BoxFuture<'a, Result<()>>;

    fn close_session<'a>(&'a self, qualified_session_id: &'a str) -> BoxFuture<'a, Result<()>> {
        self.abort(qualified_session_id)
    }
}
