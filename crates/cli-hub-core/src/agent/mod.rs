//! Config-driven Agent registry and ACP (Agent Client Protocol) session runtime.

pub mod rpc;

use crate::config::{AgentConfig, AgentProtocol, HubConfig, expand_path, is_executable_available};
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rpc::{DISCONNECTED_METHOD, Rpc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{process::Command, sync::Mutex as AsyncMutex};

const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_PROMPT_TIMEOUT: Duration = Duration::from_secs(30 * 60);
const MAX_TEXT: usize = 2 * 1024 * 1024;
const MAX_RESIDENT_SESSIONS: usize = 8;

/// Callback receiving cumulative text updates during an active `prompt`.
pub type ProgressObserver<'a> = dyn FnMut(&str) + Send + 'a;

/// Summary metadata for a registered Agent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentSummary {
    pub id: String,
    pub name: String,
    pub protocol: AgentProtocol,
    pub bin: String,
    pub endpoint: Option<String>,
    pub available: bool,
    pub skills_target: Option<PathBuf>,
}

/// Options when creating a new Agent session.
#[derive(Debug, Clone, Default)]
pub struct SessionOptions {
    /// Working directory for the Agent session (falls back to `hub.default_workspace` or current dir).
    pub cwd: Option<PathBuf>,
    /// Optional model override (falls back to `agent.default_model`).
    pub model: Option<String>,
    /// Optional MCP server descriptors passed to ACP `session/new` / `session/load`.
    pub mcp_servers: Vec<Value>,
}

/// Prompt payload sent to an Agent session.
#[derive(Debug, Clone)]
pub struct PromptRequest {
    pub text: String,
    /// Optional image attachments (`{ "mime": "image/png", "data": "<base64>" }`).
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

struct SessionRuntime {
    rpc: Arc<Rpc>,
    agent_id: String,
    raw_session_id: String,
    auto_approve: bool,
    active: Mutex<bool>,
}

/// Config-driven runtime managing registered system Agents and their ACP sessions.
#[derive(Clone)]
pub struct AgentHub {
    cfg: Arc<HubConfig>,
    sessions: Arc<AsyncMutex<HashMap<String, Arc<SessionRuntime>>>>,
}

impl AgentHub {
    pub fn new(cfg: Arc<HubConfig>) -> Self {
        Self {
            cfg,
            sessions: Arc::new(AsyncMutex::new(HashMap::new())),
        }
    }

    /// List all registered Agents with binary/endpoint availability status.
    pub fn list(&self) -> Vec<AgentSummary> {
        self.cfg
            .agents
            .iter()
            .map(|(id, a)| {
                let available = match a.protocol {
                    AgentProtocol::Http => a.endpoint.as_deref().is_some_and(|e| !e.is_empty()),
                    AgentProtocol::Acp | AgentProtocol::AppServer => {
                        is_executable_available(&a.bin)
                    }
                };
                AgentSummary {
                    id: id.clone(),
                    name: if a.name.is_empty() {
                        id.clone()
                    } else {
                        a.name.clone()
                    },
                    protocol: a.protocol,
                    bin: a.bin.clone(),
                    endpoint: a.endpoint.clone(),
                    available,
                    skills_target: a.skills_target.as_deref().map(expand_path),
                }
            })
            .collect()
    }

    /// Return a human-readable diagnostic summary of all registered Agents.
    pub fn diagnostics(&self) -> String {
        self.list()
            .into_iter()
            .map(|a| {
                let status = if a.available {
                    "available"
                } else {
                    "not found / unconfigured"
                };
                format!("{} ({}) · {:?} · {}", a.id, a.name, a.protocol, status)
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Create a new session on a registered ACP Agent and return its qualified session ID.
    pub async fn create_session(&self, agent_id: &str, opts: SessionOptions) -> Result<String> {
        let agent_cfg = self.get_agent(agent_id)?;
        ensure!(
            agent_cfg.protocol == AgentProtocol::Acp,
            "Agent '{agent_id}' uses {:?}; currently only ACP stdio agents are managed by AgentHub",
            agent_cfg.protocol
        );

        let cwd = match opts.cwd {
            Some(p) => p,
            None => self.cfg.default_workspace()?,
        };
        let (rpc, _init) = self.launch_acp(agent_id, agent_cfg, &cwd).await?;
        let created = rpc
            .request(
                "session/new",
                json!({
                    "cwd": cwd,
                    "mcpServers": opts.mcp_servers,
                }),
                CONTROL_TIMEOUT,
            )
            .await
            .with_context(|| format!("Agent '{agent_id}' failed to create ACP session"))?;

        let raw_id = created["sessionId"]
            .as_str()
            .context("Agent session/new response missing sessionId")?
            .to_owned();

        if let Some(model) = opts.model.as_deref().or(agent_cfg.default_model.as_deref()) {
            rpc.request(
                "session/set_model",
                json!({
                    "sessionId": raw_id,
                    "modelId": model,
                }),
                CONTROL_TIMEOUT,
            )
            .await
            .with_context(|| format!("Agent '{agent_id}' failed to select model '{model}'"))?;
        }

        let qualified = encode_session_id(agent_id, &raw_id);
        let runtime = Arc::new(SessionRuntime {
            rpc,
            agent_id: agent_id.to_string(),
            raw_session_id: raw_id,
            auto_approve: agent_cfg.auto_approve_permissions,
            active: Mutex::new(false),
        });
        self.remember(&qualified, runtime).await;
        Ok(qualified)
    }

    /// Send a plain text prompt to an existing session and return the final text response.
    pub async fn prompt(&self, session_id: &str, text: &str) -> Result<String> {
        self.prompt_with_progress(session_id, PromptRequest::text(text), None)
            .await
    }

    /// Send a prompt (with optional images and progress callback) to an existing session.
    pub async fn prompt_with_progress(
        &self,
        session_id: &str,
        req: PromptRequest,
        mut progress: Option<&mut ProgressObserver<'_>>,
    ) -> Result<String> {
        let runtime = self.resolve_runtime(session_id).await?;
        {
            let mut active = runtime.active.lock().unwrap();
            ensure!(
                !*active,
                "session '{session_id}' already has an active prompt running"
            );
            *active = true;
        }

        let run_result = tokio::time::timeout(
            req.timeout,
            run_acp_prompt(&runtime, &req.text, &req.images, progress.as_deref_mut()),
        )
        .await;

        *runtime.active.lock().unwrap() = false;

        match run_result {
            Ok(inner) => inner,
            Err(_) => {
                let _ = runtime.rpc.kill().await;
                self.sessions.lock().await.remove(session_id);
                bail!(
                    "Agent prompt timed out after {}s; process stopped",
                    req.timeout.as_secs()
                );
            }
        }
    }

    /// Abort an in-flight prompt and terminate its underlying Agent process group.
    pub async fn abort(&self, session_id: &str) -> Result<()> {
        if let Some(runtime) = self.sessions.lock().await.remove(session_id) {
            runtime.rpc.kill().await?;
        }
        Ok(())
    }

    /// Close a session and release its resident process.
    pub async fn close_session(&self, session_id: &str) -> Result<()> {
        self.abort(session_id).await
    }

    fn get_agent(&self, agent_id: &str) -> Result<&AgentConfig> {
        self.cfg
            .agents
            .get(agent_id)
            .with_context(|| format!("Agent '{agent_id}' is not registered in configuration"))
    }

    async fn remember(&self, id: &str, runtime: Arc<SessionRuntime>) {
        let mut sessions = self.sessions.lock().await;
        if sessions.len() >= MAX_RESIDENT_SESSIONS
            && let Some(evict_key) = sessions
                .iter()
                .find(|(_, r)| !*r.active.lock().unwrap())
                .map(|(k, _)| k.clone())
        {
            sessions.remove(&evict_key);
        }
        sessions.insert(id.to_string(), runtime);
    }

    async fn resolve_runtime(&self, session_id: &str) -> Result<Arc<SessionRuntime>> {
        if let Some(cached) = self.sessions.lock().await.get(session_id).cloned() {
            if cached.rpc.alive().await {
                return Ok(cached);
            }
            self.sessions.lock().await.remove(session_id);
        }

        let (agent_id, raw_id) = decode_session_id(session_id)?;
        let agent_cfg = self.get_agent(&agent_id)?;
        ensure!(
            agent_cfg.protocol == AgentProtocol::Acp,
            "Agent '{agent_id}' is not an ACP agent"
        );
        let cwd = self.cfg.default_workspace()?;
        let (rpc, init) = self.launch_acp(&agent_id, agent_cfg, &cwd).await?;
        ensure!(
            init["agentCapabilities"]["loadSession"] == true,
            "Agent '{agent_id}' does not support resuming sessions (loadSession=false); create a new session"
        );
        rpc.request(
            "session/load",
            json!({
                "sessionId": raw_id,
                "cwd": cwd,
                "mcpServers": [],
            }),
            CONTROL_TIMEOUT,
        )
        .await
        .with_context(|| format!("Agent '{agent_id}' failed to resume session '{raw_id}'"))?;

        let runtime = Arc::new(SessionRuntime {
            rpc,
            agent_id,
            raw_session_id: raw_id,
            auto_approve: agent_cfg.auto_approve_permissions,
            active: Mutex::new(false),
        });
        self.remember(session_id, runtime.clone()).await;
        Ok(runtime)
    }

    async fn launch_acp(
        &self,
        agent_id: &str,
        agent_cfg: &AgentConfig,
        cwd: &PathBuf,
    ) -> Result<(Arc<Rpc>, Value)> {
        let bin = if agent_cfg.bin.starts_with('~') {
            expand_path(&agent_cfg.bin)
        } else {
            PathBuf::from(&agent_cfg.bin)
        };
        let mut command = Command::new(bin);
        command.current_dir(cwd).args(&agent_cfg.args);

        for key in &agent_cfg.remove_env {
            command.env_remove(key);
        }
        for (k, v) in &agent_cfg.env {
            command.env(k, v);
        }

        let rpc = Rpc::spawn(&mut command).with_context(|| {
            format!(
                "failed to launch ACP Agent '{agent_id}' ({})",
                agent_cfg.bin
            )
        })?;

        let init_timeout = Duration::from_secs(agent_cfg.init_timeout_secs);
        let init = rpc
            .request(
                "initialize",
                json!({
                    "protocolVersion": 1,
                    "clientInfo": {
                        "name": "cli-hub",
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                    "clientCapabilities": {
                        "fs": { "readTextFile": false, "writeTextFile": false },
                        "terminal": false,
                    }
                }),
                init_timeout,
            )
            .await
            .with_context(|| {
                format!(
                    "Agent '{agent_id}' ACP initialize handshake failed (timeout {}s)",
                    init_timeout.as_secs()
                )
            })?;

        ensure!(
            init["protocolVersion"] == 1,
            "Agent '{agent_id}' returned unsupported ACP protocolVersion: {}",
            init["protocolVersion"]
        );

        if let Some(auth_method) = &agent_cfg.auth_method {
            rpc.request(
                "authenticate",
                json!({ "methodId": auth_method }),
                CONTROL_TIMEOUT,
            )
            .await
            .with_context(|| {
                format!("Agent '{agent_id}' ACP authentication failed for method '{auth_method}'")
            })?;
        }

        Ok((rpc, init))
    }
}

async fn run_acp_prompt(
    runtime: &SessionRuntime,
    text: &str,
    images: &[ImageAttachment],
    mut progress: Option<&mut ProgressObserver<'_>>,
) -> Result<String> {
    let mut events = runtime.rpc.subscribe();
    let mut output = String::new();

    let mut blocks = vec![json!({ "type": "text", "text": text })];
    for img in images {
        blocks.push(json!({
            "type": "image",
            "mimeType": img.mime_type,
            "data": img.base64_data,
        }));
    }

    let response = runtime.rpc.request(
        "session/prompt",
        json!({
            "sessionId": runtime.raw_session_id,
            "prompt": blocks,
        }),
        Duration::from_secs(24 * 3600),
    );
    tokio::pin!(response);

    let result = loop {
        tokio::select! {
            biased;
            event = events.recv() => {
                let before = output.len();
                let event = event.context("Agent event stream closed")?;
                consume_acp_event(runtime, event, &mut output).await?;
                if output.len() != before
                    && let Some(observer) = progress.as_deref_mut()
                {
                    observer(&output);
                }
            }
            res = &mut response => break res?,
        }
    };

    // Drain any buffered notifications emitted right before the final RPC response.
    while let Ok(event) = events.try_recv() {
        consume_acp_event(runtime, event, &mut output).await?;
    }

    ensure!(
        result["stopReason"] == "end_turn",
        "Agent '{}' did not finish normally: stopReason={}",
        runtime.agent_id,
        result["stopReason"]
    );
    ensure!(
        !output.trim().is_empty(),
        "Agent '{}' returned an empty text response",
        runtime.agent_id
    );
    Ok(output.trim().to_owned())
}

async fn consume_acp_event(
    runtime: &SessionRuntime,
    event: Value,
    output: &mut String,
) -> Result<()> {
    ensure!(
        event["method"] != DISCONNECTED_METHOD,
        "Agent '{}' disconnected unexpectedly",
        runtime.agent_id
    );

    // Server-to-client JSON-RPC request (e.g. session/request_permission).
    if event.get("id").is_some() {
        let p = &event["params"];
        if p["sessionId"] != runtime.raw_session_id {
            return runtime.rpc.unsupported(event["id"].clone()).await;
        }
        if event["method"] == "session/request_permission" {
            let reply = if runtime.auto_approve {
                let option = p["options"]
                    .as_array()
                    .and_then(|arr| arr.iter().find(|o| o["kind"] == "allow_once"))
                    .and_then(|o| o["optionId"].as_str());
                match option {
                    Some(opt_id) => {
                        json!({ "outcome": { "outcome": "selected", "optionId": opt_id } })
                    }
                    None => json!({ "outcome": { "outcome": "cancelled" } }),
                }
            } else {
                json!({ "outcome": { "outcome": "cancelled" } })
            };
            return runtime.rpc.reply(event["id"].clone(), reply).await;
        }
        return runtime.rpc.unsupported(event["id"].clone()).await;
    }

    let params = &event["params"];
    if params["sessionId"] == runtime.raw_session_id
        && event["method"] == "session/update"
        && params["update"]["sessionUpdate"] == "agent_message_chunk"
        && params["update"]["content"]["type"] == "text"
    {
        let chunk = params["update"]["content"]["text"].as_str().unwrap_or("");
        ensure!(
            output.len() + chunk.len() <= MAX_TEXT,
            "Agent output exceeded max size"
        );
        output.push_str(chunk);
    }

    Ok(())
}

fn encode_session_id(agent_id: &str, raw_id: &str) -> String {
    format!(
        "hub_{}_{}",
        URL_SAFE_NO_PAD.encode(agent_id),
        URL_SAFE_NO_PAD.encode(raw_id)
    )
}

fn decode_session_id(session_id: &str) -> Result<(String, String)> {
    let rest = session_id
        .strip_prefix("hub_")
        .context("invalid cli-hub session ID format")?;
    let (enc_agent, enc_raw) = rest
        .split_once('_')
        .context("invalid cli-hub session ID format")?;
    let agent_id = String::from_utf8(URL_SAFE_NO_PAD.decode(enc_agent)?)?;
    let raw_id = String::from_utf8(URL_SAFE_NO_PAD.decode(enc_raw)?)?;
    ensure!(
        !agent_id.is_empty() && !raw_id.is_empty(),
        "invalid cli-hub session ID"
    );
    Ok((agent_id, raw_id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn session_id_roundtrip() {
        let id = encode_session_id("antigravity", "sess-123_abc");
        let (agent, raw) = decode_session_id(&id).unwrap();
        assert_eq!(agent, "antigravity");
        assert_eq!(raw, "sess-123_abc");
    }

    #[tokio::test]
    async fn acp_lifecycle_prompt_streaming_and_permission_approval() {
        let tmp = TempDir::new().unwrap();
        let mock_agent = tmp.path().join("mock-acp.py");
        std::fs::write(
            &mock_agent,
            r#"#!/usr/bin/env python3
import json, sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params", {})

    if method == "initialize":
        resp = {"jsonrpc": "2.0", "id": mid, "result": {"protocolVersion": 1, "agentCapabilities": {"loadSession": True}}}
        print(json.dumps(resp), flush=True)
    elif method == "session/new":
        resp = {"jsonrpc": "2.0", "id": mid, "result": {"sessionId": "mock-sess-1"}}
        print(json.dumps(resp), flush=True)
    elif method == "session/prompt":
        sid = params["sessionId"]
        # Ask for permission first
        perm_req = {
            "jsonrpc": "2.0",
            "id": 99,
            "method": "session/request_permission",
            "params": {
                "sessionId": sid,
                "options": [{"optionId": "allow-1", "kind": "allow_once"}]
            }
        }
        print(json.dumps(perm_req), flush=True)
        perm_reply = json.loads(sys.stdin.readline())
        assert perm_reply["result"]["outcome"]["optionId"] == "allow-1"

        # Stream two chunks
        for chunk in ["Hello ", "from mock ACP!"]:
            upd = {
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": chunk}
                    }
                }
            }
            print(json.dumps(upd), flush=True)
        resp = {"jsonrpc": "2.0", "id": mid, "result": {"stopReason": "end_turn"}}
        print(json.dumps(resp), flush=True)
"#,
        )
        .unwrap();

        let toml = format!(
            r#"
[hub]
default_workspace = "{ws}"

[agents.mock]
name = "Mock ACP Agent"
protocol = "acp"
bin = "python3"
args = ["{script}"]
auto_approve_permissions = true
"#,
            ws = tmp.path().display(),
            script = mock_agent.display(),
        );

        let hub = AgentHub::new(Arc::new(HubConfig::from_toml_str(&toml).unwrap()));
        let sid = hub
            .create_session("mock", SessionOptions::default())
            .await
            .unwrap();

        let mut snapshots = Vec::new();
        let mut observer = |text: &str| {
            snapshots.push(text.to_string());
        };
        let answer = hub
            .prompt_with_progress(&sid, PromptRequest::text("hi"), Some(&mut observer))
            .await
            .unwrap();

        assert_eq!(answer, "Hello from mock ACP!");
        assert!(!snapshots.is_empty());
        hub.close_session(&sid).await.unwrap();
    }
}
