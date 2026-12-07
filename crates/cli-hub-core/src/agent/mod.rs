//! Config-driven Agent registry, pluggable protocol backends, session persistence, and interaction hooks.

pub mod acp;
pub mod app_server;
pub mod backend;
pub mod opencode;
pub mod rpc;

use crate::config::{AgentConfig, AgentProtocol, HubConfig, expand_path, is_executable_available};
use acp::AcpBackend;
use anyhow::{Context, Result, ensure};
use app_server::AppServerBackend;
pub use backend::{
    AgentBackend, BoxFuture, DefaultInteractionHandler, ImageAttachment, InteractionHandler,
    ModelInfo, PermissionDecision, PermissionRequest, ProgressObserver, PromptRequest,
    QuestionRequest, SessionCreated, SessionOptions,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use opencode::OpenCodeBackend;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
    path::PathBuf,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

const SESSIONS_FILE: &str = "sessions.json";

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

/// Persisted session metadata so resumed sessions keep their original `cwd`, `mcp_servers`, and `model`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedSession {
    pub agent_id: String,
    pub raw_session_id: String,
    pub cwd: PathBuf,
    #[serde(default)]
    pub mcp_servers: Vec<Value>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub available_models: Vec<ModelInfo>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SessionStore {
    sessions: BTreeMap<String, PersistedSession>,
}

/// Config-driven runtime managing registered system Agents and pluggable protocol backends.
#[derive(Clone)]
pub struct AgentHub {
    cfg: Arc<HubConfig>,
    protocol_backends: Arc<RwLock<HashMap<AgentProtocol, Arc<dyn AgentBackend>>>>,
    agent_backends: Arc<RwLock<HashMap<String, Arc<dyn AgentBackend>>>>,
    preview_seq: Arc<AtomicU64>,
}

impl AgentHub {
    pub fn new(cfg: Arc<HubConfig>) -> Self {
        let mut protocols: HashMap<AgentProtocol, Arc<dyn AgentBackend>> = HashMap::new();
        protocols.insert(AgentProtocol::Acp, Arc::new(AcpBackend::new()));
        protocols.insert(AgentProtocol::AppServer, Arc::new(AppServerBackend::new()));
        protocols.insert(AgentProtocol::Http, Arc::new(OpenCodeBackend::new()));
        Self {
            cfg,
            protocol_backends: Arc::new(RwLock::new(protocols)),
            agent_backends: Arc::new(RwLock::new(HashMap::new())),
            preview_seq: Arc::new(AtomicU64::new(1)),
        }
    }

    /// Register or override a protocol-level backend (e.g. `AgentProtocol::Http` for OpenCode V2).
    pub fn register_protocol_backend(
        &self,
        protocol: AgentProtocol,
        backend: Arc<dyn AgentBackend>,
    ) {
        self.protocol_backends
            .write()
            .unwrap()
            .insert(protocol, backend);
    }

    /// Register a custom backend for a specific Agent ID (takes precedence over protocol backend).
    pub fn register_agent_backend(
        &self,
        agent_id: impl Into<String>,
        backend: Arc<dyn AgentBackend>,
    ) {
        self.agent_backends
            .write()
            .unwrap()
            .insert(agent_id.into(), backend);
    }

    /// List all registered Agents with binary/endpoint/backend availability status.
    pub fn list(&self) -> Vec<AgentSummary> {
        self.cfg
            .agents
            .iter()
            .map(|(id, a)| {
                let has_custom = self.agent_backends.read().unwrap().contains_key(id);
                let available = if has_custom {
                    true
                } else {
                    match a.protocol {
                        AgentProtocol::Http => a.endpoint.as_deref().is_some_and(|e| !e.is_empty()),
                        AgentProtocol::Acp | AgentProtocol::AppServer => {
                            is_executable_available(&a.bin)
                        }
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

    /// Create a new session on a registered Agent and persist its metadata for future resume.
    pub async fn create_session(&self, agent_id: &str, opts: SessionOptions) -> Result<String> {
        let agent_cfg = self.get_agent(agent_id)?;
        let backend = self.resolve_backend(agent_id, agent_cfg.protocol)?;
        let cwd = match &opts.cwd {
            Some(p) => p.clone(),
            None => self.cfg.default_workspace()?,
        };
        let preview_key = format!(
            "__pending_{}",
            self.preview_seq.fetch_add(1, Ordering::Relaxed)
        );
        let created = backend
            .create_session(&preview_key, agent_id, agent_cfg, &opts, &cwd)
            .await?;

        let qualified = encode_session_id(agent_id, &created.raw_session_id);
        backend.bind_session_id(&preview_key, &qualified).await;

        let effective_model = opts
            .model
            .clone()
            .or_else(|| agent_cfg.default_model.clone());
        self.save_session_record(
            &qualified,
            PersistedSession {
                agent_id: agent_id.to_string(),
                raw_session_id: created.raw_session_id,
                cwd,
                mcp_servers: opts.mcp_servers,
                model: effective_model,
                available_models: created.available_models,
            },
        )?;

        Ok(qualified)
    }

    /// Return available models for a session (from live backend or persisted metadata).
    pub async fn models(&self, session_id: &str) -> Result<Vec<ModelInfo>> {
        let (agent_id, _) = decode_session_id(session_id)?;
        let agent_cfg = self.get_agent(&agent_id)?;
        let backend = self.resolve_backend(&agent_id, agent_cfg.protocol)?;
        if backend.is_live(session_id).await {
            let live = backend.models(session_id).await?;
            if !live.is_empty() {
                return Ok(live);
            }
        }
        Ok(self
            .load_session_record(session_id)?
            .map(|r| r.available_models)
            .unwrap_or_default())
    }

    /// Switch the active model on an existing session and persist the preference.
    pub async fn set_model(&self, session_id: &str, model_id: &str) -> Result<()> {
        let (agent_id, backend) = self.ensure_live_session(session_id).await?;
        let _ = agent_id;
        backend.set_model(session_id, model_id).await?;
        if let Some(mut rec) = self.load_session_record(session_id)? {
            rec.model = Some(model_id.to_string());
            self.save_session_record(session_id, rec)?;
        }
        Ok(())
    }

    /// Send a plain text prompt to an existing session and return the final text response.
    pub async fn prompt(&self, session_id: &str, text: &str) -> Result<String> {
        self.prompt_with_progress(session_id, PromptRequest::text(text), None)
            .await
    }

    /// Send a prompt with optional progress callback (uses the agent's default permission policy).
    pub async fn prompt_with_progress(
        &self,
        session_id: &str,
        req: PromptRequest,
        progress: Option<&mut ProgressObserver<'_>>,
    ) -> Result<String> {
        let (agent_id, _) = decode_session_id(session_id)?;
        let agent_cfg = self.get_agent(&agent_id)?;
        let handler: Arc<dyn InteractionHandler> = Arc::new(DefaultInteractionHandler {
            auto_approve: agent_cfg.auto_approve_permissions,
        });
        self.prompt_with_handler(session_id, req, handler, progress)
            .await
    }

    /// Send a prompt with a custom [`InteractionHandler`] (e.g. for Feishu permission/form cards)
    /// and optional progress callback.
    pub async fn prompt_with_handler(
        &self,
        session_id: &str,
        req: PromptRequest,
        handler: Arc<dyn InteractionHandler>,
        progress: Option<&mut ProgressObserver<'_>>,
    ) -> Result<String> {
        let (_, backend) = self.ensure_live_session(session_id).await?;
        backend.prompt(session_id, &req, handler, progress).await
    }

    /// Abort an in-flight prompt and terminate its underlying Agent process group.
    pub async fn abort(&self, session_id: &str) -> Result<()> {
        let (agent_id, _) = decode_session_id(session_id)?;
        let agent_cfg = self.get_agent(&agent_id)?;
        let backend = self.resolve_backend(&agent_id, agent_cfg.protocol)?;
        backend.abort(session_id).await
    }

    /// Close a session, terminate its resident process, and remove its persisted metadata.
    pub async fn close_session(&self, session_id: &str) -> Result<()> {
        self.abort(session_id).await?;
        self.remove_session_record(session_id)?;
        Ok(())
    }

    /// Verify that a session is live or can be resumed on its configured Agent backend.
    pub async fn ensure_session(&self, session_id: &str) -> Result<()> {
        self.ensure_live_session(session_id).await?;
        Ok(())
    }

    /// Inspect persisted metadata for a session, if present.
    pub fn session_metadata(&self, session_id: &str) -> Result<Option<PersistedSession>> {
        self.load_session_record(session_id)
    }

    async fn ensure_live_session(
        &self,
        session_id: &str,
    ) -> Result<(String, Arc<dyn AgentBackend>)> {
        let (agent_id, raw_id) = decode_session_id(session_id)?;
        let agent_cfg = self.get_agent(&agent_id)?;
        let backend = self.resolve_backend(&agent_id, agent_cfg.protocol)?;

        if !backend.is_live(session_id).await {
            let persisted = self.load_session_record(session_id)?;
            let (cwd, opts) = match persisted {
                Some(rec) => (
                    rec.cwd,
                    SessionOptions {
                        cwd: None,
                        model: rec.model,
                        mcp_servers: rec.mcp_servers,
                    },
                ),
                None => (self.cfg.default_workspace()?, SessionOptions::default()),
            };
            let resumed = backend
                .resume_session(session_id, &agent_id, agent_cfg, &raw_id, &opts, &cwd)
                .await?;

            if !resumed.available_models.is_empty()
                && let Some(mut rec) = self.load_session_record(session_id)?
            {
                rec.available_models = resumed.available_models;
                self.save_session_record(session_id, rec)?;
            }
        }

        Ok((agent_id, backend))
    }

    fn get_agent(&self, agent_id: &str) -> Result<&AgentConfig> {
        self.cfg
            .agents
            .get(agent_id)
            .with_context(|| format!("Agent '{agent_id}' is not registered in configuration"))
    }

    fn resolve_backend(
        &self,
        agent_id: &str,
        protocol: AgentProtocol,
    ) -> Result<Arc<dyn AgentBackend>> {
        if let Some(b) = self.agent_backends.read().unwrap().get(agent_id).cloned() {
            return Ok(b);
        }
        self.protocol_backends
            .read()
            .unwrap()
            .get(&protocol)
            .cloned()
            .with_context(|| {
                format!(
                    "no AgentBackend registered for agent '{agent_id}' (protocol {protocol:?}); \
                     register one via `hub.agents().register_protocol_backend(...)` or `register_agent_backend(...)`"
                )
            })
    }

    fn sessions_file(&self) -> PathBuf {
        self.cfg.state_dir().join(SESSIONS_FILE)
    }

    fn load_store(&self) -> Result<SessionStore> {
        let path = self.sessions_file();
        if !path.is_file() {
            return Ok(SessionStore::default());
        }
        let raw = std::fs::read_to_string(&path)?;
        Ok(serde_json::from_str(&raw).unwrap_or_default())
    }

    fn save_store(&self, store: &SessionStore) -> Result<()> {
        std::fs::create_dir_all(self.cfg.state_dir())?;
        let data = serde_json::to_vec_pretty(store)?;
        std::fs::write(self.sessions_file(), data)?;
        Ok(())
    }

    fn load_session_record(&self, session_id: &str) -> Result<Option<PersistedSession>> {
        Ok(self.load_store()?.sessions.get(session_id).cloned())
    }

    fn save_session_record(&self, session_id: &str, record: PersistedSession) -> Result<()> {
        let mut store = self.load_store()?;
        store.sessions.insert(session_id.to_string(), record);
        self.save_store(&store)
    }

    fn remove_session_record(&self, session_id: &str) -> Result<()> {
        let mut store = self.load_store()?;
        if store.sessions.remove(session_id).is_some() {
            self.save_store(&store)?;
        }
        Ok(())
    }
}

pub fn encode_session_id(agent_id: &str, raw_id: &str) -> String {
    format!(
        "hub_{}_{}",
        URL_SAFE_NO_PAD.encode(agent_id),
        URL_SAFE_NO_PAD.encode(raw_id)
    )
}

pub fn decode_session_id(session_id: &str) -> Result<(String, String)> {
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
    use serde_json::json;
    use tempfile::TempDir;

    #[test]
    fn session_id_roundtrip() {
        let id = encode_session_id("antigravity", "sess-123_abc");
        let (agent, raw) = decode_session_id(&id).unwrap();
        assert_eq!(agent, "antigravity");
        assert_eq!(raw, "sess-123_abc");
    }

    struct MockQuestionHandler;
    impl InteractionHandler for MockQuestionHandler {
        fn on_permission(&self, req: PermissionRequest) -> BoxFuture<'_, PermissionDecision> {
            Box::pin(async move {
                let opt = req.options[0]["optionId"].as_str().unwrap().to_string();
                PermissionDecision::SelectOption(opt)
            })
        }

        fn on_question(&self, _req: QuestionRequest) -> BoxFuture<'_, Option<Value>> {
            Box::pin(async { Some(json!({ "answers": { "confirm": { "answers": ["yes"] } } })) })
        }
    }

    #[tokio::test]
    async fn acp_models_set_model_resume_preserves_mcp_and_custom_handler() {
        let tmp = TempDir::new().unwrap();
        let mock_agent = tmp.path().join("mock-acp.py");
        std::fs::write(
            &mock_agent,
            r#"#!/usr/bin/env python3
import json, sys

state = {"model": "free-v1", "mcp_count": 0}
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
        state["mcp_count"] = len(params.get("mcpServers", []))
        resp = {
            "jsonrpc": "2.0", "id": mid,
            "result": {
                "sessionId": "mock-sess-1",
                "models": {"availableModels": [{"modelId": "free-v1", "name": "Free V1"}, {"modelId": "free-v2", "name": "Free V2"}]}
            }
        }
        print(json.dumps(resp), flush=True)
    elif method == "session/load":
        state["mcp_count"] = len(params.get("mcpServers", []))
        resp = {
            "jsonrpc": "2.0", "id": mid,
            "result": {
                "models": {"availableModels": [{"modelId": "free-v1", "name": "Free V1"}, {"modelId": "free-v2", "name": "Free V2"}]}
            }
        }
        print(json.dumps(resp), flush=True)
    elif method == "session/set_model":
        state["model"] = params["modelId"]
        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": {}}), flush=True)
    elif method == "session/prompt":
        sid = params["sessionId"]
        perm_req = {
            "jsonrpc": "2.0", "id": 99, "method": "session/request_permission",
            "params": {"sessionId": sid, "options": [{"optionId": "allow-1", "kind": "allow_once"}]}
        }
        print(json.dumps(perm_req), flush=True)
        perm_reply = json.loads(sys.stdin.readline())
        assert perm_reply["result"]["outcome"]["optionId"] == "allow-1"

        text = f"model={state['model']} mcp={state['mcp_count']}"
        upd = {
            "jsonrpc": "2.0", "method": "session/update",
            "params": {"sessionId": sid, "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text}}}
        }
        print(json.dumps(upd), flush=True)
        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": {"stopReason": "end_turn"}}), flush=True)
"#,
        )
        .unwrap();

        let state_dir = tmp.path().join("state");
        let toml = format!(
            r#"
[hub]
state_dir = "{state}"
default_workspace = "{ws}"

[agents.mock]
name = "Mock ACP Agent"
protocol = "acp"
bin = "python3"
args = ["{script}"]
"#,
            state = state_dir.display(),
            ws = tmp.path().display(),
            script = mock_agent.display(),
        );

        let cfg = Arc::new(HubConfig::from_toml_str(&toml).unwrap());
        let hub = AgentHub::new(cfg.clone());
        let sid = hub
            .create_session(
                "mock",
                SessionOptions {
                    cwd: Some(tmp.path().to_path_buf()),
                    model: None,
                    mcp_servers: vec![
                        json!({"name": "homework", "command": "hw", "args": [], "env": []}),
                    ],
                },
            )
            .await
            .unwrap();

        let models = hub.models(&sid).await.unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[1].id, "free-v2");

        hub.set_model(&sid, "free-v2").await.unwrap();

        // Simulate a process restart by creating a brand new AgentHub sharing the same state_dir.
        hub.abort(&sid).await.unwrap();
        let hub2 = AgentHub::new(cfg);
        let reply = hub2
            .prompt_with_handler(
                &sid,
                PromptRequest::text("hi"),
                Arc::new(MockQuestionHandler),
                None,
            )
            .await
            .unwrap();

        assert_eq!(reply, "model=free-v2 mcp=1");
        hub2.close_session(&sid).await.unwrap();
    }

    #[tokio::test]
    async fn app_server_backend_handles_turn_and_user_question_hook() {
        let tmp = TempDir::new().unwrap();
        let mock_trae = tmp.path().join("mock-trae.py");
        std::fs::write(
            &mock_trae,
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
        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": {"ok": True}}), flush=True)
    elif method == "initialized":
        continue
    elif method == "thread/start":
        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": {"thread": {"id": "th-1"}}}), flush=True)
    elif method == "turn/start":
        tid = params["threadId"]
        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": {"turn": {"id": "turn-1"}}}), flush=True)
        # Ask user a structured question
        q_req = {
            "jsonrpc": "2.0", "id": 50, "method": "item/tool/requestUserInput",
            "params": {"threadId": tid, "turnId": "turn-1", "questions": [{"id": "confirm"}]}
        }
        print(json.dumps(q_req), flush=True)
        q_ans = json.loads(sys.stdin.readline())
        ans_val = q_ans["result"]["answers"]["confirm"]["answers"][0]
        print(json.dumps({
            "jsonrpc": "2.0", "method": "item/agentMessage/delta",
            "params": {"threadId": tid, "turnId": "turn-1", "itemId": "i1", "delta": f"confirmed={ans_val}"}
        }), flush=True)
        print(json.dumps({
            "jsonrpc": "2.0", "method": "turn/completed",
            "params": {"threadId": tid, "turn": {"id": "turn-1", "status": "completed"}}
        }), flush=True)
"#,
        )
        .unwrap();

        let state_dir = tmp.path().join("state");
        let toml = format!(
            r#"
[hub]
state_dir = "{state}"
default_workspace = "{ws}"

[agents.trae]
name = "Mock TRAE"
protocol = "app-server"
bin = "python3"
args = ["{script}"]
"#,
            state = state_dir.display(),
            ws = tmp.path().display(),
            script = mock_trae.display(),
        );

        let hub = AgentHub::new(Arc::new(HubConfig::from_toml_str(&toml).unwrap()));
        let sid = hub
            .create_session("trae", SessionOptions::default())
            .await
            .unwrap();
        let reply = hub
            .prompt_with_handler(
                &sid,
                PromptRequest::text("do it"),
                Arc::new(MockQuestionHandler),
                None,
            )
            .await
            .unwrap();
        assert_eq!(reply, "confirmed=yes");
        hub.close_session(&sid).await.unwrap();
    }
}
