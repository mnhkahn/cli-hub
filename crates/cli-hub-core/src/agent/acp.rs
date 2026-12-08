//! Built-in ACP (Agent Client Protocol) stdio JSON-RPC backend.

use crate::{
    agent::{
        backend::{
            AgentBackend, BoxFuture, InteractionHandler, ModelInfo, PermissionDecision,
            PermissionRequest, ProgressObserver, PromptRequest, SessionCreated, SessionOptions,
        },
        rpc::{DISCONNECTED_METHOD, Rpc},
    },
    config::{AgentConfig, expand_path},
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{process::Command, sync::Mutex as AsyncMutex};

const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_TEXT: usize = 2 * 1024 * 1024;
const MAX_RESIDENT_SESSIONS: usize = 8;

struct AcpRuntime {
    rpc: Arc<Rpc>,
    agent_id: String,
    raw_session_id: String,
    /// Present when the ACP agent uses standard `configOptions` (e.g. `id = "provider-model"`).
    /// When `Some(id)`, model switches use `session/set_config_option`; otherwise `session/set_model`.
    model_config_id: Option<String>,
    available_models: Vec<ModelInfo>,
    active: Mutex<bool>,
}

/// Built-in backend for ACP stdio Agents (Antigravity, Kilo, Cline, etc.).
#[derive(Default)]
pub struct AcpBackend {
    sessions: AsyncMutex<HashMap<String, Arc<AcpRuntime>>>,
}

impl AcpBackend {
    pub fn new() -> Self {
        Self::default()
    }

    async fn remember(&self, key: &str, runtime: Arc<AcpRuntime>) {
        let mut sessions = self.sessions.lock().await;
        if sessions.len() >= MAX_RESIDENT_SESSIONS
            && let Some(evict_key) = sessions
                .iter()
                .find(|(_, r)| !*r.active.lock().unwrap())
                .map(|(k, _)| k.clone())
        {
            sessions.remove(&evict_key);
        }
        sessions.insert(key.to_string(), runtime);
    }

    async fn launch(
        &self,
        agent_id: &str,
        agent_cfg: &AgentConfig,
        cwd: &Path,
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
        for (target, host_key) in &agent_cfg.env_from {
            if let Ok(val) = std::env::var(host_key) {
                command.env(target, val);
            }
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

impl AgentBackend for AcpBackend {
    fn create_session<'a>(
        &'a self,
        preview_key: &'a str,
        agent_id: &'a str,
        agent_cfg: &'a AgentConfig,
        opts: &'a SessionOptions,
        cwd: &'a Path,
    ) -> BoxFuture<'a, Result<SessionCreated>> {
        Box::pin(async move {
            let (rpc, _init) = self.launch(agent_id, agent_cfg, cwd).await?;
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

            let (model_config_id, available_models) = parse_acp_models(&created);

            if let Some(model) = opts.model.as_deref().or(agent_cfg.default_model.as_deref()) {
                apply_acp_model(&rpc, &raw_id, model_config_id.as_deref(), model)
                    .await
                    .with_context(|| {
                        format!("Agent '{agent_id}' failed to select model '{model}'")
                    })?;
            }

            let runtime = Arc::new(AcpRuntime {
                rpc,
                agent_id: agent_id.to_string(),
                raw_session_id: raw_id.clone(),
                model_config_id,
                available_models: available_models.clone(),
                active: Mutex::new(false),
            });
            self.remember(preview_key, runtime).await;

            Ok(SessionCreated {
                raw_session_id: raw_id,
                available_models,
            })
        })
    }

    fn resume_session<'a>(
        &'a self,
        qualified_session_id: &'a str,
        agent_id: &'a str,
        agent_cfg: &'a AgentConfig,
        raw_session_id: &'a str,
        opts: &'a SessionOptions,
        cwd: &'a Path,
    ) -> BoxFuture<'a, Result<SessionCreated>> {
        Box::pin(async move {
            let (rpc, init) = self.launch(agent_id, agent_cfg, cwd).await?;
            ensure!(
                init["agentCapabilities"]["loadSession"] == true,
                "Agent '{agent_id}' does not support resuming sessions (loadSession=false); create a new session"
            );
            let loaded = rpc
                .request(
                    "session/load",
                    json!({
                        "sessionId": raw_session_id,
                        "cwd": cwd,
                        "mcpServers": opts.mcp_servers,
                    }),
                    CONTROL_TIMEOUT,
                )
                .await
                .with_context(|| {
                    format!("Agent '{agent_id}' failed to resume session '{raw_session_id}'")
                })?;

            let (model_config_id, available_models) = parse_acp_models(&loaded);

            if let Some(model) = opts.model.as_deref().or(agent_cfg.default_model.as_deref()) {
                let _ =
                    apply_acp_model(&rpc, raw_session_id, model_config_id.as_deref(), model).await;
            }

            let runtime = Arc::new(AcpRuntime {
                rpc,
                agent_id: agent_id.to_string(),
                raw_session_id: raw_session_id.to_string(),
                model_config_id,
                available_models: available_models.clone(),
                active: Mutex::new(false),
            });
            self.remember(qualified_session_id, runtime).await;

            Ok(SessionCreated {
                raw_session_id: raw_session_id.to_string(),
                available_models,
            })
        })
    }

    fn is_live<'a>(&'a self, qualified_session_id: &'a str) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let cached = self
                .sessions
                .lock()
                .await
                .get(qualified_session_id)
                .cloned();
            match cached {
                Some(rt) => rt.rpc.alive().await,
                None => false,
            }
        })
    }

    fn bind_session_id<'a>(
        &'a self,
        preview_key: &'a str,
        qualified_session_id: &'a str,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut sessions = self.sessions.lock().await;
            if let Some(rt) = sessions.remove(preview_key) {
                sessions.insert(qualified_session_id.to_string(), rt);
            }
        })
    }

    fn prompt<'a, 'b>(
        &'a self,
        qualified_session_id: &'a str,
        req: &'a PromptRequest,
        handler: Arc<dyn InteractionHandler>,
        progress: Option<&'a mut ProgressObserver<'b>>,
    ) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            let runtime = self
                .sessions
                .lock()
                .await
                .get(qualified_session_id)
                .cloned()
                .with_context(|| format!("ACP session '{qualified_session_id}' is not active"))?;

            {
                let mut active = runtime.active.lock().unwrap();
                ensure!(
                    !*active,
                    "session '{qualified_session_id}' already has an active prompt running"
                );
                *active = true;
            }

            let res = tokio::time::timeout(
                req.timeout,
                run_acp_prompt(&runtime, qualified_session_id, req, handler, progress),
            )
            .await;

            *runtime.active.lock().unwrap() = false;

            match res {
                Ok(inner) => inner,
                Err(_) => {
                    let _ = runtime.rpc.kill().await;
                    self.sessions.lock().await.remove(qualified_session_id);
                    bail!(
                        "Agent prompt timed out after {}s; process stopped",
                        req.timeout.as_secs()
                    );
                }
            }
        })
    }

    fn set_model<'a>(
        &'a self,
        qualified_session_id: &'a str,
        model_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let runtime = self
                .sessions
                .lock()
                .await
                .get(qualified_session_id)
                .cloned()
                .with_context(|| format!("ACP session '{qualified_session_id}' is not active"))?;
            apply_acp_model(
                &runtime.rpc,
                &runtime.raw_session_id,
                runtime.model_config_id.as_deref(),
                model_id,
            )
            .await
        })
    }

    fn models<'a>(
        &'a self,
        qualified_session_id: &'a str,
    ) -> BoxFuture<'a, Result<Vec<ModelInfo>>> {
        Box::pin(async move {
            let runtime = self
                .sessions
                .lock()
                .await
                .get(qualified_session_id)
                .cloned()
                .with_context(|| format!("ACP session '{qualified_session_id}' is not active"))?;
            Ok(runtime.available_models.clone())
        })
    }

    fn abort<'a>(&'a self, qualified_session_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if let Some(runtime) = self.sessions.lock().await.remove(qualified_session_id) {
                runtime.rpc.kill().await?;
            }
            Ok(())
        })
    }
}

/// Switch model using standard ACP `session/set_config_option` when `model_config_id` is known,
/// otherwise fall back to the `session/set_model` extension.
async fn apply_acp_model(
    rpc: &Rpc,
    raw_session_id: &str,
    model_config_id: Option<&str>,
    model_id: &str,
) -> Result<()> {
    if let Some(config_id) = model_config_id {
        rpc.request(
            "session/set_config_option",
            json!({
                "sessionId": raw_session_id,
                "configId": config_id,
                "value": model_id,
            }),
            CONTROL_TIMEOUT,
        )
        .await?;
    } else {
        rpc.request(
            "session/set_model",
            json!({
                "sessionId": raw_session_id,
                "modelId": model_id,
            }),
            CONTROL_TIMEOUT,
        )
        .await?;
    }
    Ok(())
}

/// Parse available models from either standard ACP `configOptions` (preferred) or
/// the `models.availableModels` extension.
fn parse_acp_models(payload: &Value) -> (Option<String>, Vec<ModelInfo>) {
    if let Some(options) = payload["configOptions"].as_array()
        && let Some(model_cfg) = options.iter().find(|opt| {
            opt["category"].as_str() == Some("model")
                || opt["id"]
                    .as_str()
                    .is_some_and(|id| id.to_ascii_lowercase().contains("model"))
        })
        && let Some(config_id) = model_cfg["id"].as_str()
    {
        let models = model_cfg["options"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| {
                        let id = item["value"]
                            .as_str()
                            .or_else(|| item["id"].as_str())?
                            .to_owned();
                        let name = item["name"].as_str().unwrap_or(&id).to_owned();
                        Some(ModelInfo {
                            id,
                            name,
                            raw: item.clone(),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        return (Some(config_id.to_owned()), models);
    }

    let models = payload["models"]["availableModels"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|m| {
                    let id = m["modelId"].as_str()?.to_owned();
                    let name = m["name"].as_str().unwrap_or(&id).to_owned();
                    Some(ModelInfo {
                        id,
                        name,
                        raw: m.clone(),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    (None, models)
}

async fn run_acp_prompt(
    runtime: &AcpRuntime,
    qualified_session_id: &str,
    req: &PromptRequest,
    handler: Arc<dyn InteractionHandler>,
    mut progress: Option<&mut ProgressObserver<'_>>,
) -> Result<String> {
    let mut events = runtime.rpc.subscribe();
    let mut output = String::new();

    let mut blocks = vec![json!({ "type": "text", "text": req.text })];
    for img in &req.images {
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
        req.timeout,
    );
    tokio::pin!(response);

    let result = loop {
        tokio::select! {
            biased;
            event = events.recv() => {
                let before = output.len();
                let event = event.context("Agent event stream closed")?;
                consume_acp_event(runtime, qualified_session_id, event, &handler, &mut output).await?;
                if output.len() != before
                    && let Some(observer) = progress.as_deref_mut()
                {
                    observer(&output);
                }
            }
            res = &mut response => break res?,
        }
    };

    while let Ok(event) = events.try_recv() {
        consume_acp_event(runtime, qualified_session_id, event, &handler, &mut output).await?;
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
    runtime: &AcpRuntime,
    qualified_session_id: &str,
    event: Value,
    handler: &Arc<dyn InteractionHandler>,
    output: &mut String,
) -> Result<()> {
    ensure!(
        event["method"] != DISCONNECTED_METHOD,
        "Agent '{}' disconnected unexpectedly",
        runtime.agent_id
    );

    if event.get("id").is_some() {
        let p = &event["params"];
        if p["sessionId"] != runtime.raw_session_id {
            return runtime.rpc.unsupported(event["id"].clone()).await;
        }
        if event["method"] == "session/request_permission" {
            let options = p["options"].as_array().cloned().unwrap_or_default();
            let decision = handler
                .on_permission(PermissionRequest {
                    session_id: qualified_session_id.to_string(),
                    options,
                    raw: event.clone(),
                })
                .await;
            let reply = match decision {
                PermissionDecision::SelectOption(opt_id) => {
                    json!({ "outcome": { "outcome": "selected", "optionId": opt_id } })
                }
                PermissionDecision::Cancel => json!({ "outcome": { "outcome": "cancelled" } }),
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

#[cfg(test)]
mod tests {
    use crate::{
        agent::{AgentHub, PromptRequest, SessionOptions},
        config::HubConfig,
    };
    use std::sync::Arc;
    use tempfile::TempDir;

    #[tokio::test]
    async fn standard_acp_config_options_and_set_config_option_work() {
        let tmp = TempDir::new().unwrap();
        let mock_traex = tmp.path().join("mock-traex-acp.py");
        std::fs::write(
            &mock_traex,
            r#"#!/usr/bin/env python3
import json, sys

model = "a"
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params", {})

    if method == "initialize":
        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": {"protocolVersion": 1, "agentCapabilities": {"loadSession": True}}}), flush=True)
    elif method == "session/new":
        print(json.dumps({
            "jsonrpc": "2.0", "id": mid,
            "result": {
                "sessionId": "traex-s1",
                "configOptions": [{
                    "id": "provider-model",
                    "category": "model",
                    "currentValue": model,
                    "options": [
                        {"value": "a", "name": "Model A"},
                        {"value": "b", "name": "Model B"}
                    ]
                }]
            }
        }), flush=True)
    elif method == "session/set_config_option":
        assert params["configId"] == "provider-model"
        model = params["value"]
        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": {}}), flush=True)
    elif method == "session/set_model":
        print(json.dumps({"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": "Method not found"}}), flush=True)
    elif method == "session/prompt":
        sid = params["sessionId"]
        print(json.dumps({
            "jsonrpc": "2.0", "method": "session/update",
            "params": {"sessionId": sid, "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"selected={model}"}}}
        }), flush=True)
        print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": {"stopReason": "end_turn"}}), flush=True)
"#,
        )
        .unwrap();

        let toml = format!(
            r#"
[hub]
state_dir = "{state}"
default_workspace = "{ws}"

[agents.traex]
name = "Mock Traex ACP"
protocol = "acp"
bin = "python3"
args = ["{script}"]
default_model = "b"
"#,
            state = tmp.path().join("state").display(),
            ws = tmp.path().display(),
            script = mock_traex.display(),
        );

        let hub = AgentHub::new(Arc::new(HubConfig::from_toml_str(&toml).unwrap()));
        let sid = hub
            .create_session("traex", SessionOptions::default())
            .await
            .unwrap();
        let models = hub.models(&sid).await.unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].id, "a");
        assert_eq!(models[1].id, "b");

        let out = hub
            .prompt_with_progress(&sid, PromptRequest::text("ping"), None)
            .await
            .unwrap();
        assert_eq!(out, "selected=b");

        hub.set_model(&sid, "a").await.unwrap();
        let out2 = hub
            .prompt_with_progress(&sid, PromptRequest::text("ping"), None)
            .await
            .unwrap();
        assert_eq!(out2, "selected=a");

        hub.close_session(&sid).await.unwrap();
    }
}
