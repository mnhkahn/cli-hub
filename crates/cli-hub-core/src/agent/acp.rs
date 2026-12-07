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

            let available_models = parse_acp_models(&created);

            if let Some(model) = opts.model.as_deref().or(agent_cfg.default_model.as_deref()) {
                rpc.request(
                    "session/set_model",
                    json!({ "sessionId": raw_id, "modelId": model }),
                    CONTROL_TIMEOUT,
                )
                .await
                .with_context(|| format!("Agent '{agent_id}' failed to select model '{model}'"))?;
            }

            let runtime = Arc::new(AcpRuntime {
                rpc,
                agent_id: agent_id.to_string(),
                raw_session_id: raw_id.clone(),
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

            let available_models = parse_acp_models(&loaded);

            if let Some(model) = opts.model.as_deref().or(agent_cfg.default_model.as_deref()) {
                let _ = rpc
                    .request(
                        "session/set_model",
                        json!({ "sessionId": raw_session_id, "modelId": model }),
                        CONTROL_TIMEOUT,
                    )
                    .await;
            }

            let runtime = Arc::new(AcpRuntime {
                rpc,
                agent_id: agent_id.to_string(),
                raw_session_id: raw_session_id.to_string(),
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
            runtime
                .rpc
                .request(
                    "session/set_model",
                    json!({
                        "sessionId": runtime.raw_session_id,
                        "modelId": model_id,
                    }),
                    CONTROL_TIMEOUT,
                )
                .await?;
            Ok(())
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

fn parse_acp_models(payload: &Value) -> Vec<ModelInfo> {
    payload["models"]["availableModels"]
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
        .unwrap_or_default()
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
        Duration::from_secs(24 * 3600),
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
