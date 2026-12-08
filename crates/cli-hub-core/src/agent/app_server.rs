//! Built-in `app-server` stdio JSON-RPC backend (compatible with TRAE CLI 2.0 `app-server`).

use crate::{
    agent::{
        backend::{
            AgentBackend, BoxFuture, InteractionHandler, ModelInfo, PermissionDecision,
            PermissionRequest, ProgressObserver, PromptRequest, QuestionRequest, SessionCreated,
            SessionOptions,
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

struct AppServerRuntime {
    rpc: Arc<Rpc>,
    agent_id: String,
    thread_id: String,
    active: Mutex<bool>,
}

/// Built-in backend for `app-server --listen stdio://` Agents (e.g. TRAE CLI 2.0).
#[derive(Default)]
pub struct AppServerBackend {
    sessions: AsyncMutex<HashMap<String, Arc<AppServerRuntime>>>,
}

impl AppServerBackend {
    pub fn new() -> Self {
        Self::default()
    }

    async fn remember(&self, key: &str, runtime: Arc<AppServerRuntime>) {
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
    ) -> Result<Arc<Rpc>> {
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
                "failed to launch app-server Agent '{agent_id}' ({})",
                agent_cfg.bin
            )
        })?;

        let init_timeout = Duration::from_secs(agent_cfg.init_timeout_secs);
        rpc.request(
            "initialize",
            json!({
                "clientInfo": {
                    "name": "cli_hub",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "capabilities": { "experimentalApi": true },
            }),
            init_timeout,
        )
        .await
        .with_context(|| {
            format!(
                "Agent '{agent_id}' app-server initialize handshake failed (timeout {}s)",
                init_timeout.as_secs()
            )
        })?;

        rpc.notify("initialized", json!({})).await?;

        if agent_cfg.auth_method.as_deref() == Some("trae") {
            let account = rpc
                .request(
                    "account/read",
                    json!({ "refreshToken": false }),
                    CONTROL_TIMEOUT,
                )
                .await?;
            ensure!(
                account["account"]["type"] == "trae",
                "Agent '{agent_id}' is not logged in with a native TRAE account"
            );
        }

        Ok(rpc)
    }
}

impl AgentBackend for AppServerBackend {
    fn create_session<'a>(
        &'a self,
        preview_key: &'a str,
        agent_id: &'a str,
        agent_cfg: &'a AgentConfig,
        opts: &'a SessionOptions,
        cwd: &'a Path,
    ) -> BoxFuture<'a, Result<SessionCreated>> {
        Box::pin(async move {
            let rpc = self.launch(agent_id, agent_cfg, cwd).await?;
            let mut params = json!({
                "cwd": cwd,
                "approvalPolicy": if agent_cfg.auto_approve_permissions { "never" } else { "on-request" },
                "sandbox": "danger-full-access",
                "config": mcp_config_for_app_server(&opts.mcp_servers),
            });
            if let Some(provider) = &agent_cfg.auth_method {
                params["modelProvider"] = json!(provider);
            }
            let started = rpc
                .request("thread/start", params, CONTROL_TIMEOUT)
                .await
                .with_context(|| format!("Agent '{agent_id}' failed to start thread"))?;

            let thread_id = started["thread"]["id"]
                .as_str()
                .context("app-server thread/start response missing thread.id")?
                .to_owned();

            let runtime = Arc::new(AppServerRuntime {
                rpc,
                agent_id: agent_id.to_string(),
                thread_id: thread_id.clone(),
                active: Mutex::new(false),
            });
            self.remember(preview_key, runtime).await;

            Ok(SessionCreated {
                raw_session_id: thread_id,
                available_models: Vec::new(),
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
            let rpc = self.launch(agent_id, agent_cfg, cwd).await?;
            let mut params = json!({
                "threadId": raw_session_id,
                "cwd": cwd,
                "approvalPolicy": if agent_cfg.auto_approve_permissions { "never" } else { "on-request" },
                "sandbox": "danger-full-access",
                "config": mcp_config_for_app_server(&opts.mcp_servers),
            });
            if let Some(provider) = &agent_cfg.auth_method {
                params["modelProvider"] = json!(provider);
            }
            rpc.request("thread/resume", params, CONTROL_TIMEOUT)
                .await
                .with_context(|| {
                    format!("Agent '{agent_id}' failed to resume thread '{raw_session_id}'")
                })?;

            let runtime = Arc::new(AppServerRuntime {
                rpc,
                agent_id: agent_id.to_string(),
                thread_id: raw_session_id.to_string(),
                active: Mutex::new(false),
            });
            self.remember(qualified_session_id, runtime).await;

            Ok(SessionCreated {
                raw_session_id: raw_session_id.to_string(),
                available_models: Vec::new(),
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
            ensure!(
                req.images.is_empty(),
                "app-server backend does not support image attachments"
            );
            let runtime = self
                .sessions
                .lock()
                .await
                .get(qualified_session_id)
                .cloned()
                .with_context(|| {
                    format!("app-server session '{qualified_session_id}' is not active")
                })?;

            {
                let mut active = runtime.active.lock().unwrap();
                ensure!(
                    !*active,
                    "session '{qualified_session_id}' already has an active turn running"
                );
                *active = true;
            }

            let res = tokio::time::timeout(
                req.timeout,
                run_app_server_turn(&runtime, qualified_session_id, &req.text, handler, progress),
            )
            .await;

            *runtime.active.lock().unwrap() = false;

            match res {
                Ok(inner) => inner,
                Err(_) => {
                    let _ = runtime.rpc.kill().await;
                    self.sessions.lock().await.remove(qualified_session_id);
                    bail!(
                        "Agent turn timed out after {}s; process stopped",
                        req.timeout.as_secs()
                    );
                }
            }
        })
    }

    fn set_model<'a>(
        &'a self,
        _qualified_session_id: &'a str,
        _model_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async {
            bail!("app-server backend does not support dynamic model switching via RPC")
        })
    }

    fn models<'a>(
        &'a self,
        _qualified_session_id: &'a str,
    ) -> BoxFuture<'a, Result<Vec<ModelInfo>>> {
        Box::pin(async { Ok(Vec::new()) })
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

fn mcp_config_for_app_server(mcp_servers: &[Value]) -> Value {
    if mcp_servers.is_empty() {
        return json!({});
    }
    let mut servers = serde_json::Map::new();
    for server in mcp_servers {
        let Some(name) = server["name"].as_str() else {
            continue;
        };
        let mut env = serde_json::Map::new();
        if let Some(arr) = server["env"].as_array() {
            for e in arr {
                if let Some(k) = e["name"].as_str() {
                    env.insert(k.to_string(), e["value"].clone());
                }
            }
        } else if let Some(obj) = server["env"].as_object() {
            env = obj.clone();
        }
        servers.insert(
            name.to_string(),
            json!({
                "command": server["command"],
                "args": server["args"],
                "env": env,
            }),
        );
    }
    if servers.is_empty() {
        json!({})
    } else {
        json!({ "mcp_servers": servers })
    }
}

async fn run_app_server_turn(
    runtime: &AppServerRuntime,
    qualified_session_id: &str,
    text: &str,
    handler: Arc<dyn InteractionHandler>,
    mut progress: Option<&mut ProgressObserver<'_>>,
) -> Result<String> {
    let mut events = runtime.rpc.subscribe();
    let response = runtime
        .rpc
        .request(
            "turn/start",
            json!({
                "threadId": runtime.thread_id,
                "input": [{ "type": "text", "text": text }],
            }),
            CONTROL_TIMEOUT,
        )
        .await?;
    let turn_id = response["turn"]["id"]
        .as_str()
        .context("app-server turn/start response missing turn.id")?;

    let mut items = HashMap::<String, String>::new();
    let mut order = Vec::<String>::new();
    let mut output = String::new();

    loop {
        let event = events.recv().await.context("Agent event stream closed")?;
        ensure!(
            event["method"] != DISCONNECTED_METHOD,
            "Agent '{}' disconnected unexpectedly",
            runtime.agent_id
        );
        let params = &event["params"];
        if params["threadId"] != runtime.thread_id {
            if !event["id"].is_null() {
                runtime.rpc.unsupported(event["id"].clone()).await?;
            }
            continue;
        }
        if params
            .get("turnId")
            .is_some_and(|t| !t.is_null() && t != turn_id)
        {
            continue;
        }

        // Server-to-client request (e.g. approval or structured user question).
        if event.get("id").is_some() {
            match event["method"].as_str() {
                Some(
                    "item/commandExecution/requestApproval" | "item/fileChange/requestApproval",
                ) => {
                    let decision = handler
                        .on_permission(PermissionRequest {
                            session_id: qualified_session_id.to_string(),
                            options: vec![json!({ "optionId": "accept", "kind": "allow_once" })],
                            raw: event.clone(),
                        })
                        .await;
                    let reply = match decision {
                        PermissionDecision::SelectOption(_) => json!({ "decision": "accept" }),
                        PermissionDecision::Cancel => json!({ "decision": "decline" }),
                    };
                    runtime.rpc.reply(event["id"].clone(), reply).await?;
                }
                Some("item/tool/requestUserInput") => {
                    if let Some(answer) = handler
                        .on_question(QuestionRequest {
                            session_id: qualified_session_id.to_string(),
                            raw: event.clone(),
                        })
                        .await
                    {
                        runtime.rpc.reply(event["id"].clone(), answer).await?;
                    } else {
                        runtime.rpc.unsupported(event["id"].clone()).await?;
                    }
                }
                _ => {
                    runtime.rpc.unsupported(event["id"].clone()).await?;
                }
            }
            continue;
        }

        match event["method"].as_str() {
            Some("item/agentMessage/delta") => {
                let key = params["itemId"]
                    .as_str()
                    .context("app-server delta missing itemId")?;
                if !items.contains_key(key) {
                    order.push(key.to_string());
                }
                let entry = items.entry(key.to_string()).or_default();
                entry.push_str(params["delta"].as_str().unwrap_or(""));
                ensure!(
                    items.values().map(String::len).sum::<usize>() <= MAX_TEXT,
                    "Agent output exceeded max size"
                );
                if let Some(observer) = progress.as_deref_mut() {
                    observer(&items[key]);
                }
            }
            Some("item/completed") if params["item"]["type"] == "agentMessage" => {
                let key = params["item"]["id"]
                    .as_str()
                    .context("app-server completed item missing id")?;
                if let Some(t) = params["item"]["text"].as_str() {
                    ensure!(t.len() <= MAX_TEXT, "Agent output exceeded max size");
                    if !items.contains_key(key) {
                        order.push(key.to_string());
                    }
                    items.insert(key.to_string(), t.to_string());
                    if let Some(observer) = progress.as_deref_mut() {
                        observer(t);
                    }
                }
            }
            Some("turn/completed") if params["turn"]["id"] == turn_id => {
                ensure!(
                    params["turn"]["status"] == "completed",
                    "app-server turn did not complete: {} {}",
                    params["turn"]["status"],
                    params["turn"]["error"]["message"].as_str().unwrap_or("")
                );
                if let Some(turn_items) = params["turn"]["items"].as_array() {
                    for item in turn_items.iter().filter(|i| i["type"] == "agentMessage") {
                        if let Some(t) = item["text"].as_str() {
                            output.push_str(t);
                            output.push('\n');
                        }
                    }
                }
                if output.is_empty() {
                    for key in &order {
                        if let Some(t) = items.get(key) {
                            output.push_str(t);
                            output.push('\n');
                        }
                    }
                }
                break;
            }
            _ => {}
        }
    }

    ensure!(
        !output.trim().is_empty(),
        "Agent '{}' returned an empty text response",
        runtime.agent_id
    );
    Ok(output.trim().to_owned())
}
