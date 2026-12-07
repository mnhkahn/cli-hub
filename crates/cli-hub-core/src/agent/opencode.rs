//! Built-in OpenCode V2 HTTP backend (`AgentProtocol::Http`).

use crate::{
    agent::backend::{
        AgentBackend, BoxFuture, InteractionHandler, ModelInfo, PermissionDecision,
        PermissionRequest, ProgressObserver, PromptRequest, SessionCreated, SessionOptions,
    },
    config::AgentConfig,
};
use anyhow::{Context, Result, bail, ensure};
use reqwest::Method;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex as AsyncMutex;

const MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;
const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Low-level OpenCode V2 HTTP client (direct loopback / no-proxy).
#[derive(Clone)]
pub struct OpenCodeClient {
    endpoint: String,
    username: String,
    password: String,
    workspace: PathBuf,
    http: reqwest::Client,
}

impl OpenCodeClient {
    pub fn from_agent_config(agent_cfg: &AgentConfig, cwd: &Path) -> Result<Self> {
        let endpoint = agent_cfg
            .endpoint
            .as_deref()
            .context("OpenCode HTTP agent requires `endpoint`")?
            .trim_end_matches('/')
            .to_string();
        let username = agent_cfg
            .username
            .clone()
            .unwrap_or_else(|| "opencode".to_string());
        let password = agent_cfg
            .password
            .clone()
            .or_else(|| {
                agent_cfg
                    .password_env
                    .as_deref()
                    .and_then(|k| std::env::var(k).ok())
            })
            .unwrap_or_default();
        let http = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self {
            endpoint,
            username,
            password,
            workspace: cwd.to_path_buf(),
            http,
        })
    }

    pub async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        timeout: Duration,
    ) -> Result<Value> {
        let mut r = self
            .http
            .request(method, format!("{}{}", self.endpoint, path))
            .timeout(timeout);
        if !self.password.is_empty() {
            r = r.basic_auth(&self.username, Some(&self.password));
        }
        if matches!(
            path,
            "/api/model"
                | "/api/permission/request"
                | "/api/form"
                | "/api/config"
                | "/api/mcp"
                | "/api/skill"
        ) {
            r = r.query(&[(
                "location[directory]",
                self.workspace.to_string_lossy().as_ref(),
            )]);
        }
        if let Some(body) = body {
            r = r.json(&body);
        }
        let mut response = r
            .send()
            .await
            .context("OpenCode V2 HTTP request failed or timed out")?;
        ensure!(
            response.status().is_success(),
            "OpenCode V2 HTTP {}",
            response.status()
        );
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .context("OpenCode V2 failed to read response body")?
        {
            ensure!(
                bytes.len() + chunk.len() <= MAX_RESPONSE_BYTES,
                "OpenCode V2 response exceeded max size"
            );
            bytes.extend_from_slice(&chunk);
        }
        if bytes.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_slice(&bytes).context("OpenCode V2 response is not valid JSON")
    }

    pub async fn get(&self, path: &str) -> Result<Value> {
        let v = self
            .request(Method::GET, path, None, Duration::from_secs(20))
            .await?;
        Ok(v.get("data").cloned().unwrap_or(v))
    }

    pub async fn post(&self, path: &str, body: Value) -> Result<Value> {
        let v = self
            .request(Method::POST, path, Some(body), Duration::from_secs(20))
            .await?;
        Ok(v.get("data").cloned().unwrap_or(v))
    }

    pub async fn delete(&self, path: &str) -> Result<()> {
        self.request(Method::DELETE, path, None, Duration::from_secs(15))
            .await?;
        Ok(())
    }

    pub async fn health(&self) -> Result<String> {
        let v = self.get("/api/info").await?;
        let version = v["version"]
            .as_str()
            .context("OpenCode V2 /api/info missing version")?;
        Ok(version.to_string())
    }

    pub async fn list_models(&self) -> Result<Vec<ModelInfo>> {
        let raw = self.get("/api/model").await?;
        let Some(arr) = raw.as_array() else {
            return Ok(Vec::new());
        };
        Ok(arr
            .iter()
            .filter(|m| m["enabled"] != false)
            .filter_map(|m| {
                let provider = m["providerID"].as_str()?;
                let id = m["id"].as_str()?;
                let full_id = format!("{provider}/{id}");
                let name = m["name"].as_str().unwrap_or(&full_id).to_string();
                Some(ModelInfo {
                    id: full_id,
                    name,
                    raw: m.clone(),
                })
            })
            .collect())
    }
}

struct OpenCodeSession {
    client: OpenCodeClient,
    raw_session_id: String,
    available_models: Vec<ModelInfo>,
}

/// Built-in backend for OpenCode V2 HTTP (`protocol = "http"`).
#[derive(Default)]
pub struct OpenCodeBackend {
    sessions: AsyncMutex<HashMap<String, Arc<OpenCodeSession>>>,
}

impl OpenCodeBackend {
    pub fn new() -> Self {
        Self::default()
    }
}

impl AgentBackend for OpenCodeBackend {
    fn create_session<'a>(
        &'a self,
        preview_key: &'a str,
        _agent_id: &'a str,
        agent_cfg: &'a AgentConfig,
        opts: &'a SessionOptions,
        cwd: &'a Path,
    ) -> BoxFuture<'a, Result<SessionCreated>> {
        Box::pin(async move {
            let client = OpenCodeClient::from_agent_config(agent_cfg, cwd)?;
            let sub_agent = agent_cfg.agent_name.as_deref().unwrap_or("build");
            let mut body = json!({
                "title": "cli-hub",
                "agent": sub_agent,
                "location": { "directory": cwd },
            });
            if let Some(model) = opts.model.as_deref().or(agent_cfg.default_model.as_deref()) {
                body["model"] = model_ref(model)?;
            }
            let created = client.post("/api/session", body).await?;
            let raw_id = created["id"]
                .as_str()
                .context("OpenCode V2 /api/session missing id")?
                .to_owned();

            let available_models = client.list_models().await.unwrap_or_default();
            self.sessions.lock().await.insert(
                preview_key.to_string(),
                Arc::new(OpenCodeSession {
                    client,
                    raw_session_id: raw_id.clone(),
                    available_models: available_models.clone(),
                }),
            );
            Ok(SessionCreated {
                raw_session_id: raw_id,
                available_models,
            })
        })
    }

    fn resume_session<'a>(
        &'a self,
        qualified_session_id: &'a str,
        _agent_id: &'a str,
        agent_cfg: &'a AgentConfig,
        raw_session_id: &'a str,
        _opts: &'a SessionOptions,
        cwd: &'a Path,
    ) -> BoxFuture<'a, Result<SessionCreated>> {
        Box::pin(async move {
            let client = OpenCodeClient::from_agent_config(agent_cfg, cwd)?;
            client
                .get(&format!("/api/session/{raw_session_id}"))
                .await
                .with_context(|| format!("OpenCode V2 session '{raw_session_id}' not found"))?;
            let available_models = client.list_models().await.unwrap_or_default();
            self.sessions.lock().await.insert(
                qualified_session_id.to_string(),
                Arc::new(OpenCodeSession {
                    client,
                    raw_session_id: raw_session_id.to_string(),
                    available_models: available_models.clone(),
                }),
            );
            Ok(SessionCreated {
                raw_session_id: raw_session_id.to_string(),
                available_models,
            })
        })
    }

    fn is_live<'a>(&'a self, qualified_session_id: &'a str) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            self.sessions
                .lock()
                .await
                .contains_key(qualified_session_id)
        })
    }

    fn bind_session_id<'a>(
        &'a self,
        preview_key: &'a str,
        qualified_session_id: &'a str,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut sessions = self.sessions.lock().await;
            if let Some(s) = sessions.remove(preview_key) {
                sessions.insert(qualified_session_id.to_string(), s);
            }
        })
    }

    fn prompt<'a, 'b>(
        &'a self,
        qualified_session_id: &'a str,
        req: &'a PromptRequest,
        handler: Arc<dyn InteractionHandler>,
        mut progress: Option<&'a mut ProgressObserver<'b>>,
    ) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            let session = self
                .sessions
                .lock()
                .await
                .get(qualified_session_id)
                .cloned()
                .with_context(|| {
                    format!("OpenCode session '{qualified_session_id}' is not active")
                })?;

            let sid = &session.raw_session_id;
            let message_id = format!("msg_{}", uuid::Uuid::new_v4().simple());
            let mut body = json!({ "id": message_id, "text": req.text });
            if !req.images.is_empty() {
                let files: Vec<Value> = req
                    .images
                    .iter()
                    .map(|img| {
                        json!({
                            "mime": img.mime_type,
                            "uri": format!("data:{};base64,{}", img.mime_type, img.base64_data),
                        })
                    })
                    .collect();
                body["files"] = json!(files);
            }

            let admitted = session
                .client
                .post(&format!("/api/session/{sid}/prompt"), body)
                .await;
            let admitted = match admitted {
                Ok(v) => v,
                Err(e) => {
                    let _ = session
                        .client
                        .post(&format!("/api/session/{sid}/interrupt"), json!({}))
                        .await;
                    return Err(e);
                }
            };

            let admitted_at = admitted["time"]["created"].as_f64().unwrap_or(f64::MAX);
            let deadline = tokio::time::Instant::now() + req.timeout;

            loop {
                if tokio::time::Instant::now() >= deadline {
                    let _ = session
                        .client
                        .post(&format!("/api/session/{sid}/interrupt"), json!({}))
                        .await;
                    bail!("OpenCode prompt timed out after {}s", req.timeout.as_secs());
                }

                // Process any pending permission requests through InteractionHandler.
                if let Ok(pending) = session
                    .client
                    .get(&format!("/api/session/{sid}/permission"))
                    .await
                    && let Some(items) = pending.as_array()
                {
                    for item in items {
                        if item["sessionID"] != *sid {
                            continue;
                        }
                        if let Some(perm_id) = item["id"].as_str() {
                            let decision = handler
                                .on_permission(PermissionRequest {
                                    session_id: qualified_session_id.to_string(),
                                    options: vec![
                                        json!({ "optionId": "once", "kind": "allow_once" }),
                                    ],
                                    raw: item.clone(),
                                })
                                .await;
                            let decision_str = match decision {
                                PermissionDecision::SelectOption(_) => "once",
                                PermissionDecision::Cancel => "reject",
                            };
                            let _ = session
                                .client
                                .post(
                                    &format!("/api/session/{sid}/permission/{perm_id}/reply"),
                                    json!({ "decision": decision_str }),
                                )
                                .await;
                        }
                    }
                }

                let messages = session
                    .client
                    .get(&format!("/api/session/{sid}/message?order=desc&limit=200"))
                    .await?;

                if let Some(res) = round_result(&messages, &message_id, admitted_at) {
                    if res.is_err() {
                        let _ = session
                            .client
                            .post(&format!("/api/session/{sid}/interrupt"), json!({}))
                            .await;
                    }
                    return res;
                }

                if let Some(observer) = progress.as_deref_mut()
                    && let Some(newer) = round_messages(&messages, &message_id, admitted_at)
                {
                    for m in newer.iter().rev().filter(|m| m["type"] == "assistant") {
                        let txt = assistant_text(m);
                        if !txt.is_empty() {
                            observer(&txt);
                        }
                    }
                }

                tokio::time::sleep(POLL_INTERVAL).await;
            }
        })
    }

    fn set_model<'a>(
        &'a self,
        qualified_session_id: &'a str,
        model_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let session = self
                .sessions
                .lock()
                .await
                .get(qualified_session_id)
                .cloned()
                .with_context(|| {
                    format!("OpenCode session '{qualified_session_id}' is not active")
                })?;
            session
                .client
                .post(
                    &format!("/api/session/{}/model", session.raw_session_id),
                    json!({ "model": model_ref(model_id)? }),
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
            let session = self
                .sessions
                .lock()
                .await
                .get(qualified_session_id)
                .cloned()
                .with_context(|| {
                    format!("OpenCode session '{qualified_session_id}' is not active")
                })?;
            if let Ok(live) = session.client.list_models().await
                && !live.is_empty()
            {
                return Ok(live);
            }
            Ok(session.available_models.clone())
        })
    }

    fn abort<'a>(&'a self, qualified_session_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if let Some(session) = self
                .sessions
                .lock()
                .await
                .get(qualified_session_id)
                .cloned()
            {
                session
                    .client
                    .post(
                        &format!("/api/session/{}/interrupt", session.raw_session_id),
                        json!({}),
                    )
                    .await?;
            }
            Ok(())
        })
    }
}

fn model_ref(selected: &str) -> Result<Value> {
    let (provider, id) = selected
        .split_once('/')
        .context("OpenCode model must be in `provider/model` format")?;
    ensure!(!provider.is_empty() && !id.is_empty(), "invalid model ID");
    Ok(json!({ "providerID": provider, "id": id }))
}

fn round_messages<'a>(
    messages: &'a Value,
    message_id: &str,
    admitted_at: f64,
) -> Option<&'a [Value]> {
    let all = messages.as_array()?;
    if let Some(index) = all.iter().position(|m| m["id"] == message_id) {
        Some(&all[..index])
    } else if all.len() >= 200
        && all
            .iter()
            .all(|m| m["time"]["created"].as_f64().unwrap_or(0.0) >= admitted_at)
    {
        Some(all.as_slice())
    } else {
        None
    }
}

fn assistant_text(message: &Value) -> String {
    message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

fn round_result(messages: &Value, message_id: &str, admitted_at: f64) -> Option<Result<String>> {
    let newer = round_messages(messages, message_id, admitted_at)?;
    if let Some(idle) = newer.iter().find(|m| m["type"] == "idle") {
        return Some(match idle["outcome"].as_str() {
            Some("succeeded") => Ok(newer
                .iter()
                .filter(|m| m["type"] == "assistant")
                .map(assistant_text)
                .find(|text| !text.is_empty())
                .unwrap_or_else(|| "Task completed with no text output.".into())),
            Some("interrupted") => Ok("Task interrupted.".into()),
            _ => Err(anyhow::anyhow!(
                "OpenCode error: {}",
                idle["error"]["message"]
                    .as_str()
                    .unwrap_or("execution failed")
            )),
        });
    }
    for m in newer.iter().filter(|m| m["type"] == "assistant") {
        let error = if !m["retry"]["error"].is_null() {
            &m["retry"]["error"]
        } else {
            &m["error"]
        };
        if error["status"] == 429 || error["type"] == "provider.free-limit" {
            return Some(Err(anyhow::anyhow!(
                "OpenCode upstream rate-limited (HTTP 429)"
            )));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use crate::{
        agent::{AgentHub, PromptRequest, SessionOptions},
        config::HubConfig,
    };
    use serde_json::{Value, json};
    use std::sync::{Arc, Mutex};
    use tempfile::TempDir;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    #[tokio::test]
    async fn opencode_http_backend_full_lifecycle() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let last_msg_id = Arc::new(Mutex::new(String::new()));
        let last_model = Arc::new(Mutex::new(String::new()));
        let msg_clone = last_msg_id.clone();
        let model_clone = last_model.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let msg_id_slot = msg_clone.clone();
                let model_slot = model_clone.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    let body_str = req.split("\r\n\r\n").nth(1).unwrap_or("");

                    let resp_json: Value = if first_line.starts_with("POST /api/session ") {
                        json!({"data": {"id": "ses_oc_1"}})
                    } else if first_line.starts_with("GET /api/model") {
                        json!({"data": [{"providerID": "opencode", "id": "glm-free", "name": "GLM Free", "enabled": true}]})
                    } else if first_line.starts_with("POST /api/session/ses_oc_1/model") {
                        let v: Value = serde_json::from_str(body_str).unwrap_or_default();
                        *model_slot.lock().unwrap() = format!(
                            "{}/{}",
                            v["model"]["providerID"].as_str().unwrap_or(""),
                            v["model"]["id"].as_str().unwrap_or("")
                        );
                        json!({"data": {"ok": true}})
                    } else if first_line.starts_with("POST /api/session/ses_oc_1/prompt") {
                        let v: Value = serde_json::from_str(body_str).unwrap_or_default();
                        *msg_id_slot.lock().unwrap() = v["id"].as_str().unwrap_or("m1").to_string();
                        json!({"data": {"time": {"created": 1.0}}})
                    } else if first_line.starts_with("GET /api/session/ses_oc_1/permission") {
                        json!({"data": []})
                    } else if first_line.starts_with("GET /api/session/ses_oc_1/message") {
                        let mid = msg_id_slot.lock().unwrap().clone();
                        let model = model_slot.lock().unwrap().clone();
                        json!({"data": [
                            {"id": "idle1", "type": "idle", "outcome": "succeeded", "time": {"created": 3.0}},
                            {"id": "a1", "type": "assistant", "content": [{"type": "text", "text": format!("ok from {model}")}], "time": {"created": 2.0}},
                            {"id": mid, "type": "user", "time": {"created": 1.0}}
                        ]})
                    } else if first_line.starts_with("POST /api/session/ses_oc_1/interrupt") {
                        json!({"data": {"ok": true}})
                    } else {
                        json!({"data": {}})
                    };

                    let body = serde_json::to_string(&resp_json).unwrap();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let tmp = TempDir::new().unwrap();
        let toml = format!(
            r#"
[hub]
state_dir = "{state}"
default_workspace = "{ws}"

[agents.opencode]
name = "OpenCode V2"
protocol = "http"
endpoint = "http://{addr}"
username = "opencode"
password = "secret"
agent_name = "build"
"#,
            state = tmp.path().join("state").display(),
            ws = tmp.path().display(),
            addr = addr,
        );

        let hub = AgentHub::new(Arc::new(HubConfig::from_toml_str(&toml).unwrap()));
        let sid = hub
            .create_session("opencode", SessionOptions::default())
            .await
            .unwrap();
        let models = hub.models(&sid).await.unwrap();
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].id, "opencode/glm-free");

        hub.set_model(&sid, "opencode/glm-free").await.unwrap();
        let reply = hub
            .prompt_with_progress(&sid, PromptRequest::text("hello"), None)
            .await
            .unwrap();
        assert_eq!(reply, "ok from opencode/glm-free");
        hub.close_session(&sid).await.unwrap();
    }
}
