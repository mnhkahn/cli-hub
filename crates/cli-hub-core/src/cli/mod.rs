//! CLI Registry and execution engine (`exec`, declarative `action`, and `stream`).

pub mod stream;

use crate::config::{
    ActionConfig, ActionKind, CliConfig, HubConfig, OutputFormat, expand_path,
    is_executable_available,
};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant},
};
use stream::{CliStream, StreamSpec};
use tokio::{io::AsyncWriteExt, process::Command};

/// Summary metadata for a registered CLI.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CliSummary {
    pub id: String,
    pub bin: String,
    pub available: bool,
    pub description: String,
    pub actions: Vec<String>,
    pub skills_dirs: Vec<PathBuf>,
}

/// Optional overrides for a single `exec` call.
#[derive(Debug, Clone, Default)]
pub struct ExecOptions {
    pub cwd: Option<PathBuf>,
    pub env: BTreeMap<String, String>,
    pub timeout: Option<Duration>,
    pub output_format: OutputFormat,
    /// Optional raw bytes piped to the child process stdin.
    pub stdin: Option<Vec<u8>>,
}

/// Result of a synchronous CLI execution (`exec` or `action`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecOutput {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
    pub json: Option<Value>,
    pub duration_ms: u64,
}

impl ExecOutput {
    pub fn success(&self) -> bool {
        self.exit_code == 0
    }
}

/// Result of updating a single registered CLI via its `update_cmd`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CliUpdateResult {
    pub cli_id: String,
    pub skipped: bool,
    pub success: bool,
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub message: String,
    pub duration_ms: u64,
}

/// Runtime manager for all configured external CLIs.
#[derive(Clone)]
pub struct CliRuntime {
    cfg: Arc<HubConfig>,
}

impl CliRuntime {
    pub fn new(cfg: Arc<HubConfig>) -> Self {
        Self { cfg }
    }

    /// List all registered CLIs with binary availability checks.
    pub fn list(&self) -> Vec<CliSummary> {
        self.cfg
            .clis
            .iter()
            .map(|(id, cli)| CliSummary {
                id: id.clone(),
                bin: cli.bin.clone(),
                available: is_executable_available(&cli.bin),
                description: cli.description.clone(),
                actions: cli.actions.keys().cloned().collect(),
                skills_dirs: cli.skills_dirs.iter().map(|p| expand_path(p)).collect(),
            })
            .collect()
    }

    /// Look up a CLI configuration by ID.
    pub fn get(&self, cli_id: &str) -> Result<&CliConfig> {
        self.cfg
            .clis
            .get(cli_id)
            .with_context(|| format!("CLI '{cli_id}' is not registered in configuration"))
    }

    /// Execute an arbitrary argument list on a registered CLI.
    pub async fn exec(
        &self,
        cli_id: &str,
        args: &[String],
        opts: ExecOptions,
    ) -> Result<ExecOutput> {
        let cli = self.get(cli_id)?;
        let timeout = opts
            .timeout
            .unwrap_or_else(|| Duration::from_secs(cli.timeout_secs));
        let mut command = self.build_command(cli, args, opts.cwd.as_deref(), &opts.env)?;
        run_command_with_timeout(&mut command, timeout, opts.output_format, opts.stdin).await
    }

    /// Execute a declarative `exec` action defined under `[clis.<id>.actions.<name>]`.
    pub async fn action(
        &self,
        cli_id: &str,
        action_name: &str,
        params: Value,
    ) -> Result<ExecOutput> {
        let cli = self.get(cli_id)?;
        let action = self.get_action(cli_id, cli, action_name)?;
        ensure!(
            action.kind == ActionKind::Exec,
            "action '{cli_id}.{action_name}' is a stream action; call `stream()` instead"
        );
        let rendered = render_action_args(action, &params)?;
        let stdin = match &action.stdin {
            Some(tpl) => Some(render_single(tpl, &params)?.into_bytes()),
            None => None,
        };
        let opts = ExecOptions {
            cwd: None,
            env: action.env.clone(),
            timeout: action.timeout_secs.map(Duration::from_secs),
            output_format: action.output_format,
            stdin,
        };
        self.exec(cli_id, &rendered, opts).await
    }

    /// Spawn a declarative `stream` action defined under `[clis.<id>.actions.<name>]`.
    pub async fn stream(
        &self,
        cli_id: &str,
        action_name: &str,
        params: Value,
    ) -> Result<CliStream> {
        let cli = self.get(cli_id)?;
        let action = self.get_action(cli_id, cli, action_name)?;
        ensure!(
            action.kind == ActionKind::Stream,
            "action '{cli_id}.{action_name}' is an exec action; call `action()` instead"
        );
        let rendered = render_action_args(action, &params)?;
        let mut env = resolve_env_map(&cli.env, &cli.env_from);
        env.extend(action.env.clone());
        let spec = StreamSpec {
            bin: if cli.bin.starts_with('~') {
                expand_path(&cli.bin)
            } else {
                PathBuf::from(&cli.bin)
            },
            args: rendered,
            cwd: self.resolve_cwd(cli, None),
            env,
            remove_env: cli.remove_env.clone(),
            framing: action.framing,
            ready_marker: action.ready_stderr_marker.clone(),
            restart_on_exit: action.restart_on_exit,
            restart_backoff_ms: action.restart_backoff_ms,
        };
        CliStream::spawn(spec).await
    }

    /// Run the configured `update_cmd` for a CLI, if present.
    pub async fn update(&self, cli_id: &str) -> Result<ExecOutput> {
        let cli = self.get(cli_id)?;
        ensure!(
            !cli.update_cmd.is_empty(),
            "CLI '{cli_id}' has no `update_cmd` configured"
        );
        let (bin, args) = cli.update_cmd.split_first().unwrap();
        let mut command = Command::new(expand_path(bin));
        command.args(args);
        if let Some(cwd) = self.resolve_cwd(cli, None) {
            command.current_dir(cwd);
        }
        run_command_with_timeout(
            &mut command,
            Duration::from_secs(cli.timeout_secs.max(300)),
            OutputFormat::Text,
            None,
        )
        .await
    }

    /// Run `update_cmd` for every registered CLI that configures one, returning a per-CLI report.
    ///
    /// CLIs without `update_cmd` are marked `skipped = true`; failures on one CLI do not abort others.
    pub async fn update_all(&self) -> Vec<CliUpdateResult> {
        let mut results = Vec::with_capacity(self.cfg.clis.len());
        for (cli_id, cli) in &self.cfg.clis {
            if cli.update_cmd.is_empty() {
                results.push(CliUpdateResult {
                    cli_id: cli_id.clone(),
                    skipped: true,
                    success: true,
                    exit_code: None,
                    stdout: String::new(),
                    stderr: String::new(),
                    message: "no update_cmd configured".to_string(),
                    duration_ms: 0,
                });
                continue;
            }
            match self.update(cli_id).await {
                Ok(out) => {
                    let success = out.success();
                    let message = if success {
                        "updated successfully".to_string()
                    } else {
                        format!("update exited with code {}", out.exit_code)
                    };
                    results.push(CliUpdateResult {
                        cli_id: cli_id.clone(),
                        skipped: false,
                        success,
                        exit_code: Some(out.exit_code),
                        stdout: out.stdout,
                        stderr: out.stderr,
                        message,
                        duration_ms: out.duration_ms,
                    });
                }
                Err(e) => {
                    results.push(CliUpdateResult {
                        cli_id: cli_id.clone(),
                        skipped: false,
                        success: false,
                        exit_code: None,
                        stdout: String::new(),
                        stderr: String::new(),
                        message: e.to_string(),
                        duration_ms: 0,
                    });
                }
            }
        }
        results
    }

    fn get_action<'a>(
        &self,
        cli_id: &str,
        cli: &'a CliConfig,
        action_name: &str,
    ) -> Result<&'a ActionConfig> {
        cli.actions
            .get(action_name)
            .with_context(|| format!("action '{action_name}' is not defined for CLI '{cli_id}'"))
    }

    fn resolve_cwd(
        &self,
        cli: &CliConfig,
        override_cwd: Option<&std::path::Path>,
    ) -> Option<PathBuf> {
        if let Some(p) = override_cwd {
            return Some(p.to_path_buf());
        }
        if let Some(p) = &cli.cwd {
            return Some(expand_path(p));
        }
        self.cfg.hub.default_workspace.as_deref().map(expand_path)
    }

    fn build_command(
        &self,
        cli: &CliConfig,
        args: &[String],
        override_cwd: Option<&std::path::Path>,
        extra_env: &BTreeMap<String, String>,
    ) -> Result<Command> {
        let bin = if cli.bin.starts_with('~') {
            expand_path(&cli.bin)
        } else {
            PathBuf::from(&cli.bin)
        };
        let mut command = Command::new(bin);
        command.args(args);
        if let Some(cwd) = self.resolve_cwd(cli, override_cwd) {
            command.current_dir(cwd);
        }
        for key in &cli.remove_env {
            command.env_remove(key);
        }
        for (k, v) in resolve_env_map(&cli.env, &cli.env_from) {
            command.env(k, v);
        }
        for (k, v) in extra_env {
            command.env(k, v);
        }
        Ok(command)
    }
}

fn resolve_env_map(
    static_env: &BTreeMap<String, String>,
    env_from: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let mut out = static_env.clone();
    for (target, host_key) in env_from {
        if let Ok(val) = std::env::var(host_key) {
            out.insert(target.clone(), val);
        }
    }
    out
}

async fn run_command_with_timeout(
    command: &mut Command,
    timeout: Duration,
    output_format: OutputFormat,
    stdin_payload: Option<Vec<u8>>,
) -> Result<ExecOutput> {
    #[cfg(unix)]
    command.process_group(0);

    let started = Instant::now();
    let mut child = command
        .stdin(if stdin_payload.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("failed to spawn CLI process")?;

    if let Some(payload) = stdin_payload
        && let Some(mut stdin) = child.stdin.take()
    {
        tokio::spawn(async move {
            let _ = stdin.write_all(&payload).await;
            let _ = stdin.shutdown().await;
        });
    }

    #[cfg(unix)]
    let pid = child.id();

    let output = match tokio::time::timeout(timeout, child.wait_with_output()).await {
        Ok(res) => res.context("failed waiting for CLI process")?,
        Err(_) => {
            #[cfg(unix)]
            if let Some(pid) = pid {
                unsafe {
                    libc::kill(-(pid as i32), libc::SIGKILL);
                }
            }
            bail!("CLI execution timed out after {}s", timeout.as_secs());
        }
    };

    let duration_ms = started.elapsed().as_millis() as u64;
    let exit_code = output.status.code().unwrap_or(-1);
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();

    let json = match output_format {
        OutputFormat::Text => None,
        OutputFormat::Json if exit_code == 0 => {
            let trimmed = stdout.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(serde_json::from_str(trimmed).with_context(|| {
                    format!(
                        "CLI exited with 0 but stdout was not valid JSON: {}",
                        trimmed.chars().take(200).collect::<String>()
                    )
                })?)
            }
        }
        OutputFormat::Json => serde_json::from_str(stdout.trim()).ok(),
    };

    Ok(ExecOutput {
        exit_code,
        stdout,
        stderr,
        json,
        duration_ms,
    })
}

/// Render an [`ActionConfig`]'s required `args` and conditional `optional_args`.
pub fn render_action_args(action: &ActionConfig, params: &Value) -> Result<Vec<String>> {
    let mut rendered = render_args(&action.args, params)?;
    for (key, templates) in &action.optional_args {
        if let Some(val) = lookup_param(params, key)
            && is_truthy(val)
        {
            rendered.extend(render_args(templates, params)?);
        }
    }
    Ok(rendered)
}

fn is_truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        _ => true,
    }
}

/// Render an array of argument templates safely without invoking a shell.
///
/// Supports `{{key}}` (required) and `{{key|default}}` (optional with default).
pub fn render_args(templates: &[String], params: &Value) -> Result<Vec<String>> {
    let mut rendered = Vec::with_capacity(templates.len());
    for tpl in templates {
        rendered.push(render_single(tpl, params)?);
    }
    Ok(rendered)
}

fn render_single(template: &str, params: &Value) -> Result<String> {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after
            .find("}}")
            .with_context(|| format!("unclosed template placeholder in '{template}'"))?;
        let expr = after[..end].trim();
        let (key, default) = match expr.split_once('|') {
            Some((k, d)) => (k.trim(), Some(d)),
            None => (expr, None),
        };
        let value = lookup_param(params, key);
        match (value, default) {
            (Some(v), _) => out.push_str(&value_to_arg(v)),
            (None, Some(d)) => out.push_str(d),
            (None, None) => bail!("missing required action parameter '{key}'"),
        }
        rest = &after[end + 2..];
    }
    out.push_str(rest);
    Ok(out)
}

fn lookup_param<'a>(params: &'a Value, key: &str) -> Option<&'a Value> {
    let mut current = params;
    for seg in key.split('.') {
        current = current.get(seg)?;
    }
    if current.is_null() {
        None
    } else {
        Some(current)
    }
}

fn value_to_arg(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::stream::StreamEvent;
    use serde_json::json;

    #[test]
    fn renders_templates_with_defaults_and_nested_keys() {
        let tpls = vec![
            "im".to_string(),
            "--to".to_string(),
            "{{user.id}}".to_string(),
            "--type".to_string(),
            "{{msg_type|text}}".to_string(),
        ];
        let rendered = render_args(&tpls, &json!({"user": {"id": "ou_123"}})).unwrap();
        assert_eq!(rendered, vec!["im", "--to", "ou_123", "--type", "text"]);
    }

    #[test]
    fn missing_required_param_errors() {
        let tpls = vec!["--id".to_string(), "{{receive_id}}".to_string()];
        let err = render_args(&tpls, &json!({})).unwrap_err();
        assert!(err.to_string().contains("receive_id"));
    }

    #[tokio::test]
    async fn exec_action_and_stream_work_end_to_end() {
        let cfg = Arc::new(
            HubConfig::from_toml_str(
                r#"
[clis.echo_json]
bin = "/bin/sh"

[clis.echo_json.actions.greet]
kind = "exec"
args = ["-c", "printf '{\"hello\":\"%s\"}' \"$1\"", "--", "{{name|world}}"]
output_format = "json"

[clis.echo_json.actions.events]
kind = "stream"
args = ["-c", "printf 'ready\n' >&2; printf '{\"seq\":1}\n{\"seq\":2}\n'"]
framing = "ndjson"
ready_stderr_marker = "ready"
"#,
            )
            .unwrap(),
        );

        let rt = CliRuntime::new(cfg);
        let out = rt
            .action("echo_json", "greet", json!({"name": "mr-li"}))
            .await
            .unwrap();
        assert!(out.success());
        assert_eq!(out.json, Some(json!({"hello": "mr-li"})));

        let mut stream = rt.stream("echo_json", "events", json!({})).await.unwrap();
        match stream.recv().await {
            Some(StreamEvent::Json(v)) => assert_eq!(v, json!({"seq": 1})),
            other => panic!("unexpected event: {other:?}"),
        }
        match stream.recv().await {
            Some(StreamEvent::Json(v)) => assert_eq!(v, json!({"seq": 2})),
            other => panic!("unexpected event: {other:?}"),
        }
        stream.stop().await.unwrap();
    }

    #[tokio::test]
    async fn action_supports_stdin_optional_args_and_stream_auto_restart() {
        let cfg = Arc::new(
            HubConfig::from_toml_str(
                r#"
[clis.tool]
bin = "/bin/sh"

[clis.tool.actions.pipe_card]
kind = "exec"
args = ["-c", "body=$(cat); printf '{\"flag\":\"%s\",\"body\":%s}' \"${1:-none}\" \"$body\"", "--"]
stdin = "{{payload}}"
output_format = "json"
[clis.tool.actions.pipe_card.optional_args]
thread = ["--in-thread"]

[clis.tool.actions.flaky]
kind = "stream"
args = ["-c", "printf '{\"ping\":1}\n'; exit 1"]
framing = "ndjson"
restart_on_exit = true
restart_backoff_ms = 50
"#,
            )
            .unwrap(),
        );

        let rt = CliRuntime::new(cfg);

        // 1. stdin + optional_args omitted when false
        let out1 = rt
            .action(
                "tool",
                "pipe_card",
                json!({"payload": {"card": "ok"}, "thread": false}),
            )
            .await
            .unwrap();
        assert_eq!(
            out1.json,
            Some(json!({"flag": "none", "body": {"card": "ok"}}))
        );

        // 2. stdin + optional_args included when true
        let out2 = rt
            .action(
                "tool",
                "pipe_card",
                json!({"payload": {"card": "v2"}, "thread": true}),
            )
            .await
            .unwrap();
        assert_eq!(
            out2.json,
            Some(json!({"flag": "--in-thread", "body": {"card": "v2"}}))
        );

        // 3. stream auto-restarts on exit and emits Restarting then next ping
        let mut stream = rt.stream("tool", "flaky", json!({})).await.unwrap();
        assert!(
            matches!(stream.recv().await, Some(StreamEvent::Json(v)) if v == json!({"ping": 1}))
        );
        assert!(matches!(
            stream.recv().await,
            Some(StreamEvent::Restarting {
                attempt: 1,
                last_code: Some(1),
                ..
            })
        ));
        assert!(
            matches!(stream.recv().await, Some(StreamEvent::Json(v)) if v == json!({"ping": 1}))
        );
        stream.stop().await.unwrap();
    }

    #[tokio::test]
    async fn stream_keeps_stdin_open_for_eof_sensitive_consumers() {
        // Simulates `lark-cli event consume`: exits immediately if stdin is /dev/null (EOF),
        // otherwise emits ready marker on stderr and flattened NDJSON events until stdin closes.
        let script = r#"
import json, select, sys
print("[event] ready event_key=im.message.receive_v1", file=sys.stderr, flush=True)
if select.select([sys.stdin], [], [], 0.1)[0]:
    if sys.stdin.read(1) == "":
        sys.exit(0)
print(json.dumps({"chat_id": "oc_1", "message_id": "om_1", "content": "hello"}), flush=True)
sys.stdin.read()
"#;
        let cfg = Arc::new(
            HubConfig::from_toml_str(&format!(
                r#"
[clis.fake_lark]
bin = "python3"

[clis.fake_lark.actions.listen_im]
kind = "stream"
args = ["-c", {script:?}]
framing = "ndjson"
ready_stderr_marker = "[event] ready"
restart_on_exit = false
"#
            ))
            .unwrap(),
        );

        let rt = CliRuntime::new(cfg);
        let mut stream = rt
            .stream("fake_lark", "listen_im", json!({}))
            .await
            .unwrap();
        match stream.recv().await {
            Some(StreamEvent::Json(ev)) => {
                assert_eq!(ev["chat_id"], "oc_1");
                assert_eq!(ev["message_id"], "om_1");
                assert_eq!(ev["content"], "hello");
            }
            other => panic!("expected flattened event, got {other:?}"),
        }
        stream.stop().await.unwrap();
    }
}
