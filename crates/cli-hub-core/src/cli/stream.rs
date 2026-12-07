//! Managed streaming subprocess for long-running CLI event consumers (e.g. `lark-cli event consume`).
//!
//! Supports bounded NDJSON / line framing, optional stderr ready-marker detection,
//! exponential-backoff auto-restart (`restart_on_exit`), and process-group cleanup on stop/drop.

use crate::config::StreamFraming;
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI32, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    sync::{mpsc, oneshot},
};

const MAX_LINE_BYTES: usize = 8 * 1024 * 1024;
const READY_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_BACKOFF_MS: u64 = 30_000;
const HEALTHY_RESET_SECS: u64 = 30;

/// Event emitted by a [`CliStream`].
#[derive(Debug, Clone)]
pub enum StreamEvent {
    /// Parsed JSON object (when `framing = "ndjson"`).
    Json(Value),
    /// Raw text line (when `framing = "lines"`).
    Line(String),
    /// Non-fatal parse error on a line in NDJSON mode.
    ParseError { raw: String, error: String },
    /// Process exited unexpectedly and is scheduled to restart (when `restart_on_exit = true`).
    Restarting {
        attempt: u32,
        backoff_ms: u64,
        last_code: Option<i32>,
    },
    /// Process exited permanently.
    Exited { code: Option<i32> },
}

#[derive(Debug, Clone)]
pub(crate) struct StreamSpec {
    pub bin: PathBuf,
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub env: BTreeMap<String, String>,
    pub remove_env: Vec<String>,
    pub framing: StreamFraming,
    pub ready_marker: Option<String>,
    pub restart_on_exit: bool,
    pub restart_backoff_ms: u64,
}

impl StreamSpec {
    fn build_command(&self) -> Command {
        let mut command = Command::new(&self.bin);
        command.args(&self.args);
        if let Some(cwd) = &self.cwd {
            command.current_dir(cwd);
        }
        for key in &self.remove_env {
            command.env_remove(key);
        }
        for (k, v) in &self.env {
            command.env(k, v);
        }
        #[cfg(unix)]
        command.process_group(0);
        command
    }
}

/// Handle to a running streaming CLI process (optionally supervised with auto-restart).
///
/// Dropping this handle kills the active subprocess group cleanly.
pub struct CliStream {
    rx: mpsc::Receiver<StreamEvent>,
    active_pgid: Arc<AtomicI32>,
    stopped: Arc<AtomicBool>,
    supervisor: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for CliStream {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        kill_pgid(&self.active_pgid);
        if let Some(handle) = self.supervisor.take() {
            handle.abort();
        }
    }
}

impl CliStream {
    pub(crate) async fn spawn(spec: StreamSpec) -> Result<Self> {
        let (tx, rx) = mpsc::channel(256);
        let active_pgid = Arc::new(AtomicI32::new(0));
        let stopped = Arc::new(AtomicBool::new(false));

        let (init_tx, init_rx) = oneshot::channel::<Result<()>>();

        let sup_pgid = active_pgid.clone();
        let sup_stopped = stopped.clone();
        let supervisor = tokio::spawn(async move {
            run_supervisor(spec, tx, sup_pgid, sup_stopped, init_tx).await;
        });

        let init_result = init_rx
            .await
            .context("streaming CLI supervisor terminated during startup")?;
        if let Err(e) = init_result {
            stopped.store(true, Ordering::SeqCst);
            kill_pgid(&active_pgid);
            supervisor.abort();
            return Err(e);
        }

        Ok(Self {
            rx,
            active_pgid,
            stopped,
            supervisor: Some(supervisor),
        })
    }

    /// Receive the next event from the streaming CLI.
    pub async fn recv(&mut self) -> Option<StreamEvent> {
        self.rx.recv().await
    }

    /// Explicitly terminate the streaming CLI process group and stop auto-restart.
    pub async fn stop(mut self) -> Result<()> {
        self.stopped.store(true, Ordering::SeqCst);
        kill_pgid(&self.active_pgid);
        if let Some(handle) = self.supervisor.take() {
            handle.abort();
            let _ = handle.await;
        }
        Ok(())
    }
}

async fn run_supervisor(
    spec: StreamSpec,
    tx: mpsc::Sender<StreamEvent>,
    active_pgid: Arc<AtomicI32>,
    stopped: Arc<AtomicBool>,
    init_tx: oneshot::Sender<Result<()>>,
) {
    let mut init_tx = Some(init_tx);
    let mut attempt: u32 = 0;

    loop {
        if stopped.load(Ordering::SeqCst) {
            break;
        }

        let started = Instant::now();
        let mut command = spec.build_command();
        let spawned = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn();

        let mut child = match spawned {
            Ok(c) => c,
            Err(e) => {
                if let Some(first) = init_tx.take() {
                    let _ =
                        first
                            .send(Err(anyhow::Error::new(e)
                                .context("failed to spawn streaming CLI process")));
                    return;
                }
                if !spec.restart_on_exit || stopped.load(Ordering::SeqCst) {
                    let _ = tx.send(StreamEvent::Exited { code: None }).await;
                    return;
                }
                attempt = attempt.saturating_add(1);
                let backoff = compute_backoff(spec.restart_backoff_ms, attempt);
                if tx
                    .send(StreamEvent::Restarting {
                        attempt,
                        backoff_ms: backoff,
                        last_code: None,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(backoff)).await;
                continue;
            }
        };

        if let Some(pid) = child.id() {
            active_pgid.store(pid as i32, Ordering::SeqCst);
        }

        let Some(stdout) = child.stdout.take() else {
            if let Some(first) = init_tx.take() {
                let _ = first.send(Err(anyhow::anyhow!("CLI stdout unavailable")));
            }
            return;
        };
        let Some(stderr) = child.stderr.take() else {
            if let Some(first) = init_tx.take() {
                let _ = first.send(Err(anyhow::anyhow!("CLI stderr unavailable")));
            }
            return;
        };

        let (ready_tx, ready_rx) = if spec.ready_marker.is_some() {
            let (t, r) = oneshot::channel();
            (Some(t), Some(r))
        } else {
            (None, None)
        };
        let marker = spec.ready_marker.clone();

        let stderr_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stderr);
            let mut buf = Vec::new();
            let mut ready_tx = ready_tx;
            loop {
                buf.clear();
                match read_bounded_line(&mut reader, &mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let line = String::from_utf8_lossy(&buf);
                        if let Some(ref expected) = marker
                            && line.contains(expected.as_str())
                            && let Some(rtx) = ready_tx.take()
                        {
                            let _ = rtx.send(());
                        }
                    }
                }
            }
        });

        let out_tx = tx.clone();
        let framing = spec.framing;
        let stdout_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            let mut buf = Vec::new();
            loop {
                buf.clear();
                match read_bounded_line(&mut reader, &mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let line = String::from_utf8_lossy(&buf)
                            .trim_end_matches(&['\r', '\n'][..])
                            .to_owned();
                        if line.is_empty() {
                            continue;
                        }
                        let event = match framing {
                            StreamFraming::Lines => StreamEvent::Line(line),
                            StreamFraming::Ndjson => match serde_json::from_str::<Value>(&line) {
                                Ok(v) => StreamEvent::Json(v),
                                Err(e) => StreamEvent::ParseError {
                                    raw: line,
                                    error: e.to_string(),
                                },
                            },
                        };
                        if out_tx.send(event).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });

        if let Some(first) = init_tx.take() {
            let ready_res = if let Some(ready_rx) = ready_rx {
                match tokio::time::timeout(READY_TIMEOUT, ready_rx).await {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(_)) => Err(anyhow::anyhow!(
                        "streaming CLI exited before emitting ready marker"
                    )),
                    Err(_) => Err(anyhow::anyhow!(
                        "timed out waiting for streaming CLI ready marker on stderr"
                    )),
                }
            } else {
                Ok(())
            };
            let is_err = ready_res.is_err();
            let _ = first.send(ready_res);
            if is_err {
                kill_pgid(&active_pgid);
                stdout_task.abort();
                stderr_task.abort();
                let _ = child.wait().await;
                return;
            }
        } else if let Some(ready_rx) = ready_rx {
            let _ = tokio::time::timeout(READY_TIMEOUT, ready_rx).await;
        }

        let _ = stdout_task.await;
        stderr_task.abort();
        let exit_code = child.wait().await.ok().and_then(|s| s.code());
        active_pgid.store(0, Ordering::SeqCst);

        if stopped.load(Ordering::SeqCst) || tx.is_closed() {
            break;
        }

        if !spec.restart_on_exit {
            let _ = tx.send(StreamEvent::Exited { code: exit_code }).await;
            break;
        }

        if started.elapsed() >= Duration::from_secs(HEALTHY_RESET_SECS) {
            attempt = 0;
        }
        attempt = attempt.saturating_add(1);
        let backoff = compute_backoff(spec.restart_backoff_ms, attempt);
        if tx
            .send(StreamEvent::Restarting {
                attempt,
                backoff_ms: backoff,
                last_code: exit_code,
            })
            .await
            .is_err()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(backoff)).await;
    }
}

fn compute_backoff(base_ms: u64, attempt: u32) -> u64 {
    let base = base_ms.max(50);
    let shift = attempt.saturating_sub(1).min(10);
    base.saturating_mul(1u64 << shift).min(MAX_BACKOFF_MS)
}

fn kill_pgid(active_pgid: &AtomicI32) {
    let pid = active_pgid.swap(0, Ordering::SeqCst);
    if pid > 0 {
        #[cfg(unix)]
        unsafe {
            libc::kill(-pid, libc::SIGKILL);
        }
    }
}

async fn read_bounded_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    out: &mut Vec<u8>,
) -> Result<usize> {
    let mut total = 0;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(total);
        }
        if let Some(pos) = available.iter().position(|b| *b == b'\n') {
            let take = pos + 1;
            ensure!(
                total + take <= MAX_LINE_BYTES,
                "CLI stream line exceeded {} bytes",
                MAX_LINE_BYTES
            );
            out.extend_from_slice(&available[..take]);
            reader.consume(take);
            total += take;
            return Ok(total);
        }
        let len = available.len();
        ensure!(
            total + len <= MAX_LINE_BYTES,
            "CLI stream line exceeded {} bytes",
            MAX_LINE_BYTES
        );
        out.extend_from_slice(available);
        reader.consume(len);
        total += len;
    }
}
