//! Managed streaming subprocess for long-running CLI event consumers (e.g. `lark-cli event consume`).
//!
//! Keeps `stdin` open (`Stdio::piped()`) for the lifetime of the child process so CLIs that treat
//! stdin EOF as a shutdown signal (such as `lark-cli event consume`) stay running until stopped.
//! On `stop()`, closes `stdin`, sends `SIGTERM` to the process group, waits briefly for graceful
//! shutdown (allowing server-side subscription cleanup), and only falls back to `SIGKILL` if needed.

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
    process::{Child, ChildStdin, Command},
    sync::{mpsc, oneshot, watch},
};

const MAX_LINE_BYTES: usize = 8 * 1024 * 1024;
const READY_TIMEOUT: Duration = Duration::from_secs(15);
const GRACEFUL_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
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
/// Call [`CliStream::stop`] for graceful shutdown (stdin EOF + `SIGTERM` + bounded wait).
/// Dropping this handle also signals graceful termination and aborts the supervisor.
pub struct CliStream {
    rx: mpsc::Receiver<StreamEvent>,
    active_pgid: Arc<AtomicI32>,
    stopped: Arc<AtomicBool>,
    stop_tx: watch::Sender<bool>,
    supervisor: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for CliStream {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        let _ = self.stop_tx.send(true);
        // Send SIGTERM (not SIGKILL) on Drop so subscription-based CLIs can clean up.
        signal_pgid(&self.active_pgid, false);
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
        let (stop_tx, stop_rx) = watch::channel(false);

        let (init_tx, init_rx) = oneshot::channel::<Result<()>>();

        let sup_pgid = active_pgid.clone();
        let sup_stopped = stopped.clone();
        let supervisor = tokio::spawn(async move {
            run_supervisor(spec, tx, sup_pgid, sup_stopped, stop_rx, init_tx).await;
        });

        let init_result = init_rx
            .await
            .context("streaming CLI supervisor terminated during startup")?;
        if let Err(e) = init_result {
            stopped.store(true, Ordering::SeqCst);
            let _ = stop_tx.send(true);
            let _ = supervisor.await;
            return Err(e);
        }

        Ok(Self {
            rx,
            active_pgid,
            stopped,
            stop_tx,
            supervisor: Some(supervisor),
        })
    }

    /// Receive the next event from the streaming CLI.
    pub async fn recv(&mut self) -> Option<StreamEvent> {
        self.rx.recv().await
    }

    /// Gracefully stop the streaming CLI (closes stdin, sends `SIGTERM`, falls back to `SIGKILL`
    /// after a short grace period) and awaits supervisor & reader task cleanup.
    pub async fn stop(mut self) -> Result<()> {
        self.stopped.store(true, Ordering::SeqCst);
        let _ = self.stop_tx.send(true);
        if let Some(handle) = self.supervisor.take() {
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
    mut stop_rx: watch::Receiver<bool>,
    init_tx: oneshot::Sender<Result<()>>,
) {
    let mut init_tx = Some(init_tx);
    let mut attempt: u32 = 0;

    loop {
        if stopped.load(Ordering::SeqCst) || *stop_rx.borrow() {
            break;
        }

        let started = Instant::now();
        let mut command = spec.build_command();
        // Keep stdin piped and open: CLIs like `lark-cli event consume` treat stdin EOF as exit.
        let spawned = command
            .stdin(Stdio::piped())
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
                if !wait_backoff(&spec, &tx, &mut attempt, None, &mut stop_rx).await {
                    return;
                }
                continue;
            }
        };

        if let Some(pid) = child.id() {
            active_pgid.store(pid as i32, Ordering::SeqCst);
        }

        // Hold stdin open until graceful shutdown or child exit.
        let child_stdin: Option<ChildStdin> = child.stdin.take();

        let Some(stdout) = child.stdout.take() else {
            if let Some(first) = init_tx.take() {
                let _ = first.send(Err(anyhow::anyhow!("CLI stdout unavailable")));
            }
            graceful_terminate(&mut child, child_stdin, &active_pgid).await;
            return;
        };
        let Some(stderr) = child.stderr.take() else {
            if let Some(first) = init_tx.take() {
                let _ = first.send(Err(anyhow::anyhow!("CLI stderr unavailable")));
            }
            graceful_terminate(&mut child, child_stdin, &active_pgid).await;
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

        // Wait for ready marker on BOTH initial launch and restarts.
        if let Some(ready_rx) = ready_rx {
            let ready_res = tokio::select! {
                res = tokio::time::timeout(READY_TIMEOUT, ready_rx) => match res {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(_)) => Err(anyhow::anyhow!(
                        "streaming CLI exited before emitting ready marker"
                    )),
                    Err(_) => Err(anyhow::anyhow!(
                        "timed out waiting for streaming CLI ready marker on stderr"
                    )),
                },
                _ = stop_rx.changed() => Err(anyhow::anyhow!("streaming CLI stopped during startup")),
            };

            if let Some(first) = init_tx.take() {
                let is_err = ready_res.is_err();
                let _ = first.send(ready_res);
                if is_err {
                    graceful_terminate(&mut child, child_stdin, &active_pgid).await;
                    let _ = stdout_task.await;
                    let _ = stderr_task.await;
                    return;
                }
            } else if ready_res.is_err() {
                // Reconnected instance failed to become ready: terminate and retry with backoff.
                graceful_terminate(&mut child, child_stdin, &active_pgid).await;
                let _ = stdout_task.await;
                let _ = stderr_task.await;
                if stopped.load(Ordering::SeqCst) || *stop_rx.borrow() || !spec.restart_on_exit {
                    let _ = tx.send(StreamEvent::Exited { code: None }).await;
                    return;
                }
                if !wait_backoff(&spec, &tx, &mut attempt, None, &mut stop_rx).await {
                    return;
                }
                continue;
            }
        } else if let Some(first) = init_tx.take() {
            let _ = first.send(Ok(()));
        }

        // Supervise running child until it exits naturally or stop is requested.
        let mut stdout_task = stdout_task;
        let exit_code = tokio::select! {
            _ = &mut stdout_task => {
                drop(child_stdin);
                let _ = stderr_task.await;
                let code = child.wait().await.ok().and_then(|s| s.code());
                active_pgid.store(0, Ordering::SeqCst);
                code
            }
            _ = stop_rx.changed() => {
                graceful_terminate(&mut child, child_stdin, &active_pgid).await;
                let _ = stdout_task.await;
                let _ = stderr_task.await;
                return;
            }
        };

        if stopped.load(Ordering::SeqCst) || *stop_rx.borrow() || tx.is_closed() {
            break;
        }

        if !spec.restart_on_exit {
            let _ = tx.send(StreamEvent::Exited { code: exit_code }).await;
            break;
        }

        if started.elapsed() >= Duration::from_secs(HEALTHY_RESET_SECS) {
            attempt = 0;
        }
        if !wait_backoff(&spec, &tx, &mut attempt, exit_code, &mut stop_rx).await {
            break;
        }
    }
}

async fn wait_backoff(
    spec: &StreamSpec,
    tx: &mpsc::Sender<StreamEvent>,
    attempt: &mut u32,
    last_code: Option<i32>,
    stop_rx: &mut watch::Receiver<bool>,
) -> bool {
    *attempt = attempt.saturating_add(1);
    let backoff = compute_backoff(spec.restart_backoff_ms, *attempt);
    if tx
        .send(StreamEvent::Restarting {
            attempt: *attempt,
            backoff_ms: backoff,
            last_code,
        })
        .await
        .is_err()
    {
        return false;
    }
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_millis(backoff)) => true,
        _ = stop_rx.changed() => false,
    }
}

/// Gracefully stop child: close stdin (EOF), send SIGTERM, wait up to 2s, then SIGKILL fallback.
async fn graceful_terminate(
    child: &mut Child,
    child_stdin: Option<ChildStdin>,
    active_pgid: &AtomicI32,
) {
    // 1. Close stdin first (triggers graceful exit on CLIs like `lark-cli event consume`).
    drop(child_stdin);
    // 2. Send SIGTERM to the process group.
    signal_pgid(active_pgid, false);
    // 3. Wait briefly for graceful exit before escalating to SIGKILL.
    if tokio::time::timeout(GRACEFUL_SHUTDOWN_TIMEOUT, child.wait())
        .await
        .is_err()
    {
        signal_pgid(active_pgid, true);
        let _ = child.wait().await;
    }
    active_pgid.store(0, Ordering::SeqCst);
}

fn compute_backoff(base_ms: u64, attempt: u32) -> u64 {
    let base = base_ms.max(50);
    let shift = attempt.saturating_sub(1).min(10);
    base.saturating_mul(1u64 << shift).min(MAX_BACKOFF_MS)
}

fn signal_pgid(active_pgid: &AtomicI32, force_kill: bool) {
    let pid = active_pgid.load(Ordering::SeqCst);
    if pid > 0 {
        #[cfg(unix)]
        unsafe {
            let sig = if force_kill {
                libc::SIGKILL
            } else {
                libc::SIGTERM
            };
            libc::kill(-pid, sig);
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
