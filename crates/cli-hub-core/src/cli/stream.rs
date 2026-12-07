//! Managed streaming subprocess for long-running CLI event consumers (e.g. `lark-cli event consume`).

use crate::config::StreamFraming;
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    sync::{Mutex as AsyncMutex, mpsc, oneshot},
};

const MAX_LINE_BYTES: usize = 8 * 1024 * 1024;
const READY_TIMEOUT: Duration = Duration::from_secs(15);

/// Event emitted by a [`CliStream`].
#[derive(Debug, Clone)]
pub enum StreamEvent {
    /// Parsed JSON object (when `framing = "ndjson"`).
    Json(Value),
    /// Raw text line (when `framing = "lines"`).
    Line(String),
    /// Non-fatal parse error on a line in NDJSON mode.
    ParseError { raw: String, error: String },
    /// Process exited.
    Exited { code: Option<i32> },
}

/// Handle to a running streaming CLI process.
///
/// Dropping this handle kills the entire subprocess group cleanly.
pub struct CliStream {
    child: AsyncMutex<Child>,
    rx: mpsc::Receiver<StreamEvent>,
    stdout_task: tokio::task::JoinHandle<()>,
    stderr_task: tokio::task::JoinHandle<()>,
}

impl Drop for CliStream {
    fn drop(&mut self) {
        if let Ok(child) = self.child.try_lock()
            && let Some(pid) = child.id()
        {
            #[cfg(unix)]
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
        self.stdout_task.abort();
        self.stderr_task.abort();
    }
}

impl CliStream {
    pub(crate) async fn spawn(
        command: &mut Command,
        framing: StreamFraming,
        ready_marker: Option<&str>,
    ) -> Result<Self> {
        #[cfg(unix)]
        command.process_group(0);

        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("failed to spawn streaming CLI process")?;

        let stdout = child.stdout.take().context("CLI stdout unavailable")?;
        let stderr = child.stderr.take().context("CLI stderr unavailable")?;

        let (tx, rx) = mpsc::channel(256);
        let (ready_tx, ready_rx) = if ready_marker.is_some() {
            let (t, r) = oneshot::channel();
            (Some(t), Some(r))
        } else {
            (None, None)
        };
        let marker = ready_marker.map(str::to_owned);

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
                            && let Some(tx) = ready_tx.take()
                        {
                            let _ = tx.send(());
                        }
                    }
                }
            }
        });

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
                        if tx.send(event).await.is_err() {
                            break;
                        }
                    }
                }
            }
            let _ = tx.send(StreamEvent::Exited { code: None }).await;
        });

        let stream = Self {
            child: AsyncMutex::new(child),
            rx,
            stdout_task,
            stderr_task,
        };

        if let Some(ready_rx) = ready_rx {
            tokio::time::timeout(READY_TIMEOUT, ready_rx)
                .await
                .context("timed out waiting for streaming CLI ready marker on stderr")?
                .context("streaming CLI exited before emitting ready marker")?;
        }

        Ok(stream)
    }

    /// Receive the next event from the streaming CLI.
    pub async fn recv(&mut self) -> Option<StreamEvent> {
        self.rx.recv().await
    }

    /// Explicitly terminate the streaming CLI process group and wait for exit.
    pub async fn stop(self) -> Result<()> {
        let mut child = self.child.lock().await;
        if child.try_wait()?.is_none()
            && let Some(pid) = child.id()
        {
            #[cfg(unix)]
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
        let _ = child.wait().await;
        self.stdout_task.abort();
        self.stderr_task.abort();
        Ok(())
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
