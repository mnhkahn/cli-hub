//! Persistent, bounded NDJSON JSON-RPC 2.0 transport over stdio.

use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, Command},
    sync::{Mutex as AsyncMutex, broadcast, oneshot},
};

const MAX_FRAME: usize = 8 * 1024 * 1024;
pub(crate) const DISCONNECTED_METHOD: &str = "cli-hub/disconnected";

type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<Value>>>>;

/// Managed stdio JSON-RPC 2.0 connection to a child Agent process.
pub struct Rpc {
    input: AsyncMutex<ChildStdin>,
    child: AsyncMutex<Child>,
    pending: Pending,
    events: broadcast::Sender<Value>,
    next: AtomicU64,
    reader: tokio::task::JoinHandle<()>,
    stderr: tokio::task::JoinHandle<()>,
}

impl Drop for Rpc {
    fn drop(&mut self) {
        if let Ok(child) = self.child.try_lock()
            && let Some(pid) = child.id()
        {
            #[cfg(unix)]
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
        self.reader.abort();
        self.stderr.abort();
    }
}

impl Rpc {
    /// Spawn a child process in its own process group and attach NDJSON JSON-RPC readers.
    pub fn spawn(command: &mut Command) -> Result<Arc<Self>> {
        #[cfg(unix)]
        command.process_group(0);

        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("failed to spawn Agent CLI process")?;

        let input = child.stdin.take().context("Agent stdin unavailable")?;
        let output = child.stdout.take().context("Agent stdout unavailable")?;
        let mut errors = child.stderr.take().context("Agent stderr unavailable")?;

        // Drain stderr so the child never blocks on a full pipe buffer.
        let stderr = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            while matches!(errors.read(&mut buf).await, Ok(n) if n > 0) {}
        });

        let pending: Pending = Default::default();
        let waiting = pending.clone();
        let (events, _) = broadcast::channel(1024);
        let notify = events.clone();

        let reader = tokio::spawn(async move {
            let mut output = BufReader::new(output);
            loop {
                let frame = read_frame(&mut output).await;
                let Ok(Some(frame)) = frame else { break };
                let Ok(value) = serde_json::from_slice::<Value>(&frame) else {
                    continue;
                };
                if value.get("method").is_none()
                    && let Some(id) = value["id"].as_u64()
                {
                    if let Some(tx) = waiting.lock().unwrap().remove(&id) {
                        let _ = tx.send(value);
                    }
                } else {
                    let _ = notify.send(value);
                }
            }
            waiting.lock().unwrap().clear();
            let _ = notify.send(json!({ "method": DISCONNECTED_METHOD }));
        });

        Ok(Arc::new(Self {
            input: AsyncMutex::new(input),
            child: AsyncMutex::new(child),
            pending,
            events,
            next: AtomicU64::new(1),
            reader,
            stderr,
        }))
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Value> {
        self.events.subscribe()
    }

    pub async fn alive(&self) -> bool {
        matches!(self.child.lock().await.try_wait(), Ok(None)) && !self.reader.is_finished()
    }

    pub async fn send(&self, value: Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(&value)?;
        ensure!(bytes.len() < MAX_FRAME, "Agent JSON-RPC request too large");
        bytes.push(b'\n');
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut input = self.input.lock().await;
            input.write_all(&bytes).await?;
            input.flush().await
        })
        .await
        .context("Agent stdin write timed out")??;
        Ok(())
    }

    pub async fn request(&self, method: &str, params: Value, timeout: Duration) -> Result<Value> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, tx);
        let result = async {
            self.send(json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params
            }))
            .await?;
            let response = tokio::time::timeout(timeout, rx)
                .await
                .with_context(|| format!("Agent RPC '{method}' timed out"))?
                .with_context(|| format!("Agent disconnected during '{method}'"))?;
            if let Some(error) = response.get("error") {
                let message = error["message"].as_str().unwrap_or("request failed");
                bail!(
                    "Agent error {}: {}",
                    error["code"],
                    message.chars().take(600).collect::<String>()
                );
            }
            response
                .get("result")
                .cloned()
                .context("Agent response missing result")
        }
        .await;
        self.pending.lock().unwrap().remove(&id);
        result
    }

    pub async fn notify(&self, method: &str, params: Value) -> Result<()> {
        self.send(json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params
        }))
        .await
    }

    pub async fn reply(&self, id: Value, result: Value) -> Result<()> {
        self.send(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": result
        }))
        .await
    }

    pub async fn unsupported(&self, id: Value) -> Result<()> {
        self.send(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": "Client capability unavailable" }
        }))
        .await
    }

    pub async fn kill(&self) -> Result<()> {
        let mut child = self.child.lock().await;
        if child.try_wait()?.is_none()
            && let Some(pid) = child.id()
        {
            #[cfg(unix)]
            {
                let status = unsafe { libc::kill(-(pid as i32), libc::SIGKILL) };
                if status != 0
                    && std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
                {
                    return Err(std::io::Error::last_os_error().into());
                }
            }
        }
        let _ = child.wait().await;
        Ok(())
    }
}

async fn read_frame<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Result<Option<Vec<u8>>> {
    let mut frame = Vec::new();
    loop {
        let bytes = reader.fill_buf().await?;
        if bytes.is_empty() {
            if frame.is_empty() {
                return Ok(None);
            }
            return Ok(Some(frame));
        }
        if let Some(pos) = bytes.iter().position(|b| *b == b'\n') {
            ensure!(frame.len() + pos <= MAX_FRAME, "Agent JSON frame too large");
            frame.extend_from_slice(&bytes[..pos]);
            reader.consume(pos + 1);
            if frame.ends_with(b"\r") {
                frame.pop();
            }
            if frame.is_empty() {
                continue;
            }
            return Ok(Some(frame));
        }
        let len = bytes.len();
        ensure!(frame.len() + len <= MAX_FRAME, "Agent JSON frame too large");
        frame.extend_from_slice(bytes);
        reader.consume(len);
    }
}
