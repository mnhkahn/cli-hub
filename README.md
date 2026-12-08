# cli-hub

一个可嵌入的 **Rust** 基础设施框架，用于：

1. **配置化注册外部 CLI**（如 `lark-cli`、`cyeam-cli`）：统一提供同步调用（`exec` / 声明式 `action`，支持 `optional_args` 条件参数与 `stdin` 传参）与常驻流式事件订阅（`stream`，如 `lark-cli event consume`，内置指数退避 `restart_on_exit` 自动重连）。
2. **Skill Hub（扫描、注册、Symlink 注入与提示词同步）**：自动扫描本机及已注册 CLI 的 `SKILL.md`，按规则通过符号链接（symlink）幂等注入到各系统 Agent 的技能目录，自动识别同目录避免误报冲突，并追踪托管清单防止误删用户文件。
3. **系统 Agent 注册与多协议调度**：内置 **ACP**（Antigravity、Kilo、Cline 等）与 **app-server**（TRAE CLI 2.0）后端，支持通过 `AgentBackend` trait 扩展 OpenCode HTTP / OpenRouter 等自定义后端；内置会话元数据持久化（跨重启恢复保留 `cwd` / `mcp_servers` / `model`）、模型列表与动态切模型（`models` / `set_model`），以及可插拔的权限/提问交互回调（`InteractionHandler`）。

## 架构图

```mermaid
flowchart TB
    subgraph Biz["上层业务系统（如 mr-li）"]
        APP["业务逻辑层<br/>消息路由 / 会话映射 / 业务规则"]
        subgraph Core["嵌入编译：cli-hub-core"]
            CFG["Config & Registry<br/>hub.toml 运行时动态加载"]
            CLIRT["CLI Runtime<br/>exec / action / stream"]
            SKILL["Skill Hub<br/>扫描 / 注册 / Symlink 注入 / Doctor"]
            AGENT["Agent Hub<br/>ACP stdio JSON-RPC / 会话池"]
        end
        APP --> CLIRT
        APP --> SKILL
        APP --> AGENT
        CFG --> CLIRT
        CFG --> SKILL
        CFG --> AGENT
    end

    subgraph Tools["外部 CLI（运行时动态调用）"]
        LARK["lark-cli<br/>IM 消息收发 / event consume"]
        CYEAM["cyeam-cli<br/>业务工具 CLI"]
    end

    subgraph Agents["系统 Agent（ACP 常驻进程）"]
        AGY["Antigravity (agy acp)"]
        KILO["Kilo (kilo acp)"]
        CLINE["Cline (cline --acp)"]
    end

    CLIRT <-->|"exec / NDJSON stream"| LARK
    CLIRT <-->|"exec"| CYEAM

    SKILL -.->|"扫描 SKILL.md"| Tools
    SKILL -.->|"Symlink + 提示词注入"| Agents

    AGENT <-->|"ACP JSON-RPC"| AGY
    AGENT <-->|"ACP JSON-RPC"| KILO
    AGENT <-->|"ACP JSON-RPC"| CLINE

    AGY -.->|"按已注入 Skill 调用"| LARK
    AGY -.->|"按已注入 Skill 调用"| CYEAM
```

### 业务闭环（以 `mr-li` 为例）

```mermaid
sequenceDiagram
    participant U as 飞书用户
    participant L as lark-cli
    participant M as mr-li (嵌入 cli-hub-core)
    participant A as 系统 Agent (ACP)

    Note over M,A: 启动时 cli-hub-core 已将 lark-cli / cyeam-cli 的 Skill 通过 symlink 注入到 Agent 目录
    M->>L: hub.cli().stream("lark", "listen_im")
    U->>L: 发送飞书消息
    L-->>M: 推送 NDJSON 事件
    M->>A: hub.agents().prompt(session_id, text)
    A->>A: 读取已注入的 Skill 与提示词
    A->>L: 执行 lark-cli / cyeam-cli 完成任务
    A-->>M: ACP 流式返回结果
    M->>L: hub.cli().action("lark", "send_message", ...)
    L->>U: 回复飞书用户
```

## 在业务系统（如 `mr-li`）中嵌入使用

在业务项目的 `Cargo.toml` 中直接引入 `cli-hub-core`：

```toml
[dependencies]
cli-hub-core = { path = "../cli-hub/crates/cli-hub-core" }
```

业务代码闭环示例（`lark-cli` 收消息 → ACP 转发给 Agent → Agent 使用已注入的 Skill → `lark-cli` 回复）：

```rust
use cli_hub_core::{
    CliHub,
    agent::SessionOptions,
    cli::stream::StreamEvent,
};
use serde_json::json;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // 1. 加载配置并同步 Skill symlink 到系统 Agent
    let hub = CliHub::from_default_config()?;
    hub.skills().sync(None)?;

    // 2. 创建 ACP Agent 会话
    let session_id = hub
        .agents()
        .create_session("antigravity", SessionOptions::default())
        .await?;

    // 3. 订阅 lark-cli 事件流（consume 输出已扁平化的顶层字段）
    let mut events = hub.cli().stream("lark", "listen_im", json!({})).await?;
    while let Some(StreamEvent::Json(ev)) = events.recv().await {
        let text = ev["content"].as_str().unwrap_or("");
        let message_id = ev["message_id"].as_str().unwrap_or("");
        if text.is_empty() || message_id.is_empty() {
            continue;
        }

        // 4. 交给已注入 Skill 的 Agent 执行
        let reply = hub.agents().prompt(&session_id, text).await?;

        // 5. 通过 lark-cli 回复消息（正文走 stdin，支持幂等键）
        hub.cli()
            .action(
                "lark",
                "reply_message",
                json!({
                    "message_id": message_id,
                    "idempotency_key": message_id,
                    "text": reply,
                }),
            )
            .await?;
    }
    Ok(())
}
```

## 配套命令行工具（`cli-hub`）

```bash
# 生成默认配置 ~/.config/cli-hub/hub.toml
cargo run -p cli-hub -- init

# 全局状态总览 & 配置查看/校验
cargo run -p cli-hub -- status
cargo run -p cli-hub -- config path
cargo run -p cli-hub -- config show          # 支持 --json
cargo run -p cli-hub -- config validate

# 集中升级所有已注册 CLI 并自动重新同步 Skill 软链
cargo run -p cli-hub -- upgrade
cargo run -p cli-hub -- cli update --all     # 仅批量升级 CLI

# 查看已注册 CLI / 执行声明式 Action
cargo run -p cli-hub -- cli list
cargo run -p cli-hub -- cli action lark send_message --params '{"chat_id":"oc_xxx","text":"hi"}'

# 扫描、注入 Skill symlink 与健康检查
cargo run -p cli-hub -- skill list
cargo run -p cli-hub -- skill sync
cargo run -p cli-hub -- skill doctor

# 查看已注册 Agent / 发起一次 ACP 提问
cargo run -p cli-hub -- agent list
cargo run -p cli-hub -- agent prompt kilo "你好，请列出你当前可用的 skills"
```

## 自带 Skill

仓库内提供 [skills/cli-hub/SKILL.md](skills/cli-hub/SKILL.md)，可通过 `cli-hub skill register ./skills/cli-hub` 注册并同步给各系统 Agent，让 Agent 也能直接调用 `cli-hub` 查看配置、同步 Skill 或集中升级 CLI。
