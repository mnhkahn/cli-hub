---
name: cli-hub
description: "管理已注册的外部 CLI（lark-cli、cyeam-cli 等）、扫描并 symlink 注入 Skill 与提示词到各系统 Agent，以及统一查看配置、健康检查和集中升级所有 CLI。当用户要查看 cli-hub 配置或状态、集中升级 CLI、同步或排查 Skill 软链、调用已注册 CLI action/stream 或测试 ACP Agent 时使用。"
version: 0.1.0
---

# cli-hub 管理与使用指南

`cli-hub` 统一管理外部 CLI、Skill 符号链接注入与系统 Agent（ACP / app-server）。

默认配置文件路径：`~/.config/cli-hub/hub.toml`（可用 `-c / --config <path>` 指定其他配置）。

## 常用管理命令

### 1. 初始化与配置管理

```bash
# 生成示例配置文件（已有文件时需加 --force）
cli-hub init

# 查看当前配置文件路径
cli-hub config path

# 查看当前生效配置（默认 TOML，加 --json 输出 JSON）
cli-hub config show
cli-hub config show --json

# 校验配置文件语法与字段
cli-hub config validate
```

### 2. 全局状态与集中升级

```bash
# 查看全局状态总览（CLI / Skill / Agent 可用数与异常告警）
cli-hub status
cli-hub status --json

# 一键集中升级所有配置了 update_cmd 的 CLI，并自动重新同步全部 Skill 软链
cli-hub upgrade
cli-hub upgrade --json

# 仅批量升级 CLI（或升级单个 CLI）
cli-hub cli update --all
cli-hub cli update lark
```

### 3. CLI 注册与调用

```bash
# 查看已注册 CLI 及其可执行状态与可用 actions
cli-hub cli list

# 调用声明式 exec action
cli-hub cli action <cli_id> <action_name> --params '{"key":"value"}'

# 订阅声明式 stream action（如 lark-cli event consume）
cli-hub cli stream <cli_id> <action_name> --params '{}'

# 透传原生参数执行
cli-hub cli exec <cli_id> -- <args...>
```

### 4. Skill 扫描、注册、Symlink 注入与排查

```bash
# 扫描并列出所有已发现的 Skill（含所属 CLI 与源路径）
cli-hub skill list

# 手动注册 / 取消注册本地 Skill 目录（需包含 SKILL.md）
cli-hub skill register /path/to/skill-dir --name <skill_name> --cli <cli_id>
cli-hub skill unregister <skill_name>

# 通过符号链接注入 Skill（及可选提示词区块）到各 Agent 目录
cli-hub skill sync
cli-hub skill sync --agent <agent_id>

# 检查失效软链与缺失的 CLI 可执行文件
cli-hub skill doctor
```

### 5. 系统 Agent 检查与测试

```bash
# 列出已注册 Agent、协议与可用状态
cli-hub agent list

# 发起一次临时提问（验证 ACP / app-server 连通性）
cli-hub agent prompt <agent_id> "请列出你当前可用的 skills"
```

## 注意事项

- `cli-hub skill sync` 只会管理由 `cli-hub` 创建的软链（记录在 `state_dir/injected-manifest.json`），不会误删用户手工放置的 Skill；源目录与目标目录相同时自动跳过自链接。
- 执行 `cli-hub upgrade` 前，请确保对应 CLI 在 `hub.toml` 中已配置 `update_cmd`；未配置的 CLI 会自动标记为 `SKIP`。
- 若仓库内直接调试而未安装全局二进制，可将上述 `cli-hub` 替换为 `cargo run -p cli-hub --`。
