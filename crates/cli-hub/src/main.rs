use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use cli_hub_core::{
    CliHub,
    agent::SessionOptions,
    cli::{ExecOptions, stream::StreamEvent},
    config::{HubConfig, expand_path},
};
use serde_json::Value;
use std::path::PathBuf;

const EXAMPLE_CONFIG: &str = include_str!("../../../config.example.toml");

#[derive(Parser)]
#[command(
    name = "cli-hub",
    version,
    about = "CLI Registry, Skill Hub & ACP Agent Orchestrator"
)]
struct Args {
    /// Path to cli-hub TOML configuration file.
    #[arg(short, long, global = true)]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Write an example configuration file (defaults to ~/.config/cli-hub/hub.toml).
    Init {
        /// Overwrite if the config file already exists.
        #[arg(long)]
        force: bool,
    },
    /// Show consolidated management status across CLIs, Skills, Agents, and diagnostics.
    Status {
        /// Output as JSON instead of a human-readable summary.
        #[arg(long)]
        json: bool,
    },
    /// Inspect and validate the active configuration.
    Config {
        #[command(subcommand)]
        cmd: ConfigCmd,
    },
    /// Upgrade all registered CLIs (with `update_cmd`) and re-sync Skills to all Agents.
    Upgrade {
        /// Output full report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Manage and invoke registered external CLIs.
    Cli {
        #[command(subcommand)]
        cmd: CliCmd,
    },
    /// Scan, register, symlink-sync, and diagnose Skills.
    Skill {
        #[command(subcommand)]
        cmd: SkillCmd,
    },
    /// Inspect and invoke registered system Agents via ACP/app-server.
    Agent {
        #[command(subcommand)]
        cmd: AgentCmd,
    },
}

#[derive(Subcommand)]
enum ConfigCmd {
    /// Print the active configuration file path.
    Path,
    /// Print the effective parsed configuration.
    Show {
        /// Output as JSON instead of TOML.
        #[arg(long)]
        json: bool,
    },
    /// Validate the configuration file.
    Validate,
}

#[derive(Subcommand)]
enum CliCmd {
    /// List registered CLIs and availability.
    List,
    /// Execute raw arguments on a registered CLI.
    Exec {
        cli_id: String,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Invoke a declarative `exec` action on a registered CLI.
    Action {
        cli_id: String,
        action: String,
        /// JSON object of template parameters.
        #[arg(long, default_value = "{}")]
        params: String,
    },
    /// Subscribe to a declarative `stream` action and print events as they arrive.
    Stream {
        cli_id: String,
        action: String,
        #[arg(long, default_value = "{}")]
        params: String,
    },
    /// Run the configured `update_cmd` for one CLI or all CLIs (`--all`).
    Update {
        cli_id: Option<String>,
        /// Update all registered CLIs that configure `update_cmd`.
        #[arg(long)]
        all: bool,
    },
}

#[derive(Subcommand)]
enum SkillCmd {
    /// Scan and list all discovered Skills.
    List,
    /// Manually register a local Skill directory containing SKILL.md.
    Register {
        path: PathBuf,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        cli: Option<String>,
    },
    /// Remove a manually registered Skill.
    Unregister { name: String },
    /// Inject discovered Skills into configured Agent targets via symlinks.
    Sync {
        /// Only sync a specific Agent ID.
        #[arg(long)]
        agent: Option<String>,
    },
    /// Check for broken symlinks and missing CLI binaries.
    Doctor,
}

#[derive(Subcommand)]
enum AgentCmd {
    /// List registered system Agents and availability.
    List,
    /// Run a one-shot ACP prompt against a registered Agent.
    Prompt {
        agent_id: String,
        prompt: String,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        cwd: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let args = Args::parse();
    let config_path = args
        .config
        .map(|p| expand_path(&p.to_string_lossy()))
        .unwrap_or_else(HubConfig::default_config_path);

    if let Commands::Init { force } = args.command {
        if config_path.exists() && !force {
            anyhow::bail!(
                "config already exists at {} (use --force to overwrite)",
                config_path.display()
            );
        }
        if let Some(parent) = config_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&config_path, EXAMPLE_CONFIG)?;
        println!("Created example config at {}", config_path.display());
        return Ok(());
    }

    if let Commands::Config {
        cmd: ConfigCmd::Path,
    } = args.command
    {
        println!("{}", config_path.display());
        return Ok(());
    }

    let hub = CliHub::from_file(&config_path)?;

    match args.command {
        Commands::Init { .. } => unreachable!(),
        Commands::Status { json } => {
            let status = hub.status()?;
            if json {
                println!("{}", serde_json::to_string_pretty(&status)?);
            } else {
                println!(
                    "Config : {}",
                    status
                        .config_path
                        .as_deref()
                        .map(|p| p.display().to_string())
                        .unwrap_or_else(|| "<in-memory>".to_string())
                );
                println!("State  : {}", status.state_dir.display());
                let cli_ok = status.clis.iter().filter(|c| c.available).count();
                let agent_ok = status.agents.iter().filter(|a| a.available).count();
                println!("CLIs   : {cli_ok}/{} available", status.clis.len());
                println!("Skills : {} discovered", status.skills_count);
                println!("Agents : {agent_ok}/{} available", status.agents.len());
                if !status.doctor.broken_symlinks.is_empty() {
                    println!("Broken symlinks:");
                    for b in &status.doctor.broken_symlinks {
                        println!("  - {b}");
                    }
                }
                if !status.doctor.missing_cli_bins.is_empty() {
                    println!("Missing CLI binaries:");
                    for m in &status.doctor.missing_cli_bins {
                        println!("  - {m}");
                    }
                }
            }
        }
        Commands::Config { cmd } => match cmd {
            ConfigCmd::Path => unreachable!(),
            ConfigCmd::Show { json } => {
                if json {
                    println!("{}", hub.export_config_json()?);
                } else {
                    print!("{}", hub.export_config_toml()?);
                }
            }
            ConfigCmd::Validate => {
                println!("Config OK: {}", config_path.display());
            }
        },
        Commands::Upgrade { json } => {
            let report = hub.upgrade_all().await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                for r in &report.cli_updates {
                    let tag = if r.skipped {
                        "SKIP"
                    } else if r.success {
                        "OK"
                    } else {
                        "FAIL"
                    };
                    println!("[{tag:<4}] {:<14} {}", r.cli_id, r.message);
                }
                println!(
                    "Skills synced across {} agent(s).",
                    report.skill_sync.agents.len()
                );
            }
            if report.cli_updates.iter().any(|r| !r.success) {
                std::process::exit(1);
            }
        }
        Commands::Cli { cmd } => match cmd {
            CliCmd::List => {
                for c in hub.cli().list() {
                    let status = if c.available { "ok" } else { "missing" };
                    println!(
                        "{:<14} [{:<7}] bin={} actions=[{}] {}",
                        c.id,
                        status,
                        c.bin,
                        c.actions.join(","),
                        c.description
                    );
                }
            }
            CliCmd::Exec { cli_id, args } => {
                let out = hub
                    .cli()
                    .exec(&cli_id, &args, ExecOptions::default())
                    .await?;
                print!("{}", out.stdout);
                if !out.stderr.is_empty() {
                    eprint!("{}", out.stderr);
                }
                if !out.success() {
                    std::process::exit(out.exit_code);
                }
            }
            CliCmd::Action {
                cli_id,
                action,
                params,
            } => {
                let val: Value =
                    serde_json::from_str(&params).context("--params must be valid JSON")?;
                let out = hub.cli().action(&cli_id, &action, val).await?;
                if let Some(ref json) = out.json {
                    println!("{}", serde_json::to_string_pretty(json)?);
                } else {
                    print!("{}", out.stdout);
                }
                if !out.stderr.is_empty() {
                    eprint!("{}", out.stderr);
                }
                if !out.success() {
                    std::process::exit(out.exit_code);
                }
            }
            CliCmd::Stream {
                cli_id,
                action,
                params,
            } => {
                let val: Value =
                    serde_json::from_str(&params).context("--params must be valid JSON")?;
                let mut stream = hub.cli().stream(&cli_id, &action, val).await?;
                while let Some(ev) = stream.recv().await {
                    match ev {
                        StreamEvent::Json(v) => println!("{}", serde_json::to_string(&v)?),
                        StreamEvent::Line(l) => println!("{l}"),
                        StreamEvent::ParseError { raw, error } => {
                            eprintln!("parse error ({error}): {raw}");
                        }
                        StreamEvent::Restarting {
                            attempt,
                            backoff_ms,
                            last_code,
                        } => {
                            eprintln!(
                                "stream exited ({last_code:?}), restarting attempt #{attempt} in {backoff_ms}ms..."
                            );
                        }
                        StreamEvent::Exited { code } => {
                            eprintln!("stream exited: {code:?}");
                            break;
                        }
                    }
                }
            }
            CliCmd::Update { cli_id, all } => {
                if all {
                    let results = hub.cli().update_all().await;
                    let mut any_failed = false;
                    for r in results {
                        let tag = if r.skipped {
                            "SKIP"
                        } else if r.success {
                            "OK"
                        } else {
                            any_failed = true;
                            "FAIL"
                        };
                        println!("[{tag:<4}] {:<14} {}", r.cli_id, r.message);
                    }
                    if any_failed {
                        std::process::exit(1);
                    }
                } else {
                    let id = cli_id.context("specify <cli_id> or pass --all")?;
                    let out = hub.cli().update(&id).await?;
                    print!("{}", out.stdout);
                    if !out.stderr.is_empty() {
                        eprint!("{}", out.stderr);
                    }
                    if !out.success() {
                        std::process::exit(out.exit_code);
                    }
                }
            }
        },
        Commands::Skill { cmd } => match cmd {
            SkillCmd::List => {
                let skills = hub.skills().scan()?;
                if skills.is_empty() {
                    println!("No skills discovered.");
                } else {
                    for s in skills {
                        let owner = s.owner_cli.as_deref().unwrap_or("-");
                        println!(
                            "{:<24} cli={:<10} dir={} {}",
                            s.name,
                            owner,
                            s.source_dir.display(),
                            s.description
                        );
                    }
                }
            }
            SkillCmd::Register { path, name, cli } => {
                let rec = hub
                    .skills()
                    .register(&path, name.as_deref(), cli.as_deref())?;
                println!(
                    "Registered skill '{}' from {}",
                    rec.name,
                    rec.source_dir.display()
                );
            }
            SkillCmd::Unregister { name } => {
                if hub.skills().unregister(&name)? {
                    println!("Unregistered skill '{name}'");
                } else {
                    println!("Skill '{name}' was not manually registered");
                }
            }
            SkillCmd::Sync { agent } => {
                let report = hub.skills().sync(agent.as_deref())?;
                println!("{}", serde_json::to_string_pretty(&report)?);
            }
            SkillCmd::Doctor => {
                let report = hub.skills().doctor()?;
                println!("{}", serde_json::to_string_pretty(&report)?);
            }
        },
        Commands::Agent { cmd } => match cmd {
            AgentCmd::List => {
                println!("{}", hub.agents().diagnostics());
            }
            AgentCmd::Prompt {
                agent_id,
                prompt,
                model,
                cwd,
            } => {
                let sid = hub
                    .agents()
                    .create_session(
                        &agent_id,
                        SessionOptions {
                            cwd,
                            model,
                            mcp_servers: Vec::new(),
                        },
                    )
                    .await?;
                let reply = hub.agents().prompt(&sid, &prompt).await?;
                println!("{reply}");
                hub.agents().close_session(&sid).await?;
            }
        },
    }

    Ok(())
}
