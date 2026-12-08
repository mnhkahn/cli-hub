//! Skill Hub: local scanning, manual registration, symlink injection, prompt block syncing, and diagnostics.

pub mod parser;

use crate::config::{
    ConflictPolicy, HubConfig, ensure_safe_name, expand_path, is_executable_available,
    matches_pattern,
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
};

const MANIFEST_FILE: &str = "injected-manifest.json";
const REGISTRY_FILE: &str = "skills-registry.json";
const PROMPT_BEGIN: &str = "<!-- cli-hub:begin -->";
const PROMPT_END: &str = "<!-- cli-hub:end -->";

/// A discovered or manually registered Skill.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillRecord {
    pub name: String,
    pub description: String,
    pub version: Option<String>,
    pub source_dir: PathBuf,
    pub skill_md: PathBuf,
    pub owner_cli: Option<String>,
    pub registered_manually: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ManualRegistry {
    skills: BTreeMap<String, ManualSkillEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ManualSkillEntry {
    source_dir: PathBuf,
    owner_cli: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct InjectedManifest {
    /// agent_id -> skill_name -> symlink path
    agents: BTreeMap<String, BTreeMap<String, PathBuf>>,
}

/// Report returned by [`SkillHub::sync`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SyncReport {
    pub agents: Vec<AgentSyncReport>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AgentSyncReport {
    pub agent_id: String,
    pub skills_target: Option<PathBuf>,
    pub created: Vec<String>,
    pub updated: Vec<String>,
    pub unchanged: Vec<String>,
    pub removed: Vec<String>,
    pub conflicts: Vec<String>,
    pub prompt_updated: Option<PathBuf>,
}

/// Report returned by [`SkillHub::doctor`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DoctorReport {
    pub total_skills: usize,
    pub broken_symlinks: Vec<String>,
    pub missing_cli_bins: Vec<String>,
    pub warnings: Vec<String>,
}

/// Manager for Skill discovery, registration, symlink injection, and diagnostics.
#[derive(Clone)]
pub struct SkillHub {
    cfg: Arc<HubConfig>,
}

impl SkillHub {
    pub fn new(cfg: Arc<HubConfig>) -> Self {
        Self { cfg }
    }

    fn state_dir(&self) -> PathBuf {
        self.cfg.state_dir()
    }

    fn manifest_path(&self) -> PathBuf {
        self.state_dir().join(MANIFEST_FILE)
    }

    fn registry_path(&self) -> PathBuf {
        self.state_dir().join(REGISTRY_FILE)
    }

    /// Register a local Skill directory manually so it is always included in `scan()` and `sync()`.
    pub fn register(
        &self,
        source_dir: impl AsRef<Path>,
        name_override: Option<&str>,
        owner_cli: Option<&str>,
    ) -> Result<SkillRecord> {
        let canonical = std::fs::canonicalize(source_dir.as_ref()).with_context(|| {
            format!(
                "skill directory does not exist: {}",
                source_dir.as_ref().display()
            )
        })?;
        let skill_md = canonical.join("SKILL.md");
        ensure!(
            skill_md.is_file(),
            "directory '{}' does not contain SKILL.md",
            canonical.display()
        );
        let meta = parser::parse_skill_md(&skill_md)?;
        let name = match name_override {
            Some(n) => n.to_string(),
            None => meta
                .name
                .or_else(|| {
                    canonical
                        .file_name()
                        .map(|f| f.to_string_lossy().into_owned())
                })
                .context("cannot determine skill name")?,
        };
        ensure_safe_name(&name)?;

        let mut reg = self.load_registry()?;
        reg.skills.insert(
            name.clone(),
            ManualSkillEntry {
                source_dir: canonical.clone(),
                owner_cli: owner_cli.map(str::to_owned),
            },
        );
        self.save_registry(&reg)?;

        Ok(SkillRecord {
            name,
            description: meta.description.unwrap_or_default(),
            version: meta.version,
            source_dir: canonical,
            skill_md,
            owner_cli: owner_cli.map(str::to_owned),
            registered_manually: true,
        })
    }

    /// Remove a manually registered Skill from the hub registry.
    pub fn unregister(&self, name: &str) -> Result<bool> {
        let mut reg = self.load_registry()?;
        let removed = reg.skills.remove(name).is_some();
        if removed {
            self.save_registry(&reg)?;
        }
        Ok(removed)
    }

    /// Scan all configured CLI `skills_dirs`, global `skills.scan_dirs`, and manual registrations.
    pub fn scan(&self) -> Result<Vec<SkillRecord>> {
        let mut by_name: BTreeMap<String, SkillRecord> = BTreeMap::new();

        // 1. Scan CLI-owned skill directories.
        for (cli_id, cli_cfg) in &self.cfg.clis {
            for raw_dir in &cli_cfg.skills_dirs {
                let dir = expand_path(raw_dir);
                if !dir.exists() {
                    continue;
                }
                for mut rec in scan_directory(&dir, Some(cli_id.as_str()))? {
                    if !cli_cfg.skill_filter.is_empty()
                        && !cli_cfg
                            .skill_filter
                            .iter()
                            .any(|pat| matches_pattern(pat, &rec.name))
                    {
                        continue;
                    }
                    rec.owner_cli = Some(cli_id.clone());
                    by_name.entry(rec.name.clone()).or_insert(rec);
                }
            }
        }

        // 2. Scan global skill directories.
        for raw_dir in &self.cfg.skills.scan_dirs {
            let dir = expand_path(raw_dir);
            if !dir.exists() {
                continue;
            }
            for rec in scan_directory(&dir, None)? {
                by_name.entry(rec.name.clone()).or_insert(rec);
            }
        }

        // 3. Overlay manually registered skills (highest precedence).
        let reg = self.load_registry()?;
        for (name, entry) in reg.skills {
            let skill_md = entry.source_dir.join("SKILL.md");
            if !skill_md.is_file() {
                continue;
            }
            let meta = parser::parse_skill_md(&skill_md).unwrap_or_default();
            by_name.insert(
                name.clone(),
                SkillRecord {
                    name,
                    description: meta.description.unwrap_or_default(),
                    version: meta.version,
                    source_dir: entry.source_dir,
                    skill_md,
                    owner_cli: entry.owner_cli,
                    registered_manually: true,
                },
            );
        }

        Ok(by_name.into_values().collect())
    }

    /// Inject discovered skills into configured Agents via symlinks and optional prompt blocks.
    pub fn sync(&self, agent_filter: Option<&str>) -> Result<SyncReport> {
        let skills = self.scan()?;
        let mut manifest = self.load_manifest()?;
        let mut report = SyncReport::default();

        for (agent_id, agent_cfg) in &self.cfg.agents {
            if let Some(target_id) = agent_filter
                && target_id != agent_id
            {
                continue;
            }

            let selected: Vec<&SkillRecord> = skills
                .iter()
                .filter(|s| {
                    agent_cfg
                        .inject_skills
                        .iter()
                        .any(|pat| matches_pattern(pat, &s.name))
                })
                .collect();

            let mut agent_report = AgentSyncReport {
                agent_id: agent_id.clone(),
                ..Default::default()
            };

            if let Some(raw_target) = &agent_cfg.skills_target {
                let target_root = expand_path(raw_target);
                std::fs::create_dir_all(&target_root).with_context(|| {
                    format!(
                        "failed to create skills_target directory: {}",
                        target_root.display()
                    )
                })?;
                agent_report.skills_target = Some(target_root.clone());

                let managed = manifest.agents.entry(agent_id.clone()).or_default();
                let mut desired_names = BTreeSet::new();

                for skill in &selected {
                    ensure_safe_name(&skill.name)?;
                    desired_names.insert(skill.name.clone());
                    let link_path = target_root.join(&skill.name);
                    let was_managed = managed.contains_key(&skill.name);

                    // If the skill already lives directly at the target path (e.g. a CLI's
                    // skills_dir is the same directory as an Agent's skills_target), never
                    // treat it as a conflict or register it as a managed symlink.
                    if paths_equivalent(&link_path, &skill.source_dir)
                        && !std::fs::symlink_metadata(&link_path)
                            .is_ok_and(|m| m.file_type().is_symlink())
                    {
                        managed.remove(&skill.name);
                        agent_report.unchanged.push(skill.name.clone());
                        continue;
                    }

                    match std::fs::symlink_metadata(&link_path) {
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            create_dir_symlink(&skill.source_dir, &link_path)?;
                            managed.insert(skill.name.clone(), link_path);
                            agent_report.created.push(skill.name.clone());
                        }
                        Ok(meta) => {
                            let is_symlink = meta.file_type().is_symlink();
                            if is_symlink {
                                let current_target = std::fs::read_link(&link_path)?;
                                if paths_equivalent(&current_target, &skill.source_dir) {
                                    managed.insert(skill.name.clone(), link_path);
                                    agent_report.unchanged.push(skill.name.clone());
                                } else if was_managed {
                                    std::fs::remove_file(&link_path)?;
                                    create_dir_symlink(&skill.source_dir, &link_path)?;
                                    managed.insert(skill.name.clone(), link_path);
                                    agent_report.updated.push(skill.name.clone());
                                } else {
                                    handle_conflict(
                                        self.cfg.skills.conflict_policy,
                                        &skill.name,
                                        &skill.source_dir,
                                        &link_path,
                                        managed,
                                        &mut agent_report,
                                    )?;
                                }
                            } else {
                                handle_conflict(
                                    self.cfg.skills.conflict_policy,
                                    &skill.name,
                                    &skill.source_dir,
                                    &link_path,
                                    managed,
                                    &mut agent_report,
                                )?;
                            }
                        }
                        Err(e) => return Err(e.into()),
                    }
                }

                // Clean up stale managed symlinks removed from desired set.
                let stale: Vec<String> = managed
                    .keys()
                    .filter(|name| !desired_names.contains(*name))
                    .cloned()
                    .collect();
                for name in stale {
                    if let Some(old_link) = managed.remove(&name)
                        && let Ok(meta) = std::fs::symlink_metadata(&old_link)
                        && meta.file_type().is_symlink()
                    {
                        let _ = std::fs::remove_file(&old_link);
                        agent_report.removed.push(name);
                    }
                }
            }

            if let Some(raw_prompt_target) = &agent_cfg.prompt_target {
                let prompt_path = expand_path(raw_prompt_target);
                let block = self.render_prompt_block(&selected)?;
                upsert_prompt_block(&prompt_path, &block)?;
                agent_report.prompt_updated = Some(prompt_path);
            }

            report.agents.push(agent_report);
        }

        self.save_manifest(&manifest)?;
        Ok(report)
    }

    /// Render the full `SKILL.md` contents of all matching discovered skills into a single
    /// inline prompt string (useful for read-only / locked-down Agents that do not read symlinks).
    pub fn render_inline_prompt(&self, filter: &[String]) -> Result<String> {
        let skills = self.scan()?;
        let mut sections = Vec::new();
        for s in skills {
            if !filter.is_empty() && !filter.iter().any(|pat| matches_pattern(pat, &s.name)) {
                continue;
            }
            let body = std::fs::read_to_string(&s.skill_md)
                .with_context(|| format!("failed to read {}", s.skill_md.display()))?;
            let trimmed = body.trim();
            if !trimmed.is_empty() {
                sections.push(format!(
                    "<skill name=\"{}\">\n{}\n</skill>",
                    s.name, trimmed
                ));
            }
        }
        Ok(sections.join("\n\n"))
    }

    /// Inspect managed symlinks, CLI binaries, and Skill directories for issues.
    pub fn doctor(&self) -> Result<DoctorReport> {
        let skills = self.scan()?;
        let manifest = self.load_manifest()?;
        let mut report = DoctorReport {
            total_skills: skills.len(),
            ..Default::default()
        };

        for (cli_id, cli_cfg) in &self.cfg.clis {
            if !is_executable_available(&cli_cfg.bin) {
                report
                    .missing_cli_bins
                    .push(format!("{cli_id} ({})", cli_cfg.bin));
            }
        }

        for (agent_id, links) in &manifest.agents {
            for (skill_name, link_path) in links {
                match std::fs::symlink_metadata(link_path) {
                    Err(_) => {
                        report.broken_symlinks.push(format!(
                            "{agent_id}/{skill_name}: missing symlink {}",
                            link_path.display()
                        ));
                    }
                    Ok(meta) if !meta.file_type().is_symlink() => {
                        report.warnings.push(format!(
                            "{agent_id}/{skill_name}: path is no longer a symlink ({})",
                            link_path.display()
                        ));
                    }
                    Ok(_) => {
                        if !link_path.join("SKILL.md").is_file() {
                            report.broken_symlinks.push(format!(
                                "{agent_id}/{skill_name}: target missing SKILL.md ({})",
                                link_path.display()
                            ));
                        }
                    }
                }
            }
        }

        Ok(report)
    }

    fn render_prompt_block(&self, skills: &[&SkillRecord]) -> Result<String> {
        let mut out = String::new();
        out.push_str(PROMPT_BEGIN);
        out.push_str("\n## cli-hub Managed Skills & Prompts\n\n");
        if skills.is_empty() {
            out.push_str("_No skills injected._\n");
        } else {
            out.push_str("Available skills injected by `cli-hub`:\n\n");
            for s in skills {
                if s.description.is_empty() {
                    out.push_str(&format!("- **{}**\n", s.name));
                } else {
                    out.push_str(&format!("- **{}**: {}\n", s.name, s.description));
                }
            }
        }

        for raw_dir in &self.cfg.skills.prompt_dirs {
            let dir = expand_path(raw_dir);
            if !dir.is_dir() {
                continue;
            }
            let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)?
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("md"))
                .collect();
            files.sort();
            for file in files {
                let text = std::fs::read_to_string(&file)?;
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    out.push('\n');
                    out.push_str(trimmed);
                    out.push('\n');
                }
            }
        }

        out.push_str(PROMPT_END);
        Ok(out)
    }

    fn load_manifest(&self) -> Result<InjectedManifest> {
        let path = self.manifest_path();
        if !path.is_file() {
            return Ok(InjectedManifest::default());
        }
        let raw = std::fs::read_to_string(&path)?;
        Ok(serde_json::from_str(&raw).unwrap_or_default())
    }

    fn save_manifest(&self, manifest: &InjectedManifest) -> Result<()> {
        std::fs::create_dir_all(self.state_dir())?;
        let data = serde_json::to_vec_pretty(manifest)?;
        std::fs::write(self.manifest_path(), data)?;
        Ok(())
    }

    fn load_registry(&self) -> Result<ManualRegistry> {
        let path = self.registry_path();
        if !path.is_file() {
            return Ok(ManualRegistry::default());
        }
        let raw = std::fs::read_to_string(&path)?;
        Ok(serde_json::from_str(&raw).unwrap_or_default())
    }

    fn save_registry(&self, registry: &ManualRegistry) -> Result<()> {
        std::fs::create_dir_all(self.state_dir())?;
        let data = serde_json::to_vec_pretty(registry)?;
        std::fs::write(self.registry_path(), data)?;
        Ok(())
    }
}

fn scan_directory(dir: &Path, owner_cli: Option<&str>) -> Result<Vec<SkillRecord>> {
    let mut results = Vec::new();
    let direct_md = dir.join("SKILL.md");
    if direct_md.is_file() {
        if let Ok(rec) = load_skill_dir(dir, owner_cli) {
            results.push(rec);
        }
        return Ok(results);
    }

    if !dir.is_dir() {
        return Ok(results);
    }

    let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .collect();
    entries.sort();

    for entry in entries {
        if entry.join("SKILL.md").is_file()
            && let Ok(rec) = load_skill_dir(&entry, owner_cli)
        {
            results.push(rec);
        }
    }
    Ok(results)
}

fn load_skill_dir(dir: &Path, owner_cli: Option<&str>) -> Result<SkillRecord> {
    let canonical = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    let skill_md = canonical.join("SKILL.md");
    let meta = parser::parse_skill_md(&skill_md)?;
    let name = meta
        .name
        .or_else(|| dir.file_name().map(|f| f.to_string_lossy().into_owned()))
        .context("skill directory missing name")?;
    ensure_safe_name(&name)?;
    Ok(SkillRecord {
        name,
        description: meta.description.unwrap_or_default(),
        version: meta.version,
        source_dir: canonical,
        skill_md,
        owner_cli: owner_cli.map(str::to_owned),
        registered_manually: false,
    })
}

fn handle_conflict(
    policy: ConflictPolicy,
    skill_name: &str,
    source_dir: &Path,
    link_path: &Path,
    managed: &mut BTreeMap<String, PathBuf>,
    report: &mut AgentSyncReport,
) -> Result<()> {
    match policy {
        ConflictPolicy::Skip => {
            report.conflicts.push(format!(
                "{skill_name}: unmanaged path exists at {}",
                link_path.display()
            ));
        }
        ConflictPolicy::Backup => {
            let backup = link_path.with_extension("cli-hub-backup");
            if backup.exists() {
                let _ = std::fs::remove_dir_all(&backup);
                let _ = std::fs::remove_file(&backup);
            }
            std::fs::rename(link_path, &backup)?;
            create_dir_symlink(source_dir, link_path)?;
            managed.insert(skill_name.to_string(), link_path.to_path_buf());
            report.updated.push(skill_name.to_string());
        }
    }
    Ok(())
}

fn paths_equivalent(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => false,
    }
}

fn create_dir_symlink(src: &Path, dst: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(src, dst).with_context(|| {
            format!(
                "failed to create symlink {} -> {}",
                dst.display(),
                src.display()
            )
        })?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        std::os::windows::fs::symlink_dir(src, dst).with_context(|| {
            format!(
                "failed to create symlink {} -> {}",
                dst.display(),
                src.display()
            )
        })?;
        Ok(())
    }
}

fn upsert_prompt_block(path: &Path, block: &str) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let existing = if path.is_file() {
        std::fs::read_to_string(path)?
    } else {
        String::new()
    };

    let updated = if let (Some(start), Some(end)) =
        (existing.find(PROMPT_BEGIN), existing.find(PROMPT_END))
        && start < end
    {
        let after_end = end + PROMPT_END.len();
        format!("{}{}{}", &existing[..start], block, &existing[after_end..])
    } else if existing.trim().is_empty() {
        format!("{block}\n")
    } else {
        format!("{}\n\n{block}\n", existing.trim_end())
    };

    std::fs::write(path, updated)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn scans_injects_symlinks_handles_conflicts_and_prompt_block() {
        let tmp = TempDir::new().unwrap();
        let skills_src = tmp.path().join("src_skills");
        let lark_im = skills_src.join("lark-im");
        let other_skill = skills_src.join("other-tool");
        std::fs::create_dir_all(&lark_im).unwrap();
        std::fs::create_dir_all(&other_skill).unwrap();
        std::fs::write(
            lark_im.join("SKILL.md"),
            "---\nname: lark-im\ndescription: Feishu IM skill\n---\n# lark-im\n",
        )
        .unwrap();
        std::fs::write(
            other_skill.join("SKILL.md"),
            "---\nname: other-tool\ndescription: Other\n---\n",
        )
        .unwrap();

        let agent_target = tmp.path().join("agent_skills");
        std::fs::create_dir_all(&agent_target).unwrap();
        // Pre-existing unmanaged directory with conflicting name should be skipped.
        let prompt_file = tmp.path().join("GEMINI.md");
        std::fs::write(&prompt_file, "# User Rules\nKeep it concise.\n").unwrap();

        let state_dir = tmp.path().join("state");
        let toml = format!(
            r#"
[hub]
state_dir = "{state}"

[clis.lark]
bin = "/bin/sh"
skills_dirs = ["{src}"]
skill_filter = ["lark-*"]

[agents.agy]
protocol = "acp"
bin = "/bin/sh"
args = []
skills_target = "{target}"
prompt_target = "{prompt}"
inject_skills = ["*"]
"#,
            state = state_dir.display(),
            src = skills_src.display(),
            target = agent_target.display(),
            prompt = prompt_file.display(),
        );

        let hub = SkillHub::new(Arc::new(HubConfig::from_toml_str(&toml).unwrap()));
        let scanned = hub.scan().unwrap();
        assert_eq!(scanned.len(), 1);
        assert_eq!(scanned[0].name, "lark-im");

        let report = hub.sync(None).unwrap();
        assert_eq!(report.agents.len(), 1);
        assert_eq!(report.agents[0].created, vec!["lark-im"]);
        assert!(agent_target.join("lark-im").join("SKILL.md").is_file());

        // Second sync is idempotent.
        let report2 = hub.sync(None).unwrap();
        assert_eq!(report2.agents[0].unchanged, vec!["lark-im"]);

        // Prompt file preserved user content and injected managed block.
        let prompt_content = std::fs::read_to_string(&prompt_file).unwrap();
        assert!(prompt_content.contains("# User Rules"));
        assert!(prompt_content.contains("**lark-im**: Feishu IM skill"));

        // Doctor reports clean state.
        let doc = hub.doctor().unwrap();
        assert_eq!(doc.total_skills, 1);
        assert!(doc.broken_symlinks.is_empty());
    }

    #[test]
    fn same_dir_skill_is_never_treated_as_conflict_or_deleted() {
        let tmp = TempDir::new().unwrap();
        let shared = tmp.path().join("shared_skills");
        let cyeam_skill = shared.join("cyeam-pinyin");
        std::fs::create_dir_all(&cyeam_skill).unwrap();
        std::fs::write(
            cyeam_skill.join("SKILL.md"),
            "---\nname: cyeam-pinyin\ndescription: Pinyin practice\n---\n",
        )
        .unwrap();

        let state_dir = tmp.path().join("state");
        let toml = format!(
            r#"
[hub]
state_dir = "{state}"

[skills]
conflict_policy = "backup"

[clis.cyeam]
bin = "/bin/sh"
skills_dirs = ["{shared}"]

[agents.agy]
protocol = "acp"
bin = "/bin/sh"
args = []
skills_target = "{shared}"
inject_skills = ["*"]
"#,
            state = state_dir.display(),
            shared = shared.display(),
        );

        let hub = SkillHub::new(Arc::new(HubConfig::from_toml_str(&toml).unwrap()));
        let report = hub.sync(None).unwrap();
        assert!(report.agents[0].conflicts.is_empty());
        assert_eq!(report.agents[0].unchanged, vec!["cyeam-pinyin"]);
        assert!(
            !std::fs::symlink_metadata(&cyeam_skill)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert!(cyeam_skill.join("SKILL.md").is_file());
    }
}
