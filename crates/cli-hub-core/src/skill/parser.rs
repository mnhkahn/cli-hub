//! Lightweight parser for `SKILL.md` YAML frontmatter.

use anyhow::{Context, Result};
use std::path::Path;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SkillMeta {
    pub name: Option<String>,
    pub description: Option<String>,
    pub version: Option<String>,
}

/// Read and parse frontmatter metadata from a `SKILL.md` file.
pub fn parse_skill_md(path: &Path) -> Result<SkillMeta> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read {}", path.display()))?;
    Ok(parse_frontmatter(&raw))
}

/// Extract `name`, `description`, and `version` from a leading `---` YAML frontmatter block.
pub fn parse_frontmatter(content: &str) -> SkillMeta {
    let mut lines = content.lines();
    let Some(first) = lines.next() else {
        return SkillMeta::default();
    };
    if first.trim() != "---" {
        return SkillMeta::default();
    }

    let mut meta = SkillMeta::default();
    let mut current_key: Option<&'static str> = None;

    for line in lines {
        let trimmed = line.trim();
        if trimmed == "---" || trimmed == "..." {
            break;
        }
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }

        // Indented continuation line for multiline description.
        if (line.starts_with(' ') || line.starts_with('\t')) && current_key == Some("description") {
            let slot = meta.description.get_or_insert_with(String::new);
            if !slot.is_empty() {
                slot.push(' ');
            }
            slot.push_str(trimmed);
            continue;
        }

        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim();
            let val = clean_yaml_scalar(v.trim());
            match key {
                "name" => {
                    current_key = Some("name");
                    if !val.is_empty() {
                        meta.name = Some(val);
                    }
                }
                "description" => {
                    current_key = Some("description");
                    if !val.is_empty() {
                        meta.description = Some(val);
                    }
                }
                "version" => {
                    current_key = Some("version");
                    if !val.is_empty() {
                        meta.version = Some(val);
                    }
                }
                _ => {
                    current_key = None;
                }
            }
        }
    }

    meta
}

fn clean_yaml_scalar(raw: &str) -> String {
    if matches!(raw, "|" | ">" | "|-" | ">-") {
        return String::new();
    }
    let s = raw.trim();
    if s.len() >= 2
        && ((s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')))
    {
        return s[1..s.len() - 1].to_string();
    }
    s.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_standard_frontmatter() {
        let md = r#"---
name: lark-im
description: "飞书即时通讯：收发消息和管理群聊"
version: 1.2.0
---
# Body
"#;
        let meta = parse_frontmatter(md);
        assert_eq!(meta.name.as_deref(), Some("lark-im"));
        assert_eq!(
            meta.description.as_deref(),
            Some("飞书即时通讯：收发消息和管理群聊")
        );
        assert_eq!(meta.version.as_deref(), Some("1.2.0"));
    }

    #[test]
    fn parses_multiline_description() {
        let md = "---\nname: cyeam-tool\ndescription: >\n  Line one\n  Line two\n---\n";
        let meta = parse_frontmatter(md);
        assert_eq!(meta.name.as_deref(), Some("cyeam-tool"));
        assert_eq!(meta.description.as_deref(), Some("Line one Line two"));
    }
}
