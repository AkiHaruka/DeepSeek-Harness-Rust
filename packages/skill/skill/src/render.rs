//! Canonical model-facing skill content and resource hints.

use crate::{SkillMeta, SkillResourceBase};

fn escape_text(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn escape_attr(text: &str) -> String {
    escape_text(text).replace('"', "&quot;")
}

fn resource_hint(skill: &SkillMeta) -> Vec<String> {
    match &skill.resource_base {
        None => vec![
            format!("Resources for this skill are managed by provider \"{}\".", escape_text(&skill.provider)),
            "Load referenced resources only as needed.".to_string(),
        ],
        Some(SkillResourceBase::Directory { path }) => vec![
            format!("Base directory for this skill: {}", escape_text(path)),
            "Resolve relative paths mentioned by this skill against the base directory before using them. Load referenced resources only as needed.".to_string(),
        ],
        Some(SkillResourceBase::Url { url }) => vec![
            format!("Base URL for this skill: {}", escape_text(url)),
            "Resolve relative URLs mentioned by this skill against the base URL before using them. Load referenced resources only as needed.".to_string(),
        ],
        Some(SkillResourceBase::Opaque { description }) => vec![
            format!("Resources for this skill: {}", escape_text(description)),
            "Load referenced resources only as needed.".to_string(),
        ],
    }
}

pub fn render_skill_content(skill: &SkillMeta) -> String {
    [
        format!("<skill_content name=\"{}\">", escape_attr(&skill.name)),
        "<skill_resources>".to_string(),
        resource_hint(skill).join("\n"),
        "</skill_resources>".to_string(),
        String::new(),
        "<skill_instructions>".to_string(),
        skill.body.clone(),
        "</skill_instructions>".to_string(),
        "</skill_content>".to_string(),
    ]
    .join("\n")
}

#[cfg(test)]
mod upstream_contract {
    /// The canonical skill envelope is pinned to the upstream renderer: both
    /// paths must hand the model one `<skill_content>` shape.
    const UPSTREAM_SKILL: &str =
        include_str!("../../../../../deepseek-harness/packages/skill/skill/src/index.ts");

    #[test]
    fn skill_envelope_matches_the_upstream_renderer() {
        for literal in [
            "<skill_content name=",
            "<skill_resources>",
            "</skill_resources>",
            "<skill_instructions>",
            "</skill_instructions>",
            "</skill_content>",
        ] {
            assert!(
                UPSTREAM_SKILL.contains(literal),
                "upstream skill renderer no longer emits {literal}"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn skill(base: Option<SkillResourceBase>) -> SkillMeta {
        SkillMeta {
            name: "office".into(),
            description: "Office".into(),
            path: PathBuf::from("SKILL.md"),
            body: "Do work".into(),
            provider: "skill-filesystem".into(),
            resource_base: base,
            model_invocable: true,
            user_invocable: true,
        }
    }

    #[test]
    fn renders_directory_resource_hint() {
        let text = render_skill_content(&skill(Some(SkillResourceBase::Directory {
            path: "/skills/office".into(),
        })));
        assert_eq!(
            text,
            "<skill_content name=\"office\">\n<skill_resources>\nBase directory for this skill: /skills/office\nResolve relative paths mentioned by this skill against the base directory before using them. Load referenced resources only as needed.\n</skill_resources>\n\n<skill_instructions>\nDo work\n</skill_instructions>\n</skill_content>"
        );
    }
}
