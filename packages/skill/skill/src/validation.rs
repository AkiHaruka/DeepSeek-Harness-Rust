//! Public skill-name grammar shared by discovery and the model-facing loader.

pub fn is_skill_name(name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    let mut parts = name.split('-');
    let first = parts.next().unwrap_or_default();
    if first.is_empty()
        || !first
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    {
        return false;
    }
    for part in parts {
        if part.is_empty()
            || !part
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_kebab_case_names() {
        assert!(is_skill_name("office"));
        assert!(is_skill_name("skill-123"));
        assert!(!is_skill_name("Bad_Name"));
        assert!(!is_skill_name("-office"));
        assert!(!is_skill_name("office-"));
    }
}
