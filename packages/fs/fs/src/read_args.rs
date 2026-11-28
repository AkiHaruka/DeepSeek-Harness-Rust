//! Strict argument validation for the model-facing read tool.

use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadInput {
    pub file_path: String,
    pub offset: usize,
    pub limit: usize,
}

pub fn parse_read_args(args: &Value, max_limit: usize) -> Result<ReadInput, String> {
    let file_path = args
        .get("file_path")
        .and_then(Value::as_str)
        .ok_or_else(|| "read requires string parameter `file_path`".to_string())?;
    if file_path.trim().is_empty() {
        return Err("file_path must be a non-empty string".to_string());
    }
    let offset = match args.get("offset") {
        None => 1,
        Some(value) => value
            .as_u64()
            .filter(|value| *value >= 1)
            .map(|value| value as usize)
            .ok_or_else(|| "offset must be a positive integer".to_string())?,
    };
    let limit = match args.get("limit") {
        None => max_limit,
        Some(value) => value
            .as_u64()
            .filter(|value| *value >= 1)
            .map(|value| value as usize)
            .ok_or_else(|| "limit must be a positive integer".to_string())?,
    };
    if limit > max_limit {
        return Err(format!("limit must be less than or equal to {max_limit}"));
    }
    Ok(ReadInput {
        file_path: file_path.to_string(),
        offset,
        limit,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_and_defaults_read_arguments() {
        let parsed = parse_read_args(&json!({ "file_path": "a.txt" }), 2000).unwrap();
        assert_eq!(parsed.offset, 1);
        assert_eq!(parsed.limit, 2000);
        assert_eq!(
            parse_read_args(&json!({ "file_path": "a.txt", "offset": 0 }), 2000),
            Err("offset must be a positive integer".to_string())
        );
        assert_eq!(
            parse_read_args(&json!({ "file_path": "a.txt", "limit": 2001 }), 2000),
            Err("limit must be less than or equal to 2000".to_string())
        );
    }
}
