//! Source-preserving edits for the credentials YAML document.
//!
//! libyaml supplies node spans; only edited byte ranges are replaced. Comments,
//! whitespace, and unknown top-level nodes are never re-serialized.

use std::cell::UnsafeCell;
use std::collections::HashSet;

use serde_json::Value;
use unsafe_libyaml::{
    YAML_FLOW_MAPPING_STYLE, YAML_MAPPING_NODE, YAML_SCALAR_NODE, yaml_document_delete,
    yaml_document_get_node, yaml_document_get_root_node, yaml_document_t, yaml_parser_delete,
    yaml_parser_initialize, yaml_parser_load, yaml_parser_set_input_string, yaml_parser_t,
};

#[derive(Clone, Copy, Debug)]
struct Span {
    start: usize,
    end: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NodeKind {
    Scalar,
    Mapping,
    Other,
}

#[derive(Clone, Debug)]
struct Node {
    id: i32,
    kind: NodeKind,
    span: Span,
    scalar: Option<String>,
    flow: bool,
}

#[derive(Clone, Debug)]
struct Pair {
    key: Node,
    value: Node,
}

struct Document {
    raw: UnsafeCell<yaml_document_t>,
}

impl Document {
    fn parse(text: &str) -> anyhow::Result<Self> {
        // The admission parser reports a location without quoting the source
        // line, which may contain a credential.
        let admitted: serde_yaml_ng::Value = serde_yaml_ng::from_str(text)
            .map_err(|error| anyhow::anyhow!("invalid document: {error}"))?;
        if !admitted.is_mapping() && !admitted.is_null() {
            anyhow::bail!("credentials document must be a mapping");
        }

        let mut parser = unsafe {
            let mut parser = std::mem::MaybeUninit::<yaml_parser_t>::uninit();
            if yaml_parser_initialize(parser.as_mut_ptr()).fail {
                anyhow::bail!("failed to initialize YAML parser");
            }
            parser.assume_init()
        };
        let mut document = unsafe {
            let mut document = std::mem::MaybeUninit::<yaml_document_t>::uninit();
            yaml_parser_set_input_string(&mut parser, text.as_ptr(), text.len() as u64);
            let loaded = yaml_parser_load(&mut parser, document.as_mut_ptr());
            yaml_parser_delete(&mut parser);
            if loaded.fail {
                anyhow::bail!("invalid document");
            }
            document.assume_init()
        };
        if document.nodes.start.is_null() {
            unsafe { yaml_document_delete(&mut document) };
            anyhow::bail!("invalid document");
        }
        Ok(Self {
            raw: UnsafeCell::new(document),
        })
    }

    fn root(&self) -> Option<Node> {
        let root = unsafe { yaml_document_get_root_node(self.raw.get()) };
        if root.is_null() {
            return None;
        }
        // SAFETY: root points into the document-owned node stack.
        let id = unsafe { root.offset_from((*self.raw.get()).nodes.start) } as i32 + 1;
        self.node(id)
    }

    fn node(&self, id: i32) -> Option<Node> {
        if id < 0 {
            return None;
        }
        let node = unsafe { yaml_document_get_node(self.raw.get(), id) };
        if node.is_null() {
            return None;
        }
        // SAFETY: the document owns node for the lifetime of self.
        let node = unsafe { &*node };
        let kind = match node.type_ {
            YAML_SCALAR_NODE => NodeKind::Scalar,
            YAML_MAPPING_NODE => NodeKind::Mapping,
            _ => NodeKind::Other,
        };
        let scalar = if kind == NodeKind::Scalar {
            // SAFETY: libyaml owns the scalar buffer and its explicit length.
            let scalar = unsafe { node.data.scalar };
            let bytes = if scalar.length == 0 {
                &[][..]
            } else {
                unsafe { std::slice::from_raw_parts(scalar.value, scalar.length as usize) }
            };
            Some(String::from_utf8_lossy(bytes).into_owned())
        } else {
            None
        };
        let flow = if kind == NodeKind::Mapping {
            // SAFETY: node is a mapping, so the mapping union field is active.
            (unsafe { node.data.mapping.style }) == YAML_FLOW_MAPPING_STYLE
        } else {
            false
        };
        Some(Node {
            id,
            kind,
            span: Span {
                start: node.start_mark.index as usize,
                end: node.end_mark.index as usize,
            },
            scalar,
            flow,
        })
    }

    fn pairs(&self, mapping: &Node) -> anyhow::Result<Vec<Pair>> {
        if mapping.kind != NodeKind::Mapping {
            anyhow::bail!("credentials section must be a mapping");
        }
        let node = unsafe { yaml_document_get_node(self.raw.get(), mapping.id) };
        if node.is_null() {
            anyhow::bail!("invalid credentials mapping");
        }
        // SAFETY: the mapping union field is active and the document owns its stack.
        let pairs = unsafe { (*node).data.mapping.pairs };
        let count = unsafe { pairs.top.offset_from(pairs.start) } as usize;
        let mut out = Vec::with_capacity(count);
        let mut keys = HashSet::with_capacity(count);
        for index in 0..count {
            // SAFETY: count is the number of initialized pair entries.
            let pair = unsafe { &*pairs.start.add(index) };
            let key = self
                .node(pair.key)
                .ok_or_else(|| anyhow::anyhow!("invalid mapping key"))?;
            let value = self
                .node(pair.value)
                .ok_or_else(|| anyhow::anyhow!("invalid mapping value"))?;
            if key.kind != NodeKind::Scalar {
                anyhow::bail!("credentials keys must be scalars");
            }
            let key_value = key.scalar.clone().unwrap_or_default();
            if !keys.insert(key_value) {
                anyhow::bail!("invalid document: duplicate mapping key");
            }
            out.push(Pair { key, value });
        }
        Ok(out)
    }
}

impl Drop for Document {
    fn drop(&mut self) {
        // SAFETY: this wrapper exclusively owns the loaded document.
        unsafe { yaml_document_delete(self.raw.get()) };
    }
}

fn find_pair<'a>(pairs: &'a [Pair], key: &str) -> Option<&'a Pair> {
    pairs
        .iter()
        .find(|pair| pair.key.scalar.as_deref() == Some(key))
}

fn line_start(text: &str, offset: usize) -> usize {
    text[..offset].rfind('\n').map_or(0, |index| index + 1)
}

fn line_end(text: &str, offset: usize) -> usize {
    text[offset..]
        .find('\n')
        .map_or(text.len(), |index| offset + index + 1)
}

/// Byte offset just past the last line of the block entry whose key starts at
/// `key_start`.
///
/// libyaml reports a block collection's `end_mark` where the parser noticed the
/// dedent, which lands inside the *next* token, so it cannot serve as a line
/// boundary: bounding an edit with it swallows the key that follows the entry.
/// A block entry owns exactly the lines after its key that are indented deeper,
/// so the first line at or above the key's own indentation ends it.
fn entry_end(text: &str, key_start: usize) -> usize {
    let key_line_start = line_start(text, key_start);
    let key_indent = text[key_line_start..key_start]
        .chars()
        .take_while(|ch| *ch == ' ' || *ch == '\t')
        .count();
    let mut end = line_end(text, key_start);
    let mut cursor = end;
    while cursor < text.len() {
        let next_end = line_end(text, cursor);
        let line = text[cursor..next_end].trim_end_matches(['\n', '\r']);
        let trimmed = line.trim();
        // Blank and comment-only lines do not end a YAML block entry. Keep them
        // pending until the next content line proves whether the entry continues;
        // this both includes separators inside the value and preserves separators
        // before the next sibling or top-level key.
        if trimmed.is_empty() || trimmed.starts_with('#') {
            cursor = next_end;
            continue;
        }
        let indent = line.len() - line.trim_start_matches([' ', '\t']).len();
        if indent <= key_indent {
            break;
        }
        end = next_end;
        cursor = end;
    }
    end
}

fn indentation(text: &str, span: Span) -> String {
    let start = line_start(text, span.start);
    text[start..span.start]
        .chars()
        .take_while(|ch| *ch == ' ' || *ch == '\t')
        .collect()
}

fn indent_after_first(rendered: &str, indent: &str) -> String {
    let mut out = String::new();
    for (index, line) in rendered.split('\n').enumerate() {
        if index > 0 {
            out.push('\n');
            out.push_str(indent);
        }
        out.push_str(line);
    }
    out
}

/// Emit one `key: value` entry at `indent`. A rendered block mapping moves to
/// the following lines because `key: kind: grant` is not valid YAML.
fn append_entry(out: &mut String, indent: &str, key: &str, rendered: &str) {
    out.push_str(indent);
    out.push_str(key);
    out.push(':');
    if rendered.contains('\n') {
        out.push('\n');
        for line in rendered.split('\n') {
            out.push_str(indent);
            out.push_str("  ");
            out.push_str(line);
            out.push('\n');
        }
    } else {
        out.push(' ');
        out.push_str(rendered);
        out.push('\n');
    }
}

fn yaml_scalar(value: &str) -> anyhow::Result<String> {
    let rendered = serde_yaml_ng::to_string(&Value::String(value.to_string()))?;
    Ok(rendered
        .strip_prefix("--- ")
        .unwrap_or(&rendered)
        .trim_end_matches('\n')
        .to_string())
}

fn yaml_record(value: &Value) -> anyhow::Result<String> {
    let rendered = serde_yaml_ng::to_string(value)?;
    Ok(rendered
        .strip_prefix("--- ")
        .unwrap_or(&rendered)
        .trim_end_matches('\n')
        .to_string())
}

fn apply_edit(text: &str, start: usize, end: usize, replacement: &str) -> anyhow::Result<String> {
    if start > end || end > text.len() {
        anyhow::bail!("invalid YAML source span");
    }
    let mut out = String::with_capacity(text.len() + replacement.len());
    out.push_str(&text[..start]);
    out.push_str(replacement);
    out.push_str(&text[end..]);
    Ok(out)
}

fn ensure_version(text: &str, document: &Document, root: &Node) -> anyhow::Result<String> {
    let pairs = document.pairs(root)?;
    if let Some(version) = find_pair(&pairs, "version") {
        return apply_edit(text, version.value.span.start, version.value.span.end, "1");
    }
    if root.flow {
        let insert = root.span.end.saturating_sub(1);
        let replacement = if pairs.is_empty() {
            "version: 1"
        } else {
            "version: 1, "
        };
        return apply_edit(text, insert, insert, replacement);
    }
    apply_edit(text, root.span.start, root.span.start, "version: 1\n")
}

fn insert_flow_pair(
    text: &str,
    document: &Document,
    mapping: &Node,
    key: &str,
    value: &str,
) -> anyhow::Result<String> {
    let pairs = document.pairs(mapping)?;
    let insert = mapping.span.end.saturating_sub(1);
    let replacement = if pairs.is_empty() {
        format!("{key}: {value}")
    } else {
        format!(", {key}: {value}")
    };
    apply_edit(text, insert, insert, &replacement)
}

fn insert_block_pair(
    text: &str,
    document: &Document,
    section_key: &Node,
    mapping: &Node,
    key: &str,
    rendered: &str,
) -> anyhow::Result<String> {
    let pairs = document.pairs(mapping)?;
    let indent = pairs
        .first()
        .map(|pair| indentation(text, pair.key.span))
        .unwrap_or_else(|| format!("{}  ", indentation(text, section_key.span)));
    let insert = pairs
        .last()
        .map(|pair| entry_end(text, pair.key.span.start))
        .unwrap_or_else(|| line_end(text, section_key.span.end));
    let mut replacement = String::new();
    if insert > 0 && !text[..insert].ends_with('\n') {
        replacement.push('\n');
    }
    append_entry(&mut replacement, &indent, key, rendered);
    apply_edit(text, insert, insert, &replacement)
}

fn set_value(
    text: &str,
    document: &Document,
    root: &Node,
    section: &str,
    key: &str,
    rendered: &str,
) -> anyhow::Result<String> {
    let root_pairs = document.pairs(root)?;
    let Some(section_pair) = find_pair(&root_pairs, section) else {
        let mut out = ensure_version(text, document, root)?;
        if root.flow {
            let value = if section == "records" {
                let value: Value = serde_yaml_ng::from_str(rendered)?;
                format!("{{{key}: {}}}", serde_json::to_string(&value)?)
            } else {
                format!("{{{key}: {rendered}}}")
            };
            let reparsed = Document::parse(&out)?;
            let new_root = reparsed
                .root()
                .ok_or_else(|| anyhow::anyhow!("invalid document"))?;
            return insert_flow_pair(&out, &reparsed, &new_root, section, &value);
        }
        if !out.ends_with('\n') {
            out.push('\n');
        }
        out.push_str(section);
        out.push_str(":\n");
        append_entry(&mut out, "  ", key, rendered);
        return Ok(out);
    };

    if section_pair.value.kind == NodeKind::Scalar {
        if !section_pair
            .value
            .scalar
            .as_deref()
            .is_some_and(|value| value.is_empty() || value == "null" || value == "~")
        {
            anyhow::bail!("credentials section must be a mapping");
        }
        let start = section_pair.value.span.start;
        let end = section_pair.value.span.end;
        let mut replacement = String::new();
        append_entry(&mut replacement, "  ", key, rendered);
        return apply_edit(text, start, end, replacement.trim_end_matches('\n'));
    }

    let pairs = document.pairs(&section_pair.value)?;
    if let Some(pair) = find_pair(&pairs, key) {
        let indent = indentation(text, pair.value.span);
        if rendered.contains('\n') {
            // Replace the whole entry line-wise: the key's own line and every
            // continuation line of its previous value belong to this entry.
            let key_indent = indentation(text, pair.key.span);
            let key_text = text[pair.key.span.start..pair.key.span.end].trim_start();
            let start = line_start(text, pair.key.span.start);
            let end = entry_end(text, pair.key.span.start);
            let mut replacement = String::new();
            append_entry(&mut replacement, &key_indent, key_text, rendered);
            if end < text.len() || text.ends_with('\n') {
                return apply_edit(text, start, end, &replacement);
            }
            return apply_edit(text, start, end, replacement.trim_end_matches('\n'));
        }
        let mut replacement = indent_after_first(rendered, &indent);
        if text[pair.value.span.start..pair.value.span.end].contains('\n')
            || (pair.value.span.end == text.len() && text.ends_with('\n'))
        {
            replacement.push('\n');
        }
        return apply_edit(
            text,
            pair.value.span.start,
            pair.value.span.end,
            &replacement,
        );
    }
    if section_pair.value.flow {
        insert_flow_pair(text, document, &section_pair.value, key, rendered)
    } else {
        insert_block_pair(
            text,
            document,
            &section_pair.key,
            &section_pair.value,
            key,
            rendered,
        )
    }
}

fn delete_pair(
    text: &str,
    document: &Document,
    section_pair: &Pair,
    key: &str,
) -> anyhow::Result<Option<String>> {
    let pairs = document.pairs(&section_pair.value)?;
    let Some(pair) = find_pair(&pairs, key) else {
        return Ok(None);
    };
    if pairs.len() == 1 {
        if section_pair.value.flow {
            return apply_edit(
                text,
                section_pair.value.span.start,
                section_pair.value.span.end,
                "{}",
            )
            .map(Some);
        }
        let start = line_start(text, section_pair.key.span.start);
        let end = entry_end(text, section_pair.key.span.start);
        let indent = indentation(text, section_pair.key.span);
        let key_text = &text[section_pair.key.span.start..section_pair.key.span.end];
        let mut replacement = format!("{indent}{key_text}: {{}}");
        if end < text.len() || text.ends_with('\n') {
            replacement.push('\n');
        }
        return apply_edit(text, start, end, &replacement).map(Some);
    }
    if section_pair.value.flow {
        let index = pairs
            .iter()
            .position(|candidate| candidate.key.scalar.as_deref() == Some(key))
            .unwrap_or_default();
        let (start, end) = if index == 0 {
            (pair.key.span.start, pairs[1].key.span.start)
        } else {
            (pairs[index - 1].value.span.end, pair.value.span.end)
        };
        return apply_edit(text, start, end, "").map(Some);
    }

    let mut start = line_start(text, pair.key.span.start);
    while start > 0 {
        let previous_start = line_start(text, start.saturating_sub(1));
        let previous = text[previous_start..start].trim_end_matches(['\n', '\r']);
        if previous.trim_start().starts_with('#') {
            start = previous_start;
        } else {
            break;
        }
    }
    let end = entry_end(text, pair.key.span.start);
    apply_edit(text, start, end, "").map(Some)
}

fn render(
    text: Option<&str>,
    section: &str,
    key: &str,
    rendered: Option<&str>,
) -> anyhow::Result<String> {
    let Some(text) = text.filter(|value| !value.trim().is_empty()) else {
        let rendered = rendered.ok_or_else(|| anyhow::anyhow!("missing credential value"))?;
        let mut out = String::from("version: 1\n");
        out.push_str(section);
        out.push_str(":\n");
        append_entry(&mut out, "  ", key, rendered);
        return Ok(out);
    };
    if text
        .lines()
        .all(|line| line.trim().is_empty() || line.trim_start().starts_with('#'))
    {
        let rendered = rendered.ok_or_else(|| anyhow::anyhow!("missing credential value"))?;
        let mut out = text.to_string();
        if !out.ends_with('\n') {
            out.push('\n');
        }
        out.push_str("version: 1\n");
        out.push_str(section);
        out.push_str(":\n");
        append_entry(&mut out, "  ", key, rendered);
        return Ok(out);
    }

    let document = Document::parse(text)?;
    let root = document
        .root()
        .ok_or_else(|| anyhow::anyhow!("credentials document must be a mapping"))?;
    if root.kind != NodeKind::Mapping {
        anyhow::bail!("credentials document must be a mapping");
    }
    let root_pairs = document.pairs(&root)?;
    let Some(section_pair) = find_pair(&root_pairs, section) else {
        let rendered = rendered.ok_or_else(|| anyhow::anyhow!("missing credential value"))?;
        return set_value(text, &document, &root, section, key, rendered);
    };
    match rendered {
        Some(rendered) => {
            let out = set_value(text, &document, &root, section, key, rendered)?;
            let reparsed = Document::parse(&out)?;
            let new_root = reparsed
                .root()
                .ok_or_else(|| anyhow::anyhow!("invalid document"))?;
            ensure_version(&out, &reparsed, &new_root)
        }
        None => {
            let Some(out) = delete_pair(text, &document, section_pair, key)? else {
                return Ok(text.to_string());
            };
            let reparsed = Document::parse(&out)?;
            let new_root = reparsed
                .root()
                .ok_or_else(|| anyhow::anyhow!("invalid document"))?;
            ensure_version(&out, &reparsed, &new_root)
        }
    }
}

pub fn render_ref(text: Option<&str>, key: &str, value: Option<&str>) -> anyhow::Result<String> {
    render(
        text,
        "refs",
        key,
        value.map(yaml_scalar).transpose()?.as_deref(),
    )
}

pub fn render_record(
    text: Option<&str>,
    key: &str,
    value: Option<&Value>,
) -> anyhow::Result<String> {
    render(
        text,
        "records",
        key,
        value.map(yaml_record).transpose()?.as_deref(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn patches_one_ref_and_preserves_untouched_bytes() {
        let input =
            "version: 1\nrefs:\n  # deployment notes\n  OTHER: 'keep'\n\n  # edited\n  KEY: old\n";
        let output = render_ref(Some(input), "KEY", Some("new value!")).unwrap();
        assert_eq!(
            output,
            "version: 1\nrefs:\n  # deployment notes\n  OTHER: 'keep'\n\n  # edited\n  KEY: new value!\n"
        );
    }

    #[test]
    fn deletion_takes_annotation_and_leaves_empty_flow_mapping() {
        let input = "version: 1\nrefs:\n  # doomed\n  KEY: gone\n";
        assert_eq!(
            render_ref(Some(input), "KEY", None).unwrap(),
            "version: 1\nrefs: {}\n"
        );
        let input = "version: 1\nrefs:\n  # doomed\n  KEY: gone\n  # survivor\n  OTHER: stays\n";
        assert_eq!(
            render_ref(Some(input), "KEY", None).unwrap(),
            "version: 1\nrefs:\n  # survivor\n  OTHER: stays\n"
        );
    }

    #[test]
    fn record_replacement_does_not_touch_siblings() {
        let input = "version: 1\nrecords:\n  scope/other:\n    kind: api-key\n  scope/key:\n    kind: grant\n    payload: 1\n";
        let output = render_record(
            Some(input),
            "scope/key",
            Some(&json!({ "kind": "grant", "payload": { "v": 2 } })),
        )
        .unwrap();
        assert_eq!(
            output,
            "version: 1\nrecords:\n  scope/other:\n    kind: api-key\n  scope/key:\n    kind: grant\n    payload:\n      v: 2\n"
        );
    }

    #[test]
    fn quotes_structural_looking_values() {
        let input = "version: 1\nrefs: {}\n";
        let output = render_ref(Some(input), "KEY", Some("INNER: injected")).unwrap();
        let admitted: serde_yaml_ng::Value = serde_yaml_ng::from_str(&output).unwrap();
        assert_eq!(admitted["refs"]["KEY"].as_str(), Some("INNER: injected"));
    }

    #[test]
    fn record_edits_include_inner_blank_lines_but_preserve_a_top_level_separator() {
        let input = "version: 1\nrecords:\n  scope/key:\n    kind: grant\n\n    # retained inside the replaced entry\n    payload:\n      v: 1\n\n# next top-level section\nforeignTool:\n  enabled: true\n";
        let output = render_record(
            Some(input),
            "scope/key",
            Some(&json!({ "kind": "grant", "payload": { "v": 2 } })),
        )
        .unwrap();
        assert_eq!(
            output,
            "version: 1\nrecords:\n  scope/key:\n    kind: grant\n    payload:\n      v: 2\n\n# next top-level section\nforeignTool:\n  enabled: true\n"
        );
    }

    #[test]
    fn record_edits_stop_at_the_next_top_level_key() {
        let input = "version: 1\nrecords:\n  scope/key:\n    kind: grant\n    payload:\n      v: 1\nforeignTool:\n  enabled: true\n";
        assert_eq!(
            render_record(
                Some(input),
                "scope/key",
                Some(&json!({ "kind": "grant", "payload": { "v": 2 } })),
            )
            .unwrap(),
            "version: 1\nrecords:\n  scope/key:\n    kind: grant\n    payload:\n      v: 2\nforeignTool:\n  enabled: true\n"
        );
        assert_eq!(
            render_record(
                Some(input),
                "scope/other",
                Some(&json!({ "kind": "grant", "payload": { "v": 3 } })),
            )
            .unwrap(),
            "version: 1\nrecords:\n  scope/key:\n    kind: grant\n    payload:\n      v: 1\n  scope/other:\n    kind: grant\n    payload:\n      v: 3\nforeignTool:\n  enabled: true\n"
        );
        assert_eq!(
            render_record(Some(input), "scope/key", None).unwrap(),
            "version: 1\nrecords: {}\nforeignTool:\n  enabled: true\n"
        );
    }
}
