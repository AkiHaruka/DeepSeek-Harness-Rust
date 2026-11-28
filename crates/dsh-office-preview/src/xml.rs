//! Lightweight pure-Rust XML attribute & tag reader for OpenXML ZIP parts.

pub fn extract_between_all<'a>(xml: &'a str, open_tag: &str, close_tag: &str) -> Vec<&'a str> {
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(open_tag) {
        let after_open = &rest[start + open_tag.len()..];
        let Some(gt) = after_open.find('>') else {
            break;
        };
        let body_start = &after_open[gt + 1..];
        let Some(end) = body_start.find(close_tag) else {
            break;
        };
        out.push(&body_start[..end]);
        rest = &body_start[end + close_tag.len()..];
    }
    out
}

pub fn collect_text_elements(xml: &str, tag: &str) -> String {
    let open = format!("<{tag}");
    let close = format!("</{tag}>");
    let mut out = String::new();
    let mut rest = xml;
    while let Some(pos) = rest.find(&open) {
        let after = &rest[pos + open.len()..];
        let Some(next_ch) = after.chars().next() else {
            break;
        };
        if next_ch != '>' && !next_ch.is_whitespace() {
            rest = after;
            continue;
        }
        let Some(gt) = after.find('>') else {
            break;
        };
        // Self-closing e.g. `<w:t/>`
        if after[..gt].ends_with('/') {
            rest = &after[gt + 1..];
            continue;
        }
        let body = &after[gt + 1..];
        let Some(end) = body.find(&close) else {
            break;
        };
        out.push_str(&unescape_xml(&body[..end]));
        rest = &body[end + close.len()..];
    }
    out
}

pub fn attr_value(attrs: &str, name: &str) -> Option<String> {
    let pat_eq = format!("{name}=\"");
    if let Some(pos) = attrs.find(&pat_eq) {
        let start = &attrs[pos + pat_eq.len()..];
        let end = start.find('"')?;
        return Some(unescape_xml(&start[..end]));
    }
    let pat_sq = format!("{name}='");
    if let Some(pos) = attrs.find(&pat_sq) {
        let start = &attrs[pos + pat_sq.len()..];
        let end = start.find('\'')?;
        return Some(unescape_xml(&start[..end]));
    }
    None
}

pub fn unescape_xml(raw: &str) -> String {
    if !raw.contains('&') {
        return raw.to_string();
    }
    raw.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

pub fn read_zip_text(archive: &mut zip::ZipArchive<std::io::Cursor<&[u8]>>, name: &str) -> Option<String> {
    use std::io::Read;
    let mut file = archive.by_name(name).ok()?;
    let mut s = String::new();
    file.read_to_string(&mut s).ok()?;
    Some(s)
}
