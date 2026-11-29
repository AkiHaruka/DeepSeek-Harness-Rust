#![forbid(unsafe_code)]
//! Thread-isolated, frame-coalescing OpenXML preview engine (`.docx`/`.xlsx`/`.pptx`)
//! adapted from `opencode-rune/crates/office-preview`.

pub mod docx;
pub mod engine;
pub mod pptx;
pub mod xlsx;
mod xml;

use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub use engine::{Job, Opened, PageScene, Purpose, Reply, Start, Worker, start};
pub use xlsx::{CellText, GridMeta, Range, SheetFrame, SheetLayout, XlsxDocument, parse_range};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Kind {
    Word,
    Excel,
    PowerPoint,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PageInfo {
    pub width: f64,
    pub height: f64,
    pub hidden: bool,
    pub notes: String,
}

pub enum Document {
    Word(Box<docx::DocxDocument>),
    PowerPoint(Box<pptx::PptxDocument>),
    Excel(Box<xlsx::XlsxDocument>),
}

impl Document {
    pub fn open(kind: Kind, bytes: &[u8]) -> Result<Document> {
        match kind {
            Kind::Word => Ok(Document::Word(Box::new(docx::DocxDocument::open(bytes)?))),
            Kind::PowerPoint => Ok(Document::PowerPoint(Box::new(
                pptx::PptxDocument::open(bytes)?,
            ))),
            Kind::Excel => Ok(Document::Excel(Box::new(xlsx::XlsxDocument::open(bytes)?))),
        }
    }

    pub fn pages(&self) -> Vec<PageInfo> {
        match self {
            Document::Word(d) => d.pages_meta.clone(),
            Document::PowerPoint(p) => p.pages_meta.clone(),
            Document::Excel(x) => vec![PageInfo::default(); x.sheets.len()],
        }
    }

    pub fn wants_cjk(&self) -> bool {
        match self {
            Document::Word(d) => d.wants_cjk,
            Document::PowerPoint(p) => p.wants_cjk,
            Document::Excel(_) => false,
        }
    }
}

pub fn infer_kind(path: &Path) -> Option<Kind> {
    match path
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("docx") => Some(Kind::Word),
        Some("xlsx") => Some(Kind::Excel),
        Some("pptx") => Some(Kind::PowerPoint),
        _ => None,
    }
}

pub struct OfficePreviewService;

impl OfficePreviewService {
    pub fn inspect(&self, kind: Kind, bytes: &[u8], page: Option<usize>, range_a1: Option<&str>) -> Result<Value> {
        match Document::open(kind, bytes)? {
            Document::Word(doc) => {
                let p = page.unwrap_or(0);
                let scene = doc.scene(p)?;
                Ok(json!({
                    "kind": "word",
                    "pageCount": doc.pages_meta.len(),
                    "wantsCjk": doc.wants_cjk,
                    "scene": scene,
                }))
            }
            Document::PowerPoint(deck) => {
                let p = page.unwrap_or(0);
                let scene = deck.scene(p)?;
                Ok(json!({
                    "kind": "powerPoint",
                    "slideCount": deck.pages_meta.len(),
                    "wantsCjk": deck.wants_cjk,
                    "scene": scene,
                }))
            }
            Document::Excel(wb) => {
                let s = page.unwrap_or(0);
                let layout = wb.layout(s)?;
                let range = range_a1
                    .and_then(parse_range)
                    .unwrap_or([0, 0, layout.rows.saturating_sub(1).min(50), layout.cols.saturating_sub(1).min(20)]);
                let cells = wb.cells(s, range)?;
                Ok(json!({
                    "kind": "excel",
                    "sheets": wb.sheets,
                    "layout": layout,
                    "range": range,
                    "cells": cells,
                }))
            }
        }
    }
}

struct OfficePreviewTool {
    svc: Arc<OfficePreviewService>,
}

impl ToolDefinition for OfficePreviewTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "office_preview".to_string(),
            description: "Inspect a `.docx`, `.xlsx`, or `.pptx` document's pages, merged cells, sheet ranges, or slide notes without external viewers.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "page": { "type": "integer", "minimum": 0 },
                    "range": { "type": "string", "description": "Optional A1 cell range for .xlsx (e.g. \"A1:F20\")" }
                },
                "required": ["path"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let path_str = exec.arguments.get("path").and_then(Value::as_str).unwrap_or("");
            let path = Path::new(path_str);
            let Some(kind) = infer_kind(path) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("unsupported office extension for {path_str:?}"),
                );
            };
            let bytes = match tokio::fs::read(path).await {
                Ok(b) => b,
                Err(e) => return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            };
            let page = exec.arguments.get("page").and_then(Value::as_u64).map(|n| n as usize);
            let range = exec.arguments.get("range").and_then(Value::as_str);
            match self.svc.inspect(kind, &bytes, page, range) {
                Ok(val) => ToolExecutionResult::ok_text(exec.call_id.clone(), val.to_string()),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

pub struct OfficePreviewPlugin;

impl Plugin for OfficePreviewPlugin {
    fn name(&self) -> &'static str {
        "office-preview"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let svc = Arc::new(OfficePreviewService);
            ctx.provide_named("officePreview", Arc::clone(&svc));
            if let Some(tools) = ctx.get::<ToolsService>() {
                let d = tools.register(Arc::new(OfficePreviewTool { svc }));
                ctx.fiber().add_disposer(d);
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::docx::DocxDocument;
    use std::io::Write;
    use std::sync::mpsc;

    fn build_synthetic_zip(entries: &[(&str, &str)]) -> Vec<u8> {
        let mut cursor = std::io::Cursor::new(Vec::new());
        {
            let mut zw = zip::ZipWriter::new(&mut cursor);
            let opts = zip::write::SimpleFileOptions::default();
            for (name, body) in entries {
                zw.start_file(*name, opts).unwrap();
                zw.write_all(body.as_bytes()).unwrap();
            }
            zw.finish().unwrap();
        }
        cursor.into_inner()
    }

    #[test]
    fn coalescing_worker_drops_stale_frame_tickets_on_xlsx_with_merged_cells() {
        let xlsx_bytes = build_synthetic_zip(&[
            (
                "xl/workbook.xml",
                r#"<?xml version="1.0"?><workbook><sheets><sheet name="Summary" sheetId="1"/></sheets></workbook>"#,
            ),
            (
                "xl/sharedStrings.xml",
                r#"<sst><si><t>Quarterly Revenue</t></si><si><t>Region</t></si></sst>"#,
            ),
            (
                "xl/worksheets/sheet1.xml",
                r#"<worksheet><sheetViews><sheetView><pane xSplit="1" ySplit="1"/></sheetView></sheetViews><sheetData><row><c r="A1" t="s"><v>0</v></c><c r="A2" t="s"><v>1</v></c><c r="B2"><v>-42.50</v></c></row></sheetData><mergeCells><mergeCell ref="A1:D1"/></mergeCells></worksheet>"#,
            ),
        ]);

        let (tx, rx) = mpsc::channel();
        let worker = start(Start {
            kind: Kind::Excel,
            bytes: xlsx_bytes,
            cjk: None,
            now_serial: None,
            reply: Box::new(move |r| tx.send(r).is_ok()),
        })
        .unwrap();

        match rx.recv().unwrap() {
            Reply::Opened(op) => assert_eq!(op.sheets, vec!["Summary"]),
            other => panic!("expected Opened, got {other:?}"),
        }

        // Send a Layout (gives the worker thread a micro-task) + burst of 10 Frame tickets:
        // only ticket 10 is guaranteed latest when coalesced.
        assert!(worker.send(Job::Layout { sheet: 0 }));
        for t in 1..=10 {
            assert!(worker.send(Job::Frame {
                sheet: 0,
                viewport: [0.0, 0.0, 400.0, 200.0],
                ratio: 1.0,
                ticket: t,
            }));
        }
        assert!(worker.send(Job::Cells {
            sheet: 0,
            range: parse_range("A1:B2").unwrap(),
            ticket: 99,
            purpose: Purpose::Copy,
        }));
        drop(worker);

        let mut frame_tickets = Vec::new();
        let mut saw_layout = false;
        let mut saw_copied = false;
        while let Ok(r) = rx.recv() {
            match r {
                Reply::Layout { layout: Ok(l), .. } => {
                    assert_eq!(l.merged_ranges, vec![[0, 0, 0, 3]]);
                    assert_eq!(l.frozen, [1, 1]);
                    saw_layout = true;
                }
                Reply::Frame { ticket, frame: Ok(f), .. } => {
                    assert_eq!(f.visible_cells[0][0].text, "Quarterly Revenue");
                    assert!(f.visible_cells[1][1].literal);
                    assert_eq!(f.visible_cells[1][1].text, "-42.50");
                    frame_tickets.push(ticket);
                }
                Reply::Copied { copy: Ok((tsv, html)), .. } => {
                    assert!(tsv.contains("Quarterly Revenue"));
                    assert!(html.contains("<table>"));
                    saw_copied = true;
                }
                _ => {}
            }
        }
        assert!(saw_layout && saw_copied);
        assert_eq!(frame_tickets.last().copied(), Some(10));
        assert!(frame_tickets.len() < 10);
    }

    #[test]
    fn parses_docx_with_merged_table_spans_and_page_break() {
        let docx_bytes = build_synthetic_zip(&[(
            "word/document.xml",
            r#"<w:document><w:body><w:p><w:r><w:t>First Page Heading</w:t></w:r></w:p><w:tbl><w:tr><w:tc><w:tcPr><w:gridSpan w:val="2"/></w:tcPr><w:p><w:r><w:t>Merged Header</w:t></w:r></w:p></w:tc></w:tr></w:tbl><w:p><w:r><w:br w:type="page"/><w:t>Second Page Body</w:t></w:r></w:p></w:body></w:document>"#,
        )]);
        let doc = DocxDocument::open(&docx_bytes).unwrap();
        assert_eq!(doc.pages_meta.len(), 2);
        let p0 = doc.scene(0).unwrap();
        assert_eq!(p0.tables[0][0][0].col_span, 2);
        assert_eq!(p0.tables[0][0][0].text, "Merged Header");
        let p1 = doc.scene(1).unwrap();
        assert!(p1.paragraphs.iter().any(|s| s.contains("Second Page Body")));
    }
}
