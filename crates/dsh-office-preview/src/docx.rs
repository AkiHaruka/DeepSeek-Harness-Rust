//! Word `.docx` parser with pagination & merged-table span metadata.

use std::io::Cursor;

use anyhow::{Context, Result};
use serde::Serialize;

use crate::PageInfo;
use crate::xml::{attr_value, collect_text_elements, extract_between_all, read_zip_text};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DocxTableCell {
    pub text: String,
    pub col_span: u32,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DocxPageScene {
    pub page: usize,
    pub width: f64,
    pub height: f64,
    pub paragraphs: Vec<String>,
    pub tables: Vec<Vec<Vec<DocxTableCell>>>,
}

pub struct DocxDocument {
    pub pages_meta: Vec<PageInfo>,
    pub page_scenes: Vec<DocxPageScene>,
    pub wants_cjk: bool,
}

const CHARS_PER_PAGE_BREAK_THRESHOLD: usize = 2400;

impl DocxDocument {
    pub fn open(bytes: &[u8]) -> Result<Self> {
        let mut archive =
            zip::ZipArchive::new(Cursor::new(bytes)).context("open docx zip archive")?;
        let doc_xml = read_zip_text(&mut archive, "word/document.xml")
            .context("missing word/document.xml in docx archive")?;

        let mut pages_paragraphs: Vec<Vec<String>> = vec![Vec::new()];
        let mut pages_tables: Vec<Vec<Vec<Vec<DocxTableCell>>>> = vec![Vec::new()];
        let mut page_chars = 0usize;

        for tbl_xml in extract_between_all(&doc_xml, "<w:tbl", "</w:tbl>") {
            let mut rows = Vec::new();
            for tr_xml in extract_between_all(tbl_xml, "<w:tr", "</w:tr>") {
                let mut cells = Vec::new();
                for tc_xml in extract_between_all(tr_xml, "<w:tc", "</w:tc>") {
                    let col_span = if let Some(gs_pos) = tc_xml.find("<w:gridSpan") {
                        let tail = &tc_xml[gs_pos..];
                        let end = tail.find('>').unwrap_or(tail.len());
                        attr_value(&tail[..end], "w:val")
                            .and_then(|v| v.parse::<u32>().ok())
                            .unwrap_or(1)
                            .max(1)
                    } else {
                        1
                    };
                    let text = collect_text_elements(tc_xml, "w:t");
                    page_chars += text.len();
                    cells.push(DocxTableCell { text, col_span });
                }
                if !cells.is_empty() {
                    rows.push(cells);
                }
            }
            if !rows.is_empty() {
                if tbl_xml.contains("w:type=\"page\"")
                    || (page_chars > CHARS_PER_PAGE_BREAK_THRESHOLD
                        && !pages_tables.last().unwrap().is_empty())
                {
                    pages_paragraphs.push(Vec::new());
                    pages_tables.push(Vec::new());
                    page_chars = 0;
                }
                pages_tables.last_mut().unwrap().push(rows);
            }
        }

        for p_xml in extract_between_all(&doc_xml, "<w:p", "</w:p>") {
            let txt = collect_text_elements(p_xml, "w:t");
            let trimmed = txt.trim();
            if p_xml.contains("w:type=\"page\"") && !pages_paragraphs.last().unwrap().is_empty() {
                pages_paragraphs.push(Vec::new());
                pages_tables.push(Vec::new());
                page_chars = 0;
            }
            if !trimmed.is_empty() {
                page_chars += trimmed.len();
                pages_paragraphs
                    .last_mut()
                    .unwrap()
                    .push(trimmed.to_string());
                if page_chars >= CHARS_PER_PAGE_BREAK_THRESHOLD {
                    pages_paragraphs.push(Vec::new());
                    pages_tables.push(Vec::new());
                    page_chars = 0;
                }
            }
        }

        if pages_paragraphs.len() > 1
            && pages_paragraphs.last().unwrap().is_empty()
            && pages_tables.last().unwrap().is_empty()
        {
            pages_paragraphs.pop();
            pages_tables.pop();
        }

        let all_text = doc_xml.as_str();
        let wants_cjk = all_text.chars().any(is_cjk_char);

        let mut pages_meta = Vec::with_capacity(pages_paragraphs.len());
        let mut page_scenes = Vec::with_capacity(pages_paragraphs.len());
        for (idx, (paragraphs, tables)) in pages_paragraphs
            .into_iter()
            .zip(pages_tables)
            .enumerate()
        {
            pages_meta.push(PageInfo {
                width: 816.0,
                height: 1056.0,
                hidden: false,
                notes: String::new(),
            });
            page_scenes.push(DocxPageScene {
                page: idx,
                width: 816.0,
                height: 1056.0,
                paragraphs,
                tables,
            });
        }

        Ok(Self {
            pages_meta,
            page_scenes,
            wants_cjk,
        })
    }

    pub fn scene(&self, page: usize) -> Result<DocxPageScene> {
        self.page_scenes
            .get(page)
            .cloned()
            .context("docx page out of range")
    }
}

fn is_cjk_char(c: char) -> bool {
    matches!(
        c as u32,
        0x4E00..=0x9FFF | 0x3400..=0x4DBF | 0x3040..=0x30FF | 0xAC00..=0xD7AF
    )
}
