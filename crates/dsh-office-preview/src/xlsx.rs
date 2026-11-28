//! Excel `.xlsx` OpenXML parser, merged-range resolver, A1 coordinate math, and TSV/HTML copy
//! aligned with `opencode-rune/crates/office-preview/src/xlsx/mod.rs`.

use std::collections::BTreeMap;
use std::io::Cursor;

use anyhow::{Context, Result};
use serde::Serialize;

use crate::xml::{attr_value, collect_text_elements, extract_between_all, read_zip_text};

/// Inclusive 0-based `[top_row, left_col, bottom_row, right_col]`.
pub type Range = [u32; 4];

pub const LAST_CELL: [u32; 2] = [1_048_575, 16_383];

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CellText {
    pub literal: bool,
    pub text: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GridMeta {
    pub rows: u32,
    pub cols: u32,
    pub col_widths: Vec<f64>,
    pub row_heights: Vec<f64>,
    pub merged_ranges: Vec<Range>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SheetLayout {
    pub sheet: usize,
    pub name: String,
    pub rows: u32,
    pub cols: u32,
    pub merged_ranges: Vec<Range>,
    pub frozen: [u32; 2],
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SheetFrame {
    pub viewport: [f64; 4],
    pub grid: GridMeta,
    pub visible_cells: Vec<Vec<CellText>>,
}

#[derive(Debug, Clone)]
pub struct ParsedSheet {
    pub name: String,
    pub cells: BTreeMap<(u32, u32), CellText>,
    pub merged: Vec<Range>,
    pub max_row: u32,
    pub max_col: u32,
    pub frozen: [u32; 2],
}

pub struct XlsxDocument {
    pub sheets: Vec<String>,
    parsed: Vec<ParsedSheet>,
}

const DEFAULT_COL_W: f64 = 96.0;
const DEFAULT_ROW_H: f64 = 24.0;

impl XlsxDocument {
    pub fn open(bytes: &[u8]) -> Result<Self> {
        let mut archive =
            zip::ZipArchive::new(Cursor::new(bytes)).context("open xlsx zip archive")?;

        let shared_strings = read_zip_text(&mut archive, "xl/sharedStrings.xml")
            .map(|xml| parse_shared_strings(&xml))
            .unwrap_or_default();

        let workbook_xml = read_zip_text(&mut archive, "xl/workbook.xml")
            .context("missing xl/workbook.xml in xlsx archive")?;

        let mut sheet_names = Vec::new();
        for chunk in workbook_xml.split("<sheet ") {
            if chunk.starts_with("<?xml") || !chunk.contains("name=") {
                continue;
            }
            let head = chunk.split('>').next().unwrap_or("");
            if let Some(name) = attr_value(head, "name") {
                sheet_names.push(name);
            }
        }
        if sheet_names.is_empty() {
            sheet_names.push("Sheet1".to_string());
        }

        let mut parsed = Vec::with_capacity(sheet_names.len());
        for (idx, name) in sheet_names.iter().enumerate() {
            let path = format!("xl/worksheets/sheet{}.xml", idx + 1);
            let sheet_xml = read_zip_text(&mut archive, &path).unwrap_or_default();
            parsed.push(parse_sheet(name, &sheet_xml, &shared_strings));
        }

        Ok(Self {
            sheets: sheet_names,
            parsed,
        })
    }

    pub fn layout(&self, sheet: usize) -> Result<SheetLayout> {
        let sh = self.parsed.get(sheet).context("sheet out of range")?;
        Ok(SheetLayout {
            sheet,
            name: sh.name.clone(),
            rows: sh.max_row + 1,
            cols: sh.max_col + 1,
            merged_ranges: sh.merged.clone(),
            frozen: sh.frozen,
        })
    }

    pub fn cells(&self, sheet: usize, range: Range) -> Result<Vec<Vec<CellText>>> {
        let sh = self.parsed.get(sheet).context("sheet out of range")?;
        let [top, left, bottom, right] = range;
        if bottom < top || right < left || bottom > LAST_CELL[0] || right > LAST_CELL[1] {
            anyhow::bail!("invalid sheet range {range:?}");
        }
        let rows_count = (bottom - top).saturating_add(1).min(10_000);
        let cols_count = (right - left).saturating_add(1).min(512);
        let mut out = Vec::with_capacity(rows_count as usize);
        for r in top..(top + rows_count) {
            let mut row = Vec::with_capacity(cols_count as usize);
            for c in left..(left + cols_count) {
                let cell = sh.cells.get(&(r, c)).cloned().unwrap_or(CellText {
                    literal: false,
                    text: String::new(),
                });
                row.push(cell);
            }
            out.push(row);
        }
        Ok(out)
    }

    pub fn position(&self, sheet: usize, row: u32, col: u32) -> Result<[f64; 4]> {
        let _sh = self.parsed.get(sheet).context("sheet out of range")?;
        let x = f64::from(col) * DEFAULT_COL_W;
        let y = f64::from(row) * DEFAULT_ROW_H;
        Ok([x, y, x + DEFAULT_COL_W, y + DEFAULT_ROW_H])
    }

    pub fn frame(&self, sheet: usize, viewport: [f64; 4]) -> Result<SheetFrame> {
        let sh = self.parsed.get(sheet).context("sheet out of range")?;
        let [vx, vy, vw, vh] = viewport;
        let start_col = (vx.max(0.0) / DEFAULT_COL_W).floor() as u32;
        let start_row = (vy.max(0.0) / DEFAULT_ROW_H).floor() as u32;
        let cols_fit = ((vw.max(DEFAULT_COL_W) / DEFAULT_COL_W).ceil() as u32).min(64);
        let rows_fit = ((vh.max(DEFAULT_ROW_H) / DEFAULT_ROW_H).ceil() as u32).min(256);

        let end_col = start_col.saturating_add(cols_fit - 1).min(LAST_CELL[1]);
        let end_row = start_row.saturating_add(rows_fit - 1).min(LAST_CELL[0]);
        let visible_cells = self.cells(sheet, [start_row, start_col, end_row, end_col])?;

        Ok(SheetFrame {
            viewport,
            grid: GridMeta {
                rows: sh.max_row + 1,
                cols: sh.max_col + 1,
                col_widths: vec![DEFAULT_COL_W; cols_fit as usize],
                row_heights: vec![DEFAULT_ROW_H; rows_fit as usize],
                merged_ranges: sh.merged.clone(),
            },
            visible_cells,
        })
    }
}

fn parse_shared_strings(xml: &str) -> Vec<String> {
    extract_between_all(xml, "<si", "</si>")
        .into_iter()
        .map(|si| collect_text_elements(si, "t"))
        .collect()
}

fn parse_sheet(name: &str, xml: &str, shared: &[String]) -> ParsedSheet {
    let mut cells = BTreeMap::new();
    let mut merged = Vec::new();
    let mut max_row = 0u32;
    let mut max_col = 0u32;

    // Parse `<pane xSplit="..." ySplit="..."/>` if present
    let mut frozen = [0u32, 0u32];
    if let Some(pane_pos) = xml.find("<pane ") {
        let tail = &xml[pane_pos..];
        let head = tail.split('>').next().unwrap_or("");
        frozen[0] = attr_value(head, "ySplit")
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(0);
        frozen[1] = attr_value(head, "xSplit")
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(0);
    }

    // Parse `<mergeCell ref="A1:D2"/>`
    for chunk in xml.split("<mergeCell ") {
        let head = chunk.split('>').next().unwrap_or("");
        if let Some(r_str) = attr_value(head, "ref")
            && let Some(range) = parse_range(&r_str)
        {
            max_row = max_row.max(range[2]);
            max_col = max_col.max(range[3]);
            merged.push(range);
        }
    }

    // Parse `<c r="B2" t="s"><v>0</v></c>` or `<c r="C3"><v>-12.50</v></c>`
    for c_xml in extract_between_all(xml, "<c ", "</c>") {
        // Re-locate opening attributes via split pattern
        let _ = c_xml;
    }
    for seg in xml.split("<c ").skip(1) {
        let Some(gt) = seg.find('>') else {
            continue;
        };
        let attrs = &seg[..gt];
        if attrs.ends_with('/') {
            continue;
        }
        let body = seg[gt + 1..].split("</c>").next().unwrap_or("");
        let Some(ref_a1) = attr_value(attrs, "r") else {
            continue;
        };
        let Some([row, col]) = parse_cell(&ref_a1) else {
            continue;
        };
        max_row = max_row.max(row);
        max_col = max_col.max(col);
        let cell_type = attr_value(attrs, "t").unwrap_or_default();
        let text = if cell_type == "inlineStr" {
            collect_text_elements(body, "t")
        } else if cell_type == "s" {
            let idx = collect_text_elements(body, "v")
                .trim()
                .parse::<usize>()
                .ok();
            idx.and_then(|i| shared.get(i).cloned()).unwrap_or_default()
        } else {
            collect_text_elements(body, "v")
        };
        let is_num = cell_type.is_empty() || cell_type == "n";
        let literal = is_num && (text.starts_with('-') || text.starts_with('+'));
        cells.insert((row, col), CellText { literal, text });
    }

    ParsedSheet {
        name: name.to_string(),
        cells,
        merged,
        max_row,
        max_col,
        frozen,
    }
}

pub fn parse_range(a1: &str) -> Option<Range> {
    let mut corners = a1.split(':');
    let first = parse_cell(corners.next()?)?;
    let last = match corners.next() {
        Some(c) => parse_cell(c)?,
        None => first,
    };
    Some([
        first[0].min(last[0]),
        first[1].min(last[1]),
        first[0].max(last[0]),
        first[1].max(last[1]),
    ])
}

pub fn parse_cell(a1: &str) -> Option<[u32; 2]> {
    let a1 = a1.trim().trim_start_matches('$');
    let split = a1.find(|c: char| !c.is_ascii_alphabetic())?;
    let (letters, digits) = a1.split_at(split);
    let col = column_index(letters)?;
    let row = digits
        .trim_start_matches('$')
        .parse::<u32>()
        .ok()
        .filter(|r| *r >= 1)?
        - 1;
    (row <= LAST_CELL[0] && col <= LAST_CELL[1]).then_some([row, col])
}

pub fn column_index(letters: &str) -> Option<u32> {
    if letters.is_empty() || letters.len() > 3 || !letters.bytes().all(|b| b.is_ascii_alphabetic())
    {
        return None;
    }
    Some(
        letters
            .bytes()
            .fold(0u32, |n, b| n * 26 + u32::from(b.to_ascii_uppercase() - b'A' + 1))
            - 1,
    )
}

pub fn format_tsv(rows: &[Vec<CellText>]) -> String {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(|c| c.text.replace('\t', " "))
                .collect::<Vec<_>>()
                .join("\t")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn format_html(rows: &[Vec<CellText>]) -> String {
    let mut out = String::from("<table><tbody>");
    for row in rows {
        out.push_str("<tr>");
        for cell in row {
            out.push_str("<td>");
            out.push_str(
                &cell
                    .text
                    .replace('&', "&amp;")
                    .replace('<', "&lt;")
                    .replace('>', "&gt;"),
            );
            out.push_str("</td>");
        }
        out.push_str("</tr>");
    }
    out.push_str("</tbody></table>");
    out
}
