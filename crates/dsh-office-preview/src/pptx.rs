//! PowerPoint `.pptx` OpenXML parser (`opencode-rune/crates/office-preview/src/pptx`).

use std::io::Cursor;

use anyhow::{Context, Result};
use serde::Serialize;

use crate::PageInfo;
use crate::xml::{collect_text_elements, read_zip_text};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PptxSlideScene {
    pub slide: usize,
    pub width: f64,
    pub height: f64,
    pub text_runs: Vec<String>,
    pub notes: String,
    pub hidden: bool,
}

pub struct PptxDocument {
    pub pages_meta: Vec<PageInfo>,
    pub slides: Vec<PptxSlideScene>,
    pub wants_cjk: bool,
}

impl PptxDocument {
    pub fn open(bytes: &[u8]) -> Result<Self> {
        let mut archive =
            zip::ZipArchive::new(Cursor::new(bytes)).context("open pptx zip archive")?;
        let mut slide_indices: Vec<usize> = Vec::new();
        for i in 0..archive.len() {
            if let Ok(f) = archive.by_index(i) {
                let name = f.name();
                if let Some(rest) = name.strip_prefix("ppt/slides/slide")
                    && let Some(num_s) = rest.strip_suffix(".xml")
                    && let Ok(n) = num_s.parse::<usize>()
                {
                    slide_indices.push(n);
                }
            }
        }
        slide_indices.sort_unstable();
        if slide_indices.is_empty() {
            anyhow::bail!("no slides found in pptx archive");
        }

        let mut slides = Vec::with_capacity(slide_indices.len());
        let mut pages_meta = Vec::with_capacity(slide_indices.len());
        let mut wants_cjk = false;

        for (pos, idx) in slide_indices.iter().enumerate() {
            let s_xml = read_zip_text(&mut archive, &format!("ppt/slides/slide{idx}.xml"))
                .unwrap_or_default();
            let hidden = s_xml.contains("show=\"0\"");
            let text_raw = collect_text_elements(&s_xml, "a:t");
            let notes_raw = read_zip_text(
                &mut archive,
                &format!("ppt/notesSlides/notesSlide{idx}.xml"),
            )
            .map(|n| collect_text_elements(&n, "a:t"))
            .unwrap_or_default();
            if text_raw.chars().any(is_cjk) || notes_raw.chars().any(is_cjk) {
                wants_cjk = true;
            }
            let text_runs: Vec<String> = text_raw
                .lines()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect();
            pages_meta.push(PageInfo {
                width: 960.0,
                height: 540.0,
                hidden,
                notes: notes_raw.trim().to_string(),
            });
            slides.push(PptxSlideScene {
                slide: pos,
                width: 960.0,
                height: 540.0,
                text_runs,
                notes: notes_raw.trim().to_string(),
                hidden,
            });
        }

        Ok(Self {
            pages_meta,
            slides,
            wants_cjk,
        })
    }

    pub fn scene(&self, slide: usize) -> Result<PptxSlideScene> {
        self.slides
            .get(slide)
            .cloned()
            .context("slide out of range")
    }
}

fn is_cjk(c: char) -> bool {
    matches!(
        c as u32,
        0x4E00..=0x9FFF | 0x3400..=0x4DBF | 0x3040..=0x30FF | 0xAC00..=0xD7AF
    )
}
