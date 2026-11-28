//! Coalescing per-document worker thread (`opencode-rune/crates/office-preview/src/engine.rs`)
//! where latest `Job::Frame` wins and stale queued frames are superseded cleanly.

use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender};

use crate::docx::DocxPageScene;
use crate::pptx::PptxSlideScene;
use crate::xlsx::{CellText, Range, SheetFrame, SheetLayout, XlsxDocument, format_html, format_tsv};
use crate::{Document, Kind, PageInfo};

pub enum Job {
    Scene { page: usize },
    Layout { sheet: usize },
    Frame { sheet: usize, viewport: [f64; 4], ratio: f64, ticket: u64 },
    Cells { sheet: usize, range: Range, ticket: u64, purpose: Purpose },
    Position { sheet: usize, cell: [u32; 2], ticket: u64 },
    Reopen { cjk: Option<PathBuf>, now_serial: Option<f64> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    Read,
    Copy,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum PageScene {
    Docx(DocxPageScene),
    Pptx(PptxSlideScene),
}

#[derive(Debug)]
pub enum Reply {
    Opened(Opened),
    Failed(String),
    Scene { page: usize, scene: Result<PageScene, String> },
    Layout { sheet: usize, layout: Result<SheetLayout, String> },
    Frame { sheet: usize, ticket: u64, frame: Result<SheetFrame, String> },
    Cells { sheet: usize, range: Range, ticket: u64, cells: Result<Vec<Vec<CellText>>, String> },
    Copied { sheet: usize, ticket: u64, copy: Result<(String, String), String> },
    Position { sheet: usize, ticket: u64, rect: Result<[f64; 4], String> },
}

#[derive(Debug, Clone)]
pub struct Opened {
    pub pages: Vec<PageInfo>,
    pub sheets: Vec<String>,
    pub wants_cjk: bool,
}

pub struct Start {
    pub kind: Kind,
    pub bytes: Vec<u8>,
    pub cjk: Option<PathBuf>,
    pub now_serial: Option<f64>,
    pub reply: Box<dyn Fn(Reply) -> bool + Send>,
}

pub struct Worker {
    jobs: Sender<Job>,
}

impl Worker {
    pub fn send(&self, job: Job) -> bool {
        self.jobs.send(job).is_ok()
    }
}

pub fn start(start: Start) -> Option<Worker> {
    let (jobs, rx) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("office-document".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(move || run(start, &rx))
        .ok()?;
    Some(Worker { jobs })
}

fn run(start: Start, jobs: &Receiver<Job>) {
    let Start { kind, bytes, cjk, now_serial, reply } = start;
    let send = |r: Reply| reply(r);
    let Some(mut document) = open(kind, &bytes, cjk, now_serial, &send) else {
        return;
    };
    while let Ok(first) = jobs.recv() {
        let mut batch = vec![first];
        batch.extend(jobs.try_iter());
        // Coalesce stale Frame tickets: latest ticket wins, zero backlog buildup.
        let newest = batch.iter().rev().find_map(|j| match j {
            Job::Frame { ticket, .. } => Some(*ticket),
            _ => None,
        });
        for job in batch {
            let alive = match job {
                Job::Scene { page } => {
                    let scene = match &document {
                        Document::Word(w) => w.scene(page).map(PageScene::Docx).map_err(|e| e.to_string()),
                        Document::PowerPoint(p) => p.scene(page).map(PageScene::Pptx).map_err(|e| e.to_string()),
                        Document::Excel(_) => Err("use Layout/Frame/Cells for spreadsheets".into()),
                    };
                    send(Reply::Scene { page, scene })
                }
                Job::Layout { sheet } => send(Reply::Layout {
                    sheet,
                    layout: excel(&mut document).and_then(|x| x.layout(sheet).map_err(|e| e.to_string())),
                }),
                Job::Frame { ticket, .. } if Some(ticket) != newest => true,
                Job::Frame {
                    sheet,
                    viewport,
                    ratio: _,
                    ticket,
                } => {
                    let frame = excel(&mut document)
                        .and_then(|x| x.frame(sheet, viewport).map_err(|e| e.to_string()));
                    send(Reply::Frame {
                        sheet,
                        ticket,
                        frame,
                    })
                }
                Job::Cells {
                    sheet,
                    range,
                    ticket,
                    purpose,
                } => {
                    let cells = excel(&mut document)
                        .and_then(|x| x.cells(sheet, range).map_err(|e| e.to_string()));
                    send(match purpose {
                        Purpose::Read => Reply::Cells {
                            sheet,
                            range,
                            ticket,
                            cells,
                        },
                        Purpose::Copy => Reply::Copied {
                            sheet,
                            ticket,
                            copy: cells.map(|c| (format_tsv(&c), format_html(&c))),
                        },
                    })
                }
                Job::Position {
                    sheet,
                    cell,
                    ticket,
                } => send(Reply::Position {
                    sheet,
                    ticket,
                    rect: excel(&mut document)
                        .and_then(|x| x.position(sheet, cell[0], cell[1]).map_err(|e| e.to_string())),
                }),
                Job::Reopen { cjk, now_serial } => match open(kind, &bytes, cjk, now_serial, &send) {
                    Some(reopened) => {
                        document = reopened;
                        true
                    }
                    None => false,
                },
            };
            if !alive {
                return;
            }
        }
    }
}

fn open(
    kind: Kind,
    bytes: &[u8],
    _cjk: Option<PathBuf>,
    _now_serial: Option<f64>,
    send: &dyn Fn(Reply) -> bool,
) -> Option<Document> {
    match Document::open(kind, bytes) {
        Ok(doc) => {
            let sheets = match &doc {
                Document::Excel(x) => x.sheets.clone(),
                _ => Vec::new(),
            };
            send(Reply::Opened(Opened {
                pages: doc.pages(),
                sheets,
                wants_cjk: doc.wants_cjk(),
            }))
            .then_some(doc)
        }
        Err(e) => {
            send(Reply::Failed(format!("{e:#}"))).then_some(())?;
            None
        }
    }
}

fn excel(document: &mut Document) -> Result<&mut XlsxDocument, String> {
    match document {
        Document::Excel(x) => Ok(x.as_mut()),
        _ => Err("not a workbook".into()),
    }
}
