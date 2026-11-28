//! OSC 133 shell prompt/command mark scanner adapted from `opencode-rune`.

use std::collections::VecDeque;
use std::time::Instant;

const KEPT: usize = 2_000;
const BODY_MAX: usize = 64;
const PREFIX: &[u8] = b"\x1b]133;";

/// A command that finished on an OSC 133 `D;<exit>` mark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommandMark {
    pub exit: Option<i32>,
    pub ms: u32,
}

#[derive(Default)]
pub struct Osc133Tracker {
    scan: Scan,
    in_prompt: bool,
    started: Option<Instant>,
    completed: VecDeque<CommandMark>,
}

impl Osc133Tracker {
    /// Feed PTY output bytes and record any completed `A`/`B`/`C`/`D` command marks.
    /// Returns the number of new `D` (command finished) or `A` (prompt ready) transitions.
    pub fn feed(&mut self, bytes: &[u8]) -> (bool, Vec<CommandMark>) {
        let mut saw_prompt = false;
        let mut finished = Vec::new();
        let mut slice = bytes;
        while let Some((consumed, body)) = self.scan.next(slice) {
            match body.first() {
                Some(b'A') | Some(b'B') => {
                    self.in_prompt = true;
                    saw_prompt = true;
                }
                Some(b'C') => {
                    self.in_prompt = false;
                    self.started = Some(Instant::now());
                }
                Some(b'D') => {
                    self.in_prompt = false;
                    let exit = std::str::from_utf8(&body)
                        .ok()
                        .and_then(|b| b.split(';').nth(1))
                        .and_then(|c| c.trim().parse::<i32>().ok());
                    let ms = self
                        .started
                        .take()
                        .map(|t| t.elapsed().as_millis().min(u128::from(u32::MAX)) as u32)
                        .unwrap_or(0);
                    let mark = CommandMark { exit, ms };
                    self.completed.push_back(mark);
                    while self.completed.len() > KEPT {
                        self.completed.pop_front();
                    }
                    finished.push(mark);
                }
                _ => {}
            }
            slice = &slice[consumed..];
        }
        (saw_prompt, finished)
    }

    pub fn in_prompt(&self) -> bool {
        self.in_prompt
    }

    pub fn last_completed(&self) -> Option<CommandMark> {
        self.completed.back().copied()
    }

    pub fn completed_marks(&self) -> Vec<CommandMark> {
        self.completed.iter().copied().collect()
    }
}

#[derive(Default)]
struct Scan {
    matched: usize,
    body: Option<Vec<u8>>,
    esc: bool,
}

impl Scan {
    /// Returns `(bytes_consumed_up_to_and_including_terminator, osc_133_body)`.
    fn next(&mut self, bytes: &[u8]) -> Option<(usize, Vec<u8>)> {
        for (i, &b) in bytes.iter().enumerate() {
            if let Some(ref mut body) = self.body {
                let done = (self.esc && b == b'\\') || (!self.esc && (b == 0x07 || b == 0x9c));
                if done {
                    let out = self.body.take().unwrap_or_default();
                    self.esc = false;
                    self.matched = 0;
                    return Some((i + 1, out));
                }
                if self.esc {
                    // ESC followed by non-ST aborted the sequence.
                    self.body = None;
                    self.esc = false;
                    self.matched = usize::from(b == 0x1b);
                    continue;
                }
                if b == 0x1b {
                    self.esc = true;
                } else if body.len() < BODY_MAX {
                    body.push(b);
                }
                continue;
            }
            if b == PREFIX[self.matched] {
                self.matched += 1;
                if self.matched == PREFIX.len() {
                    self.matched = 0;
                    self.body = Some(Vec::new());
                }
            } else {
                self.matched = usize::from(b == 0x1b);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracks_osc133_prompt_and_command_exit() {
        let mut t = Osc133Tracker::default();
        let (prompt, done) = t.feed(b"\x1b]133;A\x07$ \x1b]133;C\x07output\n\x1b]133;D;0\x07");
        assert!(prompt);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].exit, Some(0));
    }

    #[test]
    fn handles_split_st_terminated_sequences() {
        let mut t = Osc133Tracker::default();
        assert_eq!(t.feed(b"\x1b]133;A\x1b\\ls\x1b]133;C\x1b\\").1.len(), 0);
        let (_, done) = t.feed(b"\x1b]133;D;42\x1b\\");
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].exit, Some(42));
    }
}
