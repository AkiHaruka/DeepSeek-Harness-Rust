//! Linux process identity, foreground process-group signaling, and bounded tree teardown.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io;
use std::path::PathBuf;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessIdentity {
    pub pid: i32,
    pub ppid: i32,
    pub pgid: i32,
    pub start_time: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessSignal {
    Sighup,
    Sigint,
    Sigterm,
    Sigkill,
    Sigtstp,
}

impl ProcessSignal {
    pub fn parse(value: &str) -> io::Result<Self> {
        match value {
            "SIGHUP" => Ok(Self::Sighup),
            "SIGINT" => Ok(Self::Sigint),
            "SIGTERM" => Ok(Self::Sigterm),
            "SIGKILL" => Ok(Self::Sigkill),
            "SIGTSTP" => Ok(Self::Sigtstp),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unsupported signal {other}"),
            )),
        }
    }

    fn number(self) -> i32 {
        match self {
            Self::Sighup => 1,
            Self::Sigint => 2,
            Self::Sigterm => 15,
            Self::Sigkill => 9,
            Self::Sigtstp => 20,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessExit {
    pub exit_code: Option<i32>,
    pub signal: Option<&'static str>,
}

unsafe extern "C" {
    fn kill(pid: i32, signal: i32) -> i32;
    fn tcgetpgrp(fd: i32) -> i32;
    fn waitid(id_type: i32, id: u32, info: *mut SigInfo, options: i32) -> i32;
}

#[repr(C)]
struct SigInfo {
    signo: i32,
    errno: i32,
    code: i32,
    pad: i32,
    child_pid: i32,
    child_uid: i32,
    status: i32,
    rest: [u32; 25],
}

const P_PID: i32 = 1;
const WEXITED: i32 = 4;
const WNOWAIT: i32 = 0x0100_0000;
const CLD_EXITED: i32 = 1;
const CLD_KILLED: i32 = 2;
const CLD_DUMPED: i32 = 3;
const ECHILD: i32 = 10;

pub fn foreground_pgid(fd: i32) -> io::Result<Option<i32>> {
    // SAFETY: fd is the live PTY master owned by the terminal session.
    let pgid = unsafe { tcgetpgrp(fd) };
    if pgid >= 0 {
        return Ok(Some(pgid));
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(25) {
        Ok(None)
    } else {
        Err(error)
    }
}

pub fn signal_group(pgid: i32, signal: ProcessSignal) -> io::Result<()> {
    if pgid <= 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "process group id must be positive",
        ));
    }
    // SAFETY: a negative pid addresses the caller-selected process group.
    if unsafe { kill(-pgid, signal.number()) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

pub fn snapshot(root_pid: u32) -> Vec<ProcessIdentity> {
    let Ok(entries) = fs::read_dir("/proc") else {
        return Vec::new();
    };
    let mut all = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(pid) = name.to_str().and_then(|value| value.parse::<i32>().ok()) else {
            continue;
        };
        if let Some(identity) = read_identity(pid) {
            all.push(identity);
        }
    }
    tree_from(root_pid as i32, all)
}

fn read_identity(pid: i32) -> Option<ProcessIdentity> {
    let text =
        fs::read_to_string(PathBuf::from("/proc").join(pid.to_string()).join("stat")).ok()?;
    let close = text.rfind(')')?;
    let fields: Vec<&str> = text[close + 1..].split_whitespace().collect();
    let field = |index: usize| fields.get(index).copied();
    Some(ProcessIdentity {
        pid,
        ppid: field(1)?.parse().ok()?,
        pgid: field(2)?.parse().ok()?,
        start_time: field(19)?.parse().ok()?,
    })
}

fn tree_from(root_pid: i32, all: Vec<ProcessIdentity>) -> Vec<ProcessIdentity> {
    let root = all
        .iter()
        .find(|identity| identity.pid == root_pid)
        .copied();
    let mut children: HashMap<i32, Vec<ProcessIdentity>> = HashMap::new();
    for identity in all {
        children.entry(identity.ppid).or_default().push(identity);
    }
    let mut queue = vec![root_pid];
    let mut seen = HashSet::new();
    let mut tree: Vec<ProcessIdentity> = root.into_iter().collect();
    while let Some(pid) = queue.pop() {
        if !seen.insert(pid) {
            continue;
        }
        if let Some(mut members) = children.remove(&pid) {
            members.sort_by_key(|identity| identity.pid);
            for member in members {
                queue.push(member.pid);
                tree.push(member);
            }
        }
    }
    tree
}

pub fn identity_is_running(identity: ProcessIdentity) -> bool {
    read_identity(identity.pid).is_some_and(|current| current.start_time == identity.start_time)
}

fn identity_matches(identity: ProcessIdentity) -> bool {
    identity_is_running(identity)
}

fn signal_identity(identity: ProcessIdentity, signal: ProcessSignal) {
    if identity_matches(identity) {
        // SAFETY: the start-time check fences against PID reuse for this identity.
        unsafe {
            kill(identity.pid, signal.number());
        }
    }
}

pub async fn terminate_process_tree(root_pid: u32, grace: Duration) {
    let captured = snapshot(root_pid);
    let root_group = captured
        .iter()
        .find(|identity| identity.pid == root_pid as i32 && identity.pgid == identity.pid)
        .map(|identity| identity.pgid);
    for identity in captured.iter().rev() {
        signal_identity(*identity, ProcessSignal::Sigterm);
    }
    if let Some(pgid) = root_group {
        let _ = signal_group(pgid, ProcessSignal::Sigterm);
    }
    if grace > Duration::ZERO {
        tokio::time::sleep(grace).await;
    }
    let mut targets = captured.clone();
    for identity in snapshot(root_pid) {
        if !targets.iter().any(|item| item.pid == identity.pid) {
            targets.push(identity);
        }
    }
    for identity in targets.iter().rev() {
        signal_identity(*identity, ProcessSignal::Sigkill);
    }
    if let Some(pgid) = root_group {
        let _ = signal_group(pgid, ProcessSignal::Sigkill);
    }
}

pub fn observe_exit(root_pid: u32, timeout: Duration) -> io::Result<Option<ProcessExit>> {
    let deadline = Instant::now() + timeout;
    loop {
        let mut info = SigInfo {
            signo: 0,
            errno: 0,
            code: 0,
            pad: 0,
            child_pid: 0,
            child_uid: 0,
            status: 0,
            rest: [0; 25],
        };
        // SAFETY: P_PID selects one child and WNOWAIT leaves it waitable for portable-pty.
        if unsafe { waitid(P_PID, root_pid, &mut info, WEXITED | WNOWAIT) } == 0 {
            return Ok(match info.code {
                CLD_EXITED => Some(ProcessExit {
                    exit_code: Some(info.status),
                    signal: None,
                }),
                CLD_KILLED | CLD_DUMPED => Some(ProcessExit {
                    exit_code: None,
                    signal: signal_name(info.status),
                }),
                _ => None,
            });
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if error.raw_os_error() == Some(ECHILD) {
            return Ok(None);
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "timed out observing PTY child exit",
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn signal_name(signal: i32) -> Option<&'static str> {
    match signal {
        1 => Some("SIGHUP"),
        2 => Some("SIGINT"),
        9 => Some("SIGKILL"),
        15 => Some("SIGTERM"),
        20 => Some("SIGTSTP"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn terminate_process_tree_kills_descendants() {
        let mut child = tokio::process::Command::new("sh")
            .args(["-c", "sleep 30 & wait"])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let tree = snapshot(pid);
        assert!(
            tree.iter().any(|identity| identity.pid != pid as i32),
            "expected a descendant process"
        );

        terminate_process_tree(pid, Duration::from_millis(100)).await;
        let _ = child.wait().await;
        assert!(
            tree.iter().all(|identity| !identity_is_running(*identity)),
            "a process survived teardown"
        );
    }
}
