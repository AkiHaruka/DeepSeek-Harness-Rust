//! Cross-platform OS-level process confinement:
//! - Linux: functionally probed `bwrap` with automatic fallback to in-process Landlock ABI v1-v5 (`exit(125)` on setup failure).
//! - macOS: `/usr/bin/sandbox-exec` SBPL write-confinement profile.
//! - Windows: `CreateRestrictedToken(WRITE_RESTRICTED)` + explicit file/dir ACEs + Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`).

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::ExitStatus;

use tokio::io::AsyncRead;

use crate::SandboxMode;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfinementKind {
    None,
    LinuxBwrap,
    LinuxLandlock,
    MacOsSandboxExec,
    WindowsRestrictedTokenAcl,
}

#[derive(Debug, Clone)]
pub struct OsConfinementSpec {
    pub mode: SandboxMode,
    pub workspace_root: PathBuf,
    pub additional_writable_roots: Vec<PathBuf>,
    pub temp_root: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct ConfinementProbe {
    pub supported: bool,
    pub kind: ConfinementKind,
    pub detail: String,
}

pub trait ConfinedChildControl: Send + Sync {
    fn pid(&self) -> Option<u32>;
    fn kill(&self) -> io::Result<()>;
}

/// Unified handle for either a Tokio `Child` (Unix/unconfined) or a Windows
/// Restricted Token + Job Object child process.
pub struct SpawnedConfinedChild {
    pub kind: ConfinementKind,
    pub pid: Option<u32>,
    pub stdout: Option<Pin<Box<dyn AsyncRead + Send>>>,
    pub stderr: Option<Pin<Box<dyn AsyncRead + Send>>>,
    wait_fut: Pin<Box<dyn std::future::Future<Output = io::Result<ExitStatus>> + Send>>,
    control: Box<dyn ConfinedChildControl>,
}

impl SpawnedConfinedChild {
    pub fn from_tokio(kind: ConfinementKind, mut child: tokio::process::Child) -> Self {
        let pid = child.id();
        let stdout = child
            .stdout
            .take()
            .map(|r| Box::pin(r) as Pin<Box<dyn AsyncRead + Send>>);
        let stderr = child
            .stderr
            .take()
            .map(|r| Box::pin(r) as Pin<Box<dyn AsyncRead + Send>>);
        let kill_flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        struct TokioCtrl {
            pid: Option<u32>,
            kill_flag: std::sync::Arc<std::sync::atomic::AtomicBool>,
        }
        impl ConfinedChildControl for TokioCtrl {
            fn pid(&self) -> Option<u32> {
                self.pid
            }
            fn kill(&self) -> io::Result<()> {
                self.kill_flag
                    .store(true, std::sync::atomic::Ordering::Release);
                Ok(())
            }
        }
        let kf = std::sync::Arc::clone(&kill_flag);
        let wait_fut = Box::pin(async move {
            // Poll cancel flag lightly via a short notify loop alongside wait.
            let status = loop {
                if kf.load(std::sync::atomic::Ordering::Acquire) {
                    let _ = child.start_kill();
                }
                match child.try_wait()? {
                    Some(st) => break st,
                    None => tokio::time::sleep(std::time::Duration::from_millis(15)).await,
                }
            };
            Ok(status)
        });
        Self {
            kind,
            pid,
            stdout,
            stderr,
            wait_fut,
            control: Box::new(TokioCtrl { pid, kill_flag }),
        }
    }

    pub fn kill_handle(&self) -> Option<u32> {
        self.control.pid()
    }

    pub fn request_kill(&self) -> io::Result<()> {
        self.control.kill()
    }

    pub async fn wait(self) -> io::Result<ExitStatus> {
        self.wait_fut.await
    }

    pub fn into_parts(self) -> ConfinedChildParts {
        (
            self.pid,
            self.stdout,
            self.stderr,
            self.wait_fut,
            self.control,
        )
    }
}

pub type ConfinedChildParts = (
    Option<u32>,
    Option<Pin<Box<dyn AsyncRead + Send>>>,
    Option<Pin<Box<dyn AsyncRead + Send>>>,
    Pin<Box<dyn std::future::Future<Output = io::Result<ExitStatus>> + Send>>,
    Box<dyn ConfinedChildControl>,
);

pub fn probe_os_confinement(mode: SandboxMode) -> ConfinementProbe {
    if mode == SandboxMode::DangerFullAccess {
        return ConfinementProbe {
            supported: true,
            kind: ConfinementKind::None,
            detail: "danger-full-access requires no OS filesystem restriction".into(),
        };
    }

    #[cfg(target_os = "windows")]
    {
        ConfinementProbe {
            supported: true,
            kind: ConfinementKind::WindowsRestrictedTokenAcl,
            detail: "Windows CreateRestrictedToken(WRITE_RESTRICTED) + explicit ACLs + JobObject".into(),
        }
    }

    #[cfg(target_os = "linux")]
    {
        match linux_imp::select_runner() {
            Ok(selection) => ConfinementProbe {
                supported: true,
                kind: selection.kind(),
                detail: selection.detail(),
            },
            Err(error) => ConfinementProbe {
                supported: false,
                kind: ConfinementKind::None,
                detail: error.to_string(),
            },
        }
    }

    #[cfg(target_os = "macos")]
    {
        if Path::new("/usr/bin/sandbox-exec").is_file() {
            ConfinementProbe {
                supported: true,
                kind: ConfinementKind::MacOsSandboxExec,
                detail: "macOS /usr/bin/sandbox-exec SBPL profile".into(),
            }
        } else {
            ConfinementProbe {
                supported: false,
                kind: ConfinementKind::None,
                detail: "/usr/bin/sandbox-exec not present".into(),
            }
        }
    }

    #[cfg(not(any(target_os = "windows", target_os = "linux", target_os = "macos")))]
    {
        ConfinementProbe {
            supported: false,
            kind: ConfinementKind::None,
            detail: "no OS sandbox backend on this platform".into(),
        }
    }
}

/// Spawn `program` with OS-level confinement appropriate for `spec.mode`.
pub fn spawn_confined_command(
    spec: &OsConfinementSpec,
    program: &str,
    args: &[String],
    cwd: &Path,
    env_overrides: &HashMap<String, String>,
) -> anyhow::Result<SpawnedConfinedChild> {
    if spec.mode == SandboxMode::DangerFullAccess {
        return spawn_unconfined(program, args, cwd, env_overrides);
    }

    #[cfg(target_os = "windows")]
    {
        windows_imp::spawn_windows_confined(spec, program, args, cwd, env_overrides)
    }

    #[cfg(target_os = "linux")]
    {
        linux_imp::spawn_linux_confined(spec, program, args, cwd, env_overrides)
    }

    #[cfg(target_os = "macos")]
    {
        macos_imp::spawn_macos_confined(spec, program, args, cwd, env_overrides)
    }

    #[cfg(not(any(target_os = "windows", target_os = "linux", target_os = "macos")))]
    {
        anyhow::bail!(
            "OS confinement requested for mode {:?}, but no sandbox backend exists on this OS",
            spec.mode
        );
    }
}

fn spawn_unconfined(
    program: &str,
    args: &[String],
    cwd: &Path,
    env_overrides: &HashMap<String, String>,
) -> anyhow::Result<SpawnedConfinedChild> {
    use std::process::Stdio;
    let mut cmd = tokio::process::Command::new(program);
    cmd.args(args)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    for (k, v) in env_overrides {
        cmd.env(k, v);
    }
    let child = cmd.spawn()?;
    Ok(SpawnedConfinedChild::from_tokio(ConfinementKind::None, child))
}

#[cfg(target_os = "linux")]
mod linux_imp {
    use super::*;
    use crate::{
        SandboxExecutionPolicy, canonical_workspace_root, validated_additional_root,
        workspace_writable_roots,
    };
    use landlock::{
        ABI, Access, AccessFs, PathBeneath, PathFd, Ruleset, RulesetAttr, RulesetCreated,
        RulesetCreatedAttr, RulesetStatus,
    };
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};
    use std::sync::OnceLock;
    use std::time::{Duration, Instant};

    const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
    const LANDLOCK_ABI: ABI = ABI::V5;
    const LANDLOCK_FATAL: &[u8] = b"landlock-run: confinement setup failed\n";
    const LANDLOCK_PARTIAL: &[u8] = b"landlock-run: partial enforcement (older Landlock ABI)\n";

    unsafe extern "C" {
        fn write(fd: i32, buffer: *const std::ffi::c_void, count: usize) -> isize;
        fn _exit(status: i32) -> !;
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum LinuxRunner {
        Bwrap,
        Landlock,
    }

    #[derive(Debug, Clone, Copy)]
    pub(super) struct LinuxSelection {
        runner: LinuxRunner,
    }

    impl LinuxSelection {
        pub(super) fn kind(self) -> ConfinementKind {
            match self.runner {
                LinuxRunner::Bwrap => ConfinementKind::LinuxBwrap,
                LinuxRunner::Landlock => ConfinementKind::LinuxLandlock,
            }
        }

        pub(super) fn detail(self) -> String {
            match self.runner {
                LinuxRunner::Bwrap => "bubblewrap (bwrap) namespace confinement".into(),
                LinuxRunner::Landlock => {
                    "Linux Landlock ABI v1-v5 with kernel compatibility negotiation".into()
                }
            }
        }
    }

    static DEFAULT_SELECTION: OnceLock<std::result::Result<LinuxSelection, String>> =
        OnceLock::new();

    pub fn select_runner() -> anyhow::Result<LinuxSelection> {
        DEFAULT_SELECTION
            .get_or_init(|| {
                select_runner_with(probe_bwrap, probe_landlock).map_err(|error| error.to_string())
            })
            .clone()
            .map_err(anyhow::Error::msg)
    }

    fn select_runner_with(
        probe_bwrap: impl FnOnce() -> bool,
        probe_landlock: impl FnOnce() -> bool,
    ) -> anyhow::Result<LinuxSelection> {
        if probe_bwrap() {
            return Ok(LinuxSelection {
                runner: LinuxRunner::Bwrap,
            });
        }
        if probe_landlock() {
            return Ok(LinuxSelection {
                runner: LinuxRunner::Landlock,
            });
        }
        anyhow::bail!("sandbox-local: no usable Linux confinement runner (bwrap and Landlock)")
    }

    fn bwrap_profile_args(mode: SandboxMode, writable_roots: &[PathBuf]) -> Vec<String> {
        let mut args = vec![
            "--ro-bind".into(),
            "/".into(),
            "/".into(),
            "--dev".into(),
            "/dev".into(),
            "--unshare-pid".into(),
            "--proc".into(),
            "/proc".into(),
            "--die-with-parent".into(),
        ];
        if mode == SandboxMode::WorkspaceWrite {
            args.extend(["--tmpfs".into(), "/tmp".into()]);
            for root in writable_roots {
                let root = root.to_string_lossy().into_owned();
                args.extend(["--bind".into(), root.clone(), root]);
            }
        }
        args
    }

    fn probe_bwrap() -> bool {
        let mut command = Command::new("bwrap");
        command
            .args(bwrap_profile_args(SandboxMode::ReadOnly, &[]))
            .arg("--")
            .arg("true")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        run_probe(command)
    }

    fn probe_landlock() -> bool {
        let mut command = Command::new("/bin/true");
        // SAFETY: the child only builds/enforces Landlock and exits directly.
        unsafe {
            command.pre_exec(|| match apply_landlock(&[]) {
                Ok(_) => _exit(0),
                Err(_) => {
                    write_stderr(LANDLOCK_FATAL);
                    _exit(125)
                }
            });
        }
        run_probe(command)
    }

    fn run_probe(mut command: Command) -> bool {
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(_) => return false,
        };
        let deadline = Instant::now() + PROBE_TIMEOUT;
        loop {
            match child.try_wait() {
                Ok(Some(status)) => return status.success(),
                Ok(None) => {}
                Err(_) => return false,
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                return false;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn write_stderr(message: &'static [u8]) {
        // SAFETY: message is a static byte slice and fd 2 is inherited stderr.
        unsafe {
            write(2, message.as_ptr().cast(), message.len());
        }
    }

    fn resolved_writable_roots(spec: &OsConfinementSpec) -> anyhow::Result<Vec<PathBuf>> {
        let policy = SandboxExecutionPolicy {
            mode: spec.mode,
            workspace_root: spec.workspace_root.clone(),
            additional_writable_roots: if spec.mode == SandboxMode::WorkspaceWrite {
                spec.additional_writable_roots
                    .iter()
                    .map(|root| validated_additional_root(root))
                    .collect::<anyhow::Result<Vec<_>>>()?
            } else {
                Vec::new()
            },
        };
        workspace_writable_roots(&policy)
    }

    pub fn spawn_linux_confined(
        spec: &OsConfinementSpec,
        program: &str,
        args: &[String],
        cwd: &Path,
        env_overrides: &HashMap<String, String>,
    ) -> anyhow::Result<SpawnedConfinedChild> {
        let writable_roots = resolved_writable_roots(spec)?;
        let selection = select_runner()?;
        match selection.runner {
            LinuxRunner::Bwrap => {
                let mut bwrap_args = bwrap_profile_args(spec.mode, &writable_roots);
                bwrap_args.push("--".into());
                bwrap_args.push(program.to_string());
                bwrap_args.extend(args.iter().cloned());

                let mut command = tokio::process::Command::new("bwrap");
                command
                    .args(&bwrap_args)
                    .current_dir(cwd)
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .kill_on_drop(true)
                    .process_group(0);
                for (key, value) in env_overrides {
                    command.env(key, value);
                }
                let child = command.spawn()?;
                Ok(SpawnedConfinedChild::from_tokio(
                    ConfinementKind::LinuxBwrap,
                    child,
                ))
            }
            LinuxRunner::Landlock => {
                let mut landlock_roots = writable_roots;
                if spec.mode == SandboxMode::WorkspaceWrite {
                    let tmp = canonical_workspace_root(Path::new("/tmp"));
                    if !landlock_roots.contains(&tmp) {
                        landlock_roots.push(tmp);
                    }
                }

                let mut command = tokio::process::Command::new(program);
                command
                    .args(args)
                    .current_dir(cwd)
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .kill_on_drop(true)
                    .process_group(0);
                for (key, value) in env_overrides {
                    command.env(key, value);
                }

                // SAFETY: the child only builds/enforces Landlock and exits directly on failure.
                unsafe {
                    command.pre_exec(move || match apply_landlock(&landlock_roots) {
                        Ok(status) => {
                            if status.ruleset == RulesetStatus::PartiallyEnforced {
                                write_stderr(LANDLOCK_PARTIAL);
                            }
                            Ok(())
                        }
                        Err(_) => {
                            write_stderr(LANDLOCK_FATAL);
                            _exit(125)
                        }
                    });
                }

                let child = command.spawn()?;
                Ok(SpawnedConfinedChild::from_tokio(
                    ConfinementKind::LinuxLandlock,
                    child,
                ))
            }
        }
    }

    fn create_landlock_ruleset(writable_roots: &[PathBuf]) -> anyhow::Result<RulesetCreated> {
        let all_fs = AccessFs::from_all(LANDLOCK_ABI);
        let read_fs = AccessFs::from_read(LANDLOCK_ABI);
        let file_fs = AccessFs::from_file(LANDLOCK_ABI);
        let mut created = Ruleset::default().handle_access(all_fs)?.create()?;

        let root_fd = PathFd::new("/")?;
        created = created.add_rule(PathBeneath::new(root_fd, read_fs))?;
        let null_fd = PathFd::new("/dev/null")?;
        created = created.add_rule(PathBeneath::new(null_fd, file_fs))?;
        for root in writable_roots {
            let fd = PathFd::new(root)?;
            created = created.add_rule(PathBeneath::new(fd, all_fs))?;
        }
        Ok(created)
    }

    fn apply_landlock(writable_roots: &[PathBuf]) -> anyhow::Result<landlock::RestrictionStatus> {
        let status = create_landlock_ruleset(writable_roots)?.restrict_self()?;
        if status.ruleset == RulesetStatus::NotEnforced || !status.no_new_privs {
            anyhow::bail!("landlock ruleset not enforced by kernel");
        }
        Ok(status)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn bwrap_profile_matches_upstream() {
            let read_only = bwrap_profile_args(SandboxMode::ReadOnly, &[]);
            assert_eq!(
                read_only,
                vec![
                    "--ro-bind",
                    "/",
                    "/",
                    "--dev",
                    "/dev",
                    "--unshare-pid",
                    "--proc",
                    "/proc",
                    "--die-with-parent"
                ]
            );

            let dir = tempfile::tempdir().unwrap();
            let workspace = canonical_workspace_root(&dir.path().join("workspace"));
            let extra = canonical_workspace_root(&dir.path().join("extra"));
            std::fs::create_dir_all(&workspace).unwrap();
            std::fs::create_dir_all(&extra).unwrap();
            let workspace = workspace.to_string_lossy().into_owned();
            let extra = extra.to_string_lossy().into_owned();
            let writable = bwrap_profile_args(
                SandboxMode::WorkspaceWrite,
                &[PathBuf::from(&workspace), PathBuf::from(&extra)],
            );
            assert_eq!(
                writable,
                vec![
                    "--ro-bind",
                    "/",
                    "/",
                    "--dev",
                    "/dev",
                    "--unshare-pid",
                    "--proc",
                    "/proc",
                    "--die-with-parent",
                    "--tmpfs",
                    "/tmp",
                    "--bind",
                    &workspace,
                    &workspace,
                    "--bind",
                    &extra,
                    &extra
                ]
            );
        }

        #[test]
        fn runner_selection_probes_bwrap_first() {
            let selected =
                select_runner_with(|| true, || panic!("Landlock probe must not run")).unwrap();
            assert_eq!(selected.runner, LinuxRunner::Bwrap);
        }

        #[test]
        fn runner_selection_falls_back_to_landlock() {
            let selected = select_runner_with(|| false, || true).unwrap();
            assert_eq!(selected.runner, LinuxRunner::Landlock);
        }

        #[test]
        fn runner_selection_fails_closed_when_both_probes_fail() {
            let error = select_runner_with(|| false, || false).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("no usable Linux confinement runner")
            );
        }

        #[test]
        fn landlock_missing_root_is_an_error() {
            let dir = tempfile::tempdir().unwrap();
            let missing = dir.path().join("missing");
            let error = create_landlock_ruleset(&[missing]).unwrap_err();
            assert!(error.to_string().contains("No such file or directory"));
        }
    }
}

#[cfg(target_os = "macos")]
mod macos_imp {
    use super::*;
    use std::process::Stdio;

    fn escape_sbpl(path: &Path) -> String {
        path.to_string_lossy()
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
    }

    pub fn build_sbpl_profile(spec: &OsConfinementSpec) -> String {
        let mut rules = String::from(
            "(version 1)\n(allow default)\n(deny file-write*)\n(allow file-write* (literal \"/dev/null\"))\n",
        );
        if spec.mode == SandboxMode::WorkspaceWrite {
            rules.push_str("(allow file-write* (subpath \"/tmp\") (subpath \"/private/tmp\"))\n");
            let mut roots = vec![spec.workspace_root.clone()];
            roots.extend(spec.additional_writable_roots.iter().cloned());
            if let Some(ref tr) = spec.temp_root {
                roots.push(tr.clone());
            }
            for root in roots {
                let canon = std::fs::canonicalize(&root).unwrap_or(root);
                rules.push_str(&format!(
                    "(allow file-write* (subpath \"{}\"))\n",
                    escape_sbpl(&canon)
                ));
            }
        }
        rules
    }

    pub fn spawn_macos_confined(
        spec: &OsConfinementSpec,
        program: &str,
        args: &[String],
        cwd: &Path,
        env_overrides: &HashMap<String, String>,
    ) -> anyhow::Result<SpawnedConfinedChild> {
        let profile = build_sbpl_profile(spec);
        let mut sb_args = vec!["-p".to_string(), profile, program.to_string()];
        sb_args.extend(args.iter().cloned());

        let mut cmd = tokio::process::Command::new("/usr/bin/sandbox-exec");
        cmd.args(&sb_args)
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .process_group(0);
        for (k, v) in env_overrides {
            cmd.env(k, v);
        }
        let child = cmd.spawn()?;
        Ok(SpawnedConfinedChild::from_tokio(
            ConfinementKind::MacOsSandboxExec,
            child,
        ))
    }
}

#[cfg(target_os = "windows")]
mod windows_imp {
    use super::*;
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::io::FromRawHandle;
    use std::os::windows::process::ExitStatusExt;
    use std::ptr;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    use windows_sys::Win32::Foundation::{
        CloseHandle, ERROR_SUCCESS, HANDLE, HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE, LocalFree,
        SetHandleInformation,
    };
    use windows_sys::Win32::Security::Authorization::{
        EXPLICIT_ACCESS_W, GRANT_ACCESS, GetNamedSecurityInfoW, REVOKE_ACCESS, SE_FILE_OBJECT,
        SetEntriesInAclW, SetNamedSecurityInfoW, TRUSTEE_IS_SID, TRUSTEE_IS_UNKNOWN, TRUSTEE_W,
    };
    use windows_sys::Win32::Security::{
        ACL, AllocateAndInitializeSid, CONTAINER_INHERIT_ACE, CopySid, CreateRestrictedToken,
        CreateWellKnownSid, DACL_SECURITY_INFORMATION, DISABLE_MAX_PRIVILEGE, FreeSid,
        GetLengthSid, GetTokenInformation, OBJECT_INHERIT_ACE, PSECURITY_DESCRIPTOR, PSID,
        SECURITY_ATTRIBUTES, SID_AND_ATTRIBUTES, SID_IDENTIFIER_AUTHORITY, SetTokenInformation,
        TOKEN_ADJUST_DEFAULT, TOKEN_ASSIGN_PRIMARY, TOKEN_DEFAULT_DACL, TOKEN_DUPLICATE,
        TOKEN_GROUPS, TOKEN_QUERY, TokenDefaultDacl, TokenGroups, WRITE_RESTRICTED, WinWorldSid,
    };
    use windows_sys::Win32::Storage::FileSystem::FILE_ALL_ACCESS;
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject, TerminateJobObject,
    };
    use windows_sys::Win32::System::Pipes::CreatePipe;
    use windows_sys::Win32::System::Threading::{
        CREATE_UNICODE_ENVIRONMENT, CreateProcessAsUserW, GetCurrentProcess, GetExitCodeProcess,
        INFINITE, OpenProcessToken, PROCESS_INFORMATION, STARTF_USESTDHANDLES, STARTUPINFOW,
        WaitForSingleObject,
    };

    const SE_GROUP_LOGON_ID_MASK: u32 = 0xC000_0000;
    const SECURITY_MAX_SID_BYTES: u32 = 68;

    static SID_COUNTER: AtomicU32 = AtomicU32::new(1);

    enum SidStorage {
        HeapAlloc(PSID),
        Bytes(Vec<u8>),
    }

    struct OwnedSid(SidStorage);
    unsafe impl Send for OwnedSid {}
    unsafe impl Sync for OwnedSid {}

    impl OwnedSid {
        fn as_ptr(&self) -> PSID {
            match &self.0 {
                SidStorage::HeapAlloc(p) => *p,
                SidStorage::Bytes(buf) => buf.as_ptr() as PSID,
            }
        }

        fn new_ephemeral() -> io::Result<Self> {
            // S-1-5-5-0-<pid>-<seq>: ephemeral capability SID for restricted write checks.
            let authority = SID_IDENTIFIER_AUTHORITY {
                Value: [0, 0, 0, 0, 0, 5],
            };
            let pid = std::process::id();
            let seq = SID_COUNTER.fetch_add(1, Ordering::Relaxed);
            let mut psid: PSID = ptr::null_mut();
            let ok = unsafe {
                AllocateAndInitializeSid(&authority, 3, 5, pid, seq, 0, 0, 0, 0, 0, &mut psid)
            };
            if ok == 0 || psid.is_null() {
                return Err(io::Error::last_os_error());
            }
            Ok(Self(SidStorage::HeapAlloc(psid)))
        }

        fn world_sid() -> io::Result<Self> {
            let mut buf = vec![0u8; SECURITY_MAX_SID_BYTES as usize];
            let mut size = SECURITY_MAX_SID_BYTES;
            let ok = unsafe {
                CreateWellKnownSid(
                    WinWorldSid,
                    ptr::null_mut(),
                    buf.as_mut_ptr().cast(),
                    &mut size,
                )
            };
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
            buf.truncate(size as usize);
            Ok(Self(SidStorage::Bytes(buf)))
        }

        fn logon_sid_from_token(token: HANDLE) -> io::Result<Self> {
            let mut needed = 0u32;
            unsafe {
                GetTokenInformation(token, TokenGroups, ptr::null_mut(), 0, &mut needed);
            }
            if needed == 0 {
                return Err(io::Error::last_os_error());
            }
            let mut buf = vec![0u8; needed as usize];
            let ok = unsafe {
                GetTokenInformation(
                    token,
                    TokenGroups,
                    buf.as_mut_ptr().cast(),
                    needed,
                    &mut needed,
                )
            };
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
            let tg = unsafe { &*(buf.as_ptr().cast::<TOKEN_GROUPS>()) };
            let groups = unsafe {
                std::slice::from_raw_parts(tg.Groups.as_ptr(), tg.GroupCount as usize)
            };
            for g in groups {
                if (g.Attributes & SE_GROUP_LOGON_ID_MASK) == SE_GROUP_LOGON_ID_MASK
                    && !g.Sid.is_null()
                {
                    let len = unsafe { GetLengthSid(g.Sid) };
                    if len == 0 {
                        return Err(io::Error::last_os_error());
                    }
                    let mut copy = vec![0u8; len as usize];
                    let ok_copy = unsafe { CopySid(len, copy.as_mut_ptr().cast(), g.Sid) };
                    if ok_copy == 0 {
                        return Err(io::Error::last_os_error());
                    }
                    return Ok(Self(SidStorage::Bytes(copy)));
                }
            }
            Err(io::Error::new(
                io::ErrorKind::NotFound,
                "no logon SID found on current process token",
            ))
        }
    }

    impl Drop for OwnedSid {
        fn drop(&mut self) {
            if let SidStorage::HeapAlloc(psid) = self.0
                && !psid.is_null()
            {
                unsafe { FreeSid(psid) };
            }
        }
    }

    struct OwnedHandle(HANDLE);
    unsafe impl Send for OwnedHandle {}
    unsafe impl Sync for OwnedHandle {}

    impl Drop for OwnedHandle {
        fn drop(&mut self) {
            if !self.0.is_null() && self.0 != INVALID_HANDLE_VALUE {
                unsafe { CloseHandle(self.0) };
                self.0 = ptr::null_mut();
            }
        }
    }

    struct AclGrantGuard {
        sid: OwnedSid,
        granted_paths: Vec<PathBuf>,
    }

    impl Drop for AclGrantGuard {
        fn drop(&mut self) {
            for p in &self.granted_paths {
                let _ = modify_path_dacl(p, self.sid.as_ptr(), REVOKE_ACCESS, 0);
            }
        }
    }

    fn set_token_default_dacl_grant(token: HANDLE, sid: PSID) -> io::Result<()> {
        let mut needed = 0u32;
        unsafe {
            GetTokenInformation(token, TokenDefaultDacl, ptr::null_mut(), 0, &mut needed);
        }
        if needed == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut buf = vec![0u8; needed as usize];
        let ok = unsafe {
            GetTokenInformation(
                token,
                TokenDefaultDacl,
                buf.as_mut_ptr().cast(),
                needed,
                &mut needed,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        let cur = unsafe { (*(buf.as_ptr().cast::<TOKEN_DEFAULT_DACL>())).DefaultDacl };
        let ea = EXPLICIT_ACCESS_W {
            grfAccessPermissions: FILE_ALL_ACCESS,
            grfAccessMode: GRANT_ACCESS,
            grfInheritance: OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE,
            Trustee: TRUSTEE_W {
                pMultipleTrustee: ptr::null_mut(),
                MultipleTrusteeOperation: 0,
                TrusteeForm: TRUSTEE_IS_SID,
                TrusteeType: TRUSTEE_IS_UNKNOWN,
                ptstrName: sid.cast(),
            },
        };
        let mut new_dacl: *mut ACL = ptr::null_mut();
        let rc = unsafe { SetEntriesInAclW(1, &ea, cur, &mut new_dacl) };
        if rc != ERROR_SUCCESS || new_dacl.is_null() {
            return Err(io::Error::from_raw_os_error(rc as i32));
        }
        let next = TOKEN_DEFAULT_DACL {
            DefaultDacl: new_dacl,
        };
        let ok_set = unsafe {
            SetTokenInformation(
                token,
                TokenDefaultDacl,
                (&raw const next).cast(),
                std::mem::size_of::<TOKEN_DEFAULT_DACL>() as u32,
            )
        };
        unsafe { LocalFree(new_dacl.cast()) };
        if ok_set == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn to_wide_nul(s: &OsStr) -> Vec<u16> {
        s.encode_wide().chain(std::iter::once(0)).collect()
    }

    fn modify_path_dacl(
        path: &Path,
        sid: PSID,
        mode: i32,
        permissions: u32,
    ) -> io::Result<()> {
        let wide = to_wide_nul(path.as_os_str());
        let mut old_dacl: *mut ACL = ptr::null_mut();
        let mut sd: PSECURITY_DESCRIPTOR = ptr::null_mut();
        let rc = unsafe {
            GetNamedSecurityInfoW(
                wide.as_ptr(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                ptr::null_mut(),
                ptr::null_mut(),
                &mut old_dacl,
                ptr::null_mut(),
                &mut sd,
            )
        };
        if rc != ERROR_SUCCESS {
            return Err(io::Error::from_raw_os_error(rc as i32));
        }

        let ea = EXPLICIT_ACCESS_W {
            grfAccessPermissions: permissions,
            grfAccessMode: mode,
            grfInheritance: OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE,
            Trustee: TRUSTEE_W {
                pMultipleTrustee: ptr::null_mut(),
                MultipleTrusteeOperation: 0,
                TrusteeForm: TRUSTEE_IS_SID,
                TrusteeType: TRUSTEE_IS_UNKNOWN,
                ptstrName: sid.cast(),
            },
        };

        let mut new_dacl: *mut ACL = ptr::null_mut();
        let rc2 = unsafe { SetEntriesInAclW(1, &ea, old_dacl, &mut new_dacl) };
        if rc2 != ERROR_SUCCESS {
            if !sd.is_null() {
                unsafe { LocalFree(sd.cast()) };
            }
            return Err(io::Error::from_raw_os_error(rc2 as i32));
        }

        let rc3 = unsafe {
            SetNamedSecurityInfoW(
                wide.as_ptr(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                ptr::null_mut(),
                ptr::null_mut(),
                new_dacl,
                ptr::null_mut(),
            )
        };

        if !new_dacl.is_null() {
            unsafe { LocalFree(new_dacl.cast()) };
        }
        if !sd.is_null() {
            unsafe { LocalFree(sd.cast()) };
        }

        if rc3 != ERROR_SUCCESS {
            return Err(io::Error::from_raw_os_error(rc3 as i32));
        }
        Ok(())
    }

    fn resolve_program_on_path(program: &str) -> String {
        let p = Path::new(program);
        if p.components().count() > 1 || p.is_absolute() {
            return program.to_string();
        }
        if let Some(path_var) = std::env::var_os("PATH") {
            let exts: Vec<String> = if p.extension().is_some() {
                vec![String::new()]
            } else {
                vec![".exe".into(), ".cmd".into(), ".bat".into(), String::new()]
            };
            for dir in std::env::split_paths(&path_var) {
                for ext in &exts {
                    let candidate = dir.join(format!("{program}{ext}"));
                    if candidate.is_file() {
                        return candidate.to_string_lossy().into_owned();
                    }
                }
            }
        }
        program.to_string()
    }

    fn quote_windows_arg(arg: &str) -> String {
        if !arg.is_empty() && !arg.contains([' ', '\t', '"']) {
            return arg.to_string();
        }
        let mut out = String::from("\"");
        let mut backslashes = 0usize;
        for ch in arg.chars() {
            match ch {
                '\\' => backslashes += 1,
                '"' => {
                    out.extend(std::iter::repeat_n('\\', backslashes * 2 + 1));
                    out.push('"');
                    backslashes = 0;
                }
                c => {
                    out.extend(std::iter::repeat_n('\\', backslashes));
                    out.push(c);
                    backslashes = 0;
                }
            }
        }
        out.extend(std::iter::repeat_n('\\', backslashes * 2));
        out.push('"');
        out
    }

    fn build_environment_block(overrides: &HashMap<String, String>) -> Vec<u16> {
        let mut merged: std::collections::BTreeMap<String, (String, String)> =
            std::collections::BTreeMap::new();
        for (k, v) in std::env::vars_os() {
            let ks = k.to_string_lossy().into_owned();
            let vs = v.to_string_lossy().into_owned();
            merged.insert(ks.to_ascii_uppercase(), (ks, vs));
        }
        for (k, v) in overrides {
            merged.insert(k.to_ascii_uppercase(), (k.clone(), v.clone()));
        }
        let mut block: Vec<u16> = Vec::new();
        for (_, (k, v)) in merged {
            block.extend(OsStr::new(&format!("{k}={v}")).encode_wide());
            block.push(0);
        }
        block.push(0);
        block
    }

    fn create_inheritable_pipe() -> io::Result<(OwnedHandle, OwnedHandle)> {
        let sa = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: ptr::null_mut(),
            bInheritHandle: 1,
        };
        let mut r: HANDLE = ptr::null_mut();
        let mut w: HANDLE = ptr::null_mut();
        let ok = unsafe { CreatePipe(&mut r, &mut w, &sa, 0) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok((OwnedHandle(r), OwnedHandle(w)))
    }

    pub fn spawn_windows_confined(
        spec: &OsConfinementSpec,
        program: &str,
        args: &[String],
        cwd: &Path,
        env_overrides: &HashMap<String, String>,
    ) -> anyhow::Result<SpawnedConfinedChild> {
        let sid = OwnedSid::new_ephemeral()?;
        let world_sid = OwnedSid::world_sid()?;

        let mut granted_paths = Vec::new();
        if spec.mode == SandboxMode::WorkspaceWrite {
            let mut candidates = vec![spec.workspace_root.clone()];
            candidates.extend(spec.additional_writable_roots.iter().cloned());
            if let Some(ref tr) = spec.temp_root {
                candidates.push(tr.clone());
            }
            for root in candidates {
                if root.exists() {
                    modify_path_dacl(&root, sid.as_ptr(), GRANT_ACCESS, FILE_ALL_ACCESS)?;
                    granted_paths.push(root);
                }
            }
        }
        let acl_guard = AclGrantGuard { sid, granted_paths };

        // Acquire current primary token and restrict write access via WRITE_RESTRICTED + DISABLE_MAX_PRIVILEGE.
        let mut cur_token_raw: HANDLE = ptr::null_mut();
        let ok = unsafe {
            OpenProcessToken(
                GetCurrentProcess(),
                TOKEN_QUERY | TOKEN_DUPLICATE | TOKEN_ASSIGN_PRIMARY | TOKEN_ADJUST_DEFAULT,
                &mut cur_token_raw,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error().into());
        }
        let cur_token = OwnedHandle(cur_token_raw);
        let logon_sid = OwnedSid::logon_sid_from_token(cur_token.0)?;

        // ReadOnly: [logon_sid, Everyone]; WorkspaceWrite: [logon_sid, Everyone, capability_sid].
        let mut restricting_sids = vec![
            SID_AND_ATTRIBUTES {
                Sid: logon_sid.as_ptr(),
                Attributes: 0,
            },
            SID_AND_ATTRIBUTES {
                Sid: world_sid.as_ptr(),
                Attributes: 0,
            },
        ];
        if spec.mode == SandboxMode::WorkspaceWrite {
            restricting_sids.push(SID_AND_ATTRIBUTES {
                Sid: acl_guard.sid.as_ptr(),
                Attributes: 0,
            });
        }
        let mut restricted_raw: HANDLE = ptr::null_mut();
        let ok_res = unsafe {
            CreateRestrictedToken(
                cur_token.0,
                DISABLE_MAX_PRIVILEGE | WRITE_RESTRICTED,
                0,
                ptr::null(),
                0,
                ptr::null(),
                restricting_sids.len() as u32,
                restricting_sids.as_ptr(),
                &mut restricted_raw,
            )
        };
        if ok_res == 0 {
            return Err(io::Error::last_os_error().into());
        }
        let restricted_token = OwnedHandle(restricted_raw);
        let dacl_sid = if spec.mode == SandboxMode::WorkspaceWrite {
            acl_guard.sid.as_ptr()
        } else {
            world_sid.as_ptr()
        };
        set_token_default_dacl_grant(restricted_token.0, dacl_sid)?;

        // Create pipes for stdin (closed EOF), stdout, stderr.
        let (stdin_r, _stdin_w) = create_inheritable_pipe()?;
        let (stdout_r, stdout_w) = create_inheritable_pipe()?;
        let (stderr_r, stderr_w) = create_inheritable_pipe()?;

        unsafe {
            SetHandleInformation(stdout_r.0, HANDLE_FLAG_INHERIT, 0);
            SetHandleInformation(stderr_r.0, HANDLE_FLAG_INHERIT, 0);
        }

        let resolved_prog = resolve_program_on_path(program);
        let cmd_is_cmd_exe = Path::new(&resolved_prog)
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.eq_ignore_ascii_case("cmd.exe") || n.eq_ignore_ascii_case("cmd"));
        let full_cmdline = if cmd_is_cmd_exe
            && args.len() == 2
            && (args[0].eq_ignore_ascii_case("/c") || args[0].eq_ignore_ascii_case("/k"))
        {
            // cmd.exe does not parse MSVCRT `\"` escapes after /C or /K; pass the
            // shell body literally inside a single outer cmd.exe command pair.
            format!(
                "{} {} \"{}\"",
                quote_windows_arg(&resolved_prog),
                args[0],
                args[1]
            )
        } else {
            let mut cmdline_parts = Vec::with_capacity(1 + args.len());
            cmdline_parts.push(quote_windows_arg(&resolved_prog));
            for a in args {
                cmdline_parts.push(quote_windows_arg(a));
            }
            cmdline_parts.join(" ")
        };
        let mut cmdline_wide = to_wide_nul(OsStr::new(&full_cmdline));
        let app_wide = to_wide_nul(OsStr::new(&resolved_prog));
        let cwd_wide = to_wide_nul(cwd.as_os_str());
        let env_block = build_environment_block(env_overrides);

        let si = STARTUPINFOW {
            cb: std::mem::size_of::<STARTUPINFOW>() as u32,
            dwFlags: STARTF_USESTDHANDLES,
            hStdInput: stdin_r.0,
            hStdOutput: stdout_w.0,
            hStdError: stderr_w.0,
            ..unsafe { std::mem::zeroed() }
        };
        let mut pi: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };

        // Do not pass CREATE_NO_WINDOW or CREATE_NEW_CONSOLE: under WRITE_RESTRICTED
        // sharing the host console avoids STATUS_DLL_INIT_FAILED (0xC0000142).
        let ok_spawn = unsafe {
            CreateProcessAsUserW(
                restricted_token.0,
                app_wide.as_ptr(),
                cmdline_wide.as_mut_ptr(),
                ptr::null(),
                ptr::null(),
                1,
                CREATE_UNICODE_ENVIRONMENT,
                env_block.as_ptr().cast(),
                cwd_wide.as_ptr(),
                &si,
                &mut pi,
            )
        };
        if ok_spawn == 0 {
            return Err(io::Error::last_os_error().into());
        }

        let proc_handle = Arc::new(OwnedHandle(pi.hProcess));
        let _thread_handle = OwnedHandle(pi.hThread);
        drop(stdin_r);
        drop(_stdin_w);
        drop(stdout_w);
        drop(stderr_w);

        // Bind to a Windows Job Object with KILL_ON_JOB_CLOSE.
        let job_raw = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
        let job_handle = if !job_raw.is_null() && job_raw != INVALID_HANDLE_VALUE {
            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            unsafe {
                SetInformationJobObject(
                    job_raw,
                    JobObjectExtendedLimitInformation,
                    (&raw const info).cast(),
                    std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                );
                AssignProcessToJobObject(job_raw, proc_handle.0);
            }
            Some(Arc::new(OwnedHandle(job_raw)))
        } else {
            None
        };

        // Transfer ownership of read pipe handles into tokio::fs::File.
        let stdout_std = unsafe { std::fs::File::from_raw_handle(stdout_r.0.cast()) };
        std::mem::forget(stdout_r);
        let stderr_std = unsafe { std::fs::File::from_raw_handle(stderr_r.0.cast()) };
        std::mem::forget(stderr_r);

        let stdout_async: Pin<Box<dyn AsyncRead + Send>> =
            Box::pin(tokio::fs::File::from_std(stdout_std));
        let stderr_async: Pin<Box<dyn AsyncRead + Send>> =
            Box::pin(tokio::fs::File::from_std(stderr_std));

        struct WinCtrl {
            pid: u32,
            job: Option<Arc<OwnedHandle>>,
        }
        impl ConfinedChildControl for WinCtrl {
            fn pid(&self) -> Option<u32> {
                Some(self.pid)
            }
            fn kill(&self) -> io::Result<()> {
                if let Some(ref j) = self.job {
                    let ok = unsafe { TerminateJobObject(j.0, 1) };
                    if ok == 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                Ok(())
            }
        }

        let job_for_wait = job_handle.clone();
        let proc_for_wait = Arc::clone(&proc_handle);
        let wait_fut = Box::pin(async move {
            let res = tokio::task::spawn_blocking(move || {
                let _acl_guard = acl_guard;
                let _job = job_for_wait;
                unsafe { WaitForSingleObject(proc_for_wait.0, INFINITE) };
                let mut code: u32 = 1;
                unsafe { GetExitCodeProcess(proc_for_wait.0, &mut code) };
                Ok(ExitStatus::from_raw(code))
            })
            .await;
            match res {
                Ok(inner) => inner,
                Err(e) => Err(io::Error::other(e)),
            }
        });

        Ok(SpawnedConfinedChild {
            kind: ConfinementKind::WindowsRestrictedTokenAcl,
            pid: Some(pi.dwProcessId),
            stdout: Some(stdout_async),
            stderr: Some(stderr_async),
            wait_fut,
            control: Box::new(WinCtrl {
                pid: pi.dwProcessId,
                job: job_handle,
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    fn sandbox_test_tempdir() -> tempfile::TempDir {
        #[cfg(target_os = "linux")]
        if let Some(home) = std::env::var_os("HOME")
            && let Ok(dir) = tempfile::tempdir_in(home)
        {
            return dir;
        }
        tempfile::tempdir().unwrap()
    }

    async fn run_confined(
        spec: &OsConfinementSpec,
        program: &str,
        args: &[String],
    ) -> anyhow::Result<(Option<i32>, String)> {
        let child =
            spawn_confined_command(spec, program, args, &spec.workspace_root, &HashMap::new())?;
        let (_, mut out_opt, mut err_opt, wait_fut, _ctrl) = child.into_parts();
        let mut combined = String::new();
        let t1 = tokio::spawn(async move {
            let mut buf = Vec::new();
            if let Some(ref mut r) = out_opt {
                let _ = r.read_to_end(&mut buf).await;
            }
            String::from_utf8_lossy(&buf).into_owned()
        });
        let t2 = tokio::spawn(async move {
            let mut buf = Vec::new();
            if let Some(ref mut r) = err_opt {
                let _ = r.read_to_end(&mut buf).await;
            }
            String::from_utf8_lossy(&buf).into_owned()
        });
        let status = wait_fut.await?;
        combined.push_str(&t1.await.unwrap_or_default());
        combined.push_str(&t2.await.unwrap_or_default());
        Ok((status.code(), combined))
    }

    async fn run_probe_cmd(
        spec: &OsConfinementSpec,
        target: &Path,
    ) -> anyhow::Result<(Option<i32>, String)> {
        #[cfg(target_os = "windows")]
        let (program, args) = (
            "cmd".to_string(),
            vec![
                "/C".into(),
                format!("echo sandbox_probe > \"{}\"", target.display()),
            ],
        );
        #[cfg(not(target_os = "windows"))]
        let (program, args) = (
            "sh".to_string(),
            vec![
                "-c".into(),
                format!("echo sandbox_probe > \"{}\"", target.display()),
            ],
        );
        run_confined(spec, &program, &args).await
    }

    #[tokio::test]
    async fn os_confinement_enforces_read_only_and_workspace_write() {
        let dir = sandbox_test_tempdir();
        let ws = dir.path().join("ws");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&outside).unwrap();

        let ws_file = ws.join("ok.txt");
        let out_file = outside.join("blocked.txt");

        let ro_spec = OsConfinementSpec {
            mode: SandboxMode::ReadOnly,
            workspace_root: ws.clone(),
            additional_writable_roots: vec![],
            temp_root: None,
        };
        let (ro_code, ro_msg) = run_probe_cmd(&ro_spec, &ws_file).await.unwrap();
        assert_ne!(ro_code, Some(0), "read-only write should fail: {ro_msg}");
        assert!(
            !ro_msg.to_ascii_lowercase().contains("syntax is incorrect"),
            "unexpected syntax failure under read-only: {ro_msg}"
        );
        assert!(!ws_file.exists(), "read-only must not create {ws_file:?}");

        let ww_spec = OsConfinementSpec {
            mode: SandboxMode::WorkspaceWrite,
            workspace_root: ws.clone(),
            additional_writable_roots: vec![],
            temp_root: None,
        };
        let (ww_in_code, ww_in_msg) = run_probe_cmd(&ww_spec, &ws_file).await.unwrap();
        assert_eq!(ww_in_code, Some(0), "workspace write failed: {ww_in_msg}");
        assert!(
            ws_file.exists(),
            "workspace write should create {ws_file:?}"
        );

        let (ww_out_code, ww_out_msg) = run_probe_cmd(&ww_spec, &out_file).await.unwrap();
        assert_ne!(
            ww_out_code,
            Some(0),
            "workspace-write must block outside write: {ww_out_msg}"
        );
        assert!(
            !ww_out_msg
                .to_ascii_lowercase()
                .contains("syntax is incorrect"),
            "unexpected syntax failure on blocked outside write: {ww_out_msg}"
        );
        assert!(
            !out_file.exists(),
            "outside file must not be created: {out_file:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn read_only_confinement_keeps_dev_null_writable() {
        let dir = sandbox_test_tempdir();
        let spec = OsConfinementSpec {
            mode: SandboxMode::ReadOnly,
            workspace_root: dir.path().to_path_buf(),
            additional_writable_roots: vec![],
            temp_root: None,
        };
        let args = vec!["-c".into(), "echo dev-ok > /dev/null && echo dev-ok".into()];
        let (code, output) = run_confined(&spec, "sh", &args).await.unwrap();
        assert_eq!(code, Some(0), "dev/null write failed: {output}");
        assert!(output.contains("dev-ok"), "output: {output}");
    }
}
