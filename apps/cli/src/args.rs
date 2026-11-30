use std::io::Read;
use std::path::PathBuf;

use dsh_sandbox::SandboxMode;
use dsh_util::resolve_dsh_home;

/// Must only be called from `fn main()` before constructing the Tokio runtime,
/// while the process is strictly single-threaded.
pub(crate) unsafe fn load_dotenv_single_threaded() {
    for candidate in [
        std::env::current_dir().ok().map(|d| d.join(".env")),
        Some(resolve_dsh_home(None).join(".env")),
    ]
    .into_iter()
    .flatten()
    {
        if let Ok(content) = std::fs::read_to_string(&candidate) {
            for line in content.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                if let Some((k, v)) = line.split_once('=') {
                    let k = k.trim();
                    let v = v.trim().trim_matches('"').trim_matches('\'');
                    if std::env::var_os(k).is_none() {
                        unsafe {
                            std::env::set_var(k, v);
                        }
                    }
                }
            }
        }
    }
}

pub(crate) struct CliArgs {
    pub profile: String,
    pub dump_config: bool,
    pub json: bool,
    pub session_id: Option<String>,
    pub model: Option<String>,
    pub permission_mode: Option<SandboxMode>,
    pub add_dirs: Vec<String>,
    pub patch_files: Vec<PathBuf>,
    pub bundle_files: Vec<PathBuf>,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub trusted_hosts: Vec<String>,
    pub allow_wildcard_bind: bool,
    pub frontend_dist: Option<PathBuf>,
    pub client_packages_root: Option<PathBuf>,
    pub client_boot_graph: Option<PathBuf>,
    pub open_browser: bool,
    pub export_sqlite_sessions: bool,
    pub sessions_root: Option<PathBuf>,
    pub export_target: Option<PathBuf>,
    pub task: Option<String>,
    pub help: bool,
}

pub(crate) fn parse_args() -> anyhow::Result<CliArgs> {
    let mut args = std::env::args().skip(1).peekable();
    let mut profile = "headless".to_string();
    let mut dump_config = false;
    let mut json = false;
    let mut session_id = None;
    let mut model = None;
    let mut permission_mode = None;
    let mut add_dirs = Vec::new();
    let mut patch_files = Vec::new();
    let mut bundle_files = Vec::new();
    let mut host = None;
    let mut port = None;
    let mut trusted_hosts = Vec::new();
    let mut allow_wildcard_bind = false;
    let mut frontend_dist = None;
    let mut client_packages_root = None;
    let mut client_boot_graph = None;
    let mut open_browser = false;
    let mut export_sqlite_sessions = false;
    let mut sessions_root = None;
    let mut export_target = None;
    let mut positional = Vec::new();
    let mut help = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => help = true,
            "--dump-config" => dump_config = true,
            "--json" => json = true,
            "--profile" => {
                profile = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--profile requires a value"))?;
            }
            "--session-id" => {
                session_id = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--session-id requires a value"))?,
                );
            }
            "--model" => {
                model = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--model requires a value"))?,
                );
            }
            "--permission-mode" => {
                let raw = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--permission-mode requires a value"))?;
                permission_mode = Some(SandboxMode::parse_str(&raw)?);
            }
            "--add-dir" => {
                let raw = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--add-dir requires a path"))?;
                let pb = PathBuf::from(&raw);
                let abs = if pb.is_absolute() {
                    pb
                } else {
                    std::env::current_dir()?.join(pb)
                };
                add_dirs.push(abs.to_string_lossy().into_owned());
            }
            "--patch" => {
                let p = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--patch requires a path"))?;
                patch_files.push(PathBuf::from(p));
            }
            "--bundle-patch" => {
                let path = args.next()
                    .ok_or_else(|| anyhow::anyhow!("--bundle-patch requires a path"))?;
                bundle_files.push(PathBuf::from(path));
            }
            "--host" => {
                host = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--host requires a value"))?,
                );
            }
            "--port" => {
                let raw = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--port requires a value"))?;
                port = Some(raw.parse::<u16>()?);
            }
            "--trusted-host" => {
                trusted_hosts.push(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--trusted-host requires a value"))?,
                );
            }
            "--allow-wildcard-bind" => allow_wildcard_bind = true,
            "--frontend-dist" => {
                let p = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--frontend-dist requires a path"))?;
                frontend_dist = Some(PathBuf::from(p));
            }
            "--client-packages-root" => {
                let p = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--client-packages-root requires a path"))?;
                client_packages_root = Some(PathBuf::from(p));
            }
            "--client-boot-graph" => {
                let path = args.next()
                    .ok_or_else(|| anyhow::anyhow!("--client-boot-graph requires a path"))?;
                client_boot_graph = Some(PathBuf::from(path));
            }
            "--open-browser" => open_browser = true,
            "--no-open-browser" => open_browser = false,
            "--export-sqlite-sessions" => export_sqlite_sessions = true,
            "--sessions-root" => {
                let path = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--sessions-root requires a path"))?;
                sessions_root = Some(PathBuf::from(path));
            }
            "--export-target" => {
                let path = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--export-target requires a path"))?;
                export_target = Some(PathBuf::from(path));
            }
            "--" => {
                positional.extend(args);
                break;
            }
            other if !other.starts_with('-') || other == "-" => {
                positional.push(arg);
            }
            unknown => {
                anyhow::bail!("unknown option: {unknown}");
            }
        }
    }

    let task = if positional.is_empty() {
        let interactive_or_server = matches!(
            profile.as_str(),
            "web" | "sdk" | "sdk-minimal" | "acp"
        );
        if !atty_is_tty() && !dump_config && !help && !export_sqlite_sessions && !interactive_or_server {
            let mut buf = String::new();
            std::io::stdin().read_to_string(&mut buf)?;
            let trimmed = buf.trim().to_string();
            (!trimmed.is_empty()).then_some(trimmed)
        } else {
            None
        }
    } else if positional.len() == 1 && positional[0] == "-" {
        let mut buf = String::new();
        std::io::stdin().read_to_string(&mut buf)?;
        Some(buf.trim().to_string())
    } else {
        Some(positional.join(" "))
    };

    Ok(CliArgs {
        profile,
        dump_config,
        json,
        session_id,
        model,
        permission_mode,
        add_dirs,
        patch_files,
        bundle_files,
        host,
        port,
        trusted_hosts,
        allow_wildcard_bind,
        frontend_dist,
        client_packages_root,
        client_boot_graph,
        open_browser,
        export_sqlite_sessions,
        sessions_root,
        export_target,
        task,
        help,
    })
}

fn atty_is_tty() -> bool {
    use std::io::IsTerminal;
    std::io::stdin().is_terminal()
}


pub(crate) const HELP_TEXT: &str = "dsh (Rust port of DeepSeek Harness)\n\n\
             Usage: dsh [options] [task...]\n\n\
             Options:\n\
               --profile <name>              Select profile: headless | web | sdk | sdk-minimal | acp (default: headless)\n\
               --model <id>                  Override default model (e.g. deepseek-flash, deepseek-chat)\n\
               --permission-mode <mode>      Sandbox mode: read-only | workspace-write | danger-full-access\n\
               --add-dir <path>              Add extra writable directory (repeatable)\n\
               --session-id <id>             Resume an existing persisted session\n\
               --json                        Emit newline-delimited JSON events to stdout\n\
               --host <addr>                 Web server bind host (default: 127.0.0.1)\n\
               --port <port>                 Web server bind port (default: 3080)\n\
               --trusted-host <host>         Add trusted Host/Origin for web mode (repeatable)\n\
               --allow-wildcard-bind         Allow binding 0.0.0.0/:: (requires --trusted-host)\n\
               --frontend-dist <dir>         Path to built web frontend dist directory\n\
               --client-packages-root <dir>  Path to packages root for client modules\n\
               --client-boot-graph <file>    Use a matching upstream Web boot manifest\n\
               --bundle-patch <file>         Replace built-in bundles with explicit ordered files (repeatable)\n\
               --open-browser                Open authenticated URL in default browser (web mode)\n\
               --no-open-browser             Do not open browser automatically\n\
               --patch <file>                Apply an extra cordis.patch.yml overlay\n\
               --export-sqlite-sessions      Export SQLite segment sessions back to canonical V4 JSONL logs and exit\n\
               --sessions-root <dir>         Override session directory for --export-sqlite-sessions\n\
               --export-target <dir>         Target directory for --export-sqlite-sessions (defaults to --sessions-root)\n\
               --dump-config                 Print composed plugin entries and exit\n\
               -h, --help                    Show this help";
