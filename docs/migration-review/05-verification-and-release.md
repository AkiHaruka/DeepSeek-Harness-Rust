# 05 验证、性能与发布计划

## V0 固定可复现的基线

Windows 基线为 `5c0369e`，目录迁移为 `acfb59e`。在迁移边界，66 个 workspace 成员和 Windows 锁定依赖图中的 340 个包、依赖边、特性均相同。五个内嵌 Profile 的配置导出、`dsh --help` 输出逐字节相同。Windows x64 上的全目标检查验证了 Rust 1.96.0，66 个成员继承该最低版本，`Cargo.lock` 无需调整。`grep-matcher`、`grep-regex` 和 `grep-searcher` 是该锁定图的最低工具链限制来源。

记录 Rust 取样版本（包含未提交文件的可复现快照）、上游提交、`Cargo.lock`、编译器、链接器、系统与目标架构。检查当前依赖及语法实际要求的工具链后，统一 `rust-version`、成员继承和 CI。Windows 和 WSL/Linux 分别验证。后续如果确认其他 OS 为交付目标，加入对应原生 runner。原版应用的 bin 为 `apps/cli/lib/bin.js`，命令需根据本地 `package.json` 和选定 Profile 核对。上游已有 `test:bench:built`、`test:bench:memory` 命令可作复用入口。

本轮测试、官方装配差分的失败和初步 Headless 测量已写入 [migration_telemetry.json](migration_telemetry.json)。后续用 skill 的 `discovery`、`blueprint`、`rewrite`、`test_heal`、`parity`、`pgo_bench` 阶段标记，按每阶段最多 5 次或 15 分钟的自动修复预算复测。未完成项保留失败样本和下一步。

## V1 代码与进程级验证

Windows 使用 Rust 1.98.1 运行 workspace 锁定检查、严格 Clippy（`-D warnings`）、全目标测试与文档测试（最新一轮 129 项通过、0 失败，1 项调试期忽略的释放模式检索基准已于上阶段单独运行通过）以及 `dsh-cli` 发行构建；原版 5 套官方补丁的 `--dump-config` 与 `sdk` / `sdk-app` / `sdk-minimal` 真实 stdio 进程及原版 Chromium Web 的进程验证见 [协议计划](04-profile-and-protocol-parity.md)。WSL Ubuntu 26.04 使用隔离的 Rust 1.96.0 工具链，此前对 `ce6eb5c` 的独立检出通过了锁定的全目标检查（当前主干最新提交待在 WSL 更新 Rust 1.96+ 后复跑整套门禁与实际部署验收）。

```sh
cargo check --workspace --locked --all-targets
cargo clippy --workspace --locked --all-targets -- -D warnings
cargo test --workspace --locked --all-targets
cargo test --workspace --locked --doc
cargo build --release --locked -p dsh-cli
```

- 核对每个 Profile 的真实启动命令。建立临时 `DSH_HOME`、本地模拟 SSE、固定 cwd、临时端口与进程清理，稳定收集退出码、stdout/stderr 和磁盘结果。
- 对比双方配置图、请求响应、事件和恢复后的可见状态。动态 ID 按表映射，时间通过夹具控制。事件顺序、错误类型、附件内容摘要、字段缺失与空值应保留。
- JSONL/SQLite 的属性用例覆盖格式往返、历史事件迁移、并发、故障恢复。64 个固定种子可作为第一批自动差分样本，对帧字段、顺序和布尔结果使用精确比较。只有实际出现浮点且确认语义允许时，才单独记录绝对或相对容差的依据。
- 分别报告源码测试、测试运行结果、真实 Profile 覆盖、差分样本数和未覆盖分支。以变更中的状态机和编解码器作为分支覆盖首批对象。若覆盖工具只能给行覆盖，明确口径。

## V2 性能与 PGO

Windows 11 x64 同机试测。上游为 `4b399c39a6` 构建产物、Node 26.13.1，Rust 为 `7d5837d`、rustc 1.98.1、MSVC 目标和默认 thin LTO。每组各预热一次，交替启动并记录每端 7 次。进程使用隔离的临时 home，端到端用例向本机 SSE 夹具发送同一 prompt，并要求两端返回指定文本后正常退出。以下为中位数。内存以 4 ms 间隔读取主进程峰值工作集，短进程可能在末次采样后继续分配。

| 工作负载 | 上游耗时 | Rust 耗时 | 上游内存 | Rust 内存 |
| --- | ---: | ---: | ---: | ---: |
| CLI `--help` | 128.70 ms | 19.17 ms | 49.38 MiB | 2.47 MiB |
| Headless 模拟模型单轮 | 4 232.65 ms | 79.64 ms | 207.79 MiB | 17.42 MiB |

两端使用各自当前的默认 Headless 装配，测量范围包含启动、单轮请求和关闭。该结果用于定位后续测量，只有插件和行为对齐后才能作为同等功能的性能比较。

复测时在 Windows 准备 Python 和 psutil，构建上述提交的上游 CLI 与 Cargo 发行版本。在 Rust 仓库根目录运行下列命令，其中上游目录包含 `apps/cli/lib/bin.js` 和已安装依赖。脚本将原始样本和中位数写入指定输出目录。

```powershell
$env:DSH_BENCH_REPO = (Get-Location).Path
$env:DSH_BENCH_UPSTREAM = '<已构建的上游目录>'
$env:DSH_BENCH_ARTIFACTS = '<测量结果目录>'
python docs/migration-review/fixtures/paired-headless.py
```

同机 SQLite FTS5 试测使用 200 个历史 JSONL 会话，每个 32 条事件，搜索时从独立会话存储读取已落盘语料。全量重读基线（`dd52e4a`）中首次搜索含建索引 248.80 ms，之后 7 次搜索中位数为 168.85 ms（单独枚举和加载同一批历史会话中位数 162.35 ms）。完成增量索引与首帧头缓存后复测：首次搜索 237.00 ms，之后 7 次重复搜索中位数降至 **11.84 ms**，单会话追加 1 条事件后的增量更新搜索为 **13.96 ms**（单独全量重读语料中位数 145.25 ms）。跨实现检索差分和 1,000 / 10,000 会话规模及 CPU 采样仍待执行，PGO 与 SIMD 变体暂缓。

```sh
cargo test --release --locked -p dsh-session-query-sqlite --test search_latency -- --ignored --nocapture
```

| 阶段 | 负载与记录 |
| --- | --- |
| `legacy_baseline` | 固定上游版本，分别测 headless 启动、SDK 空闲、Web 空闲与固定回放、会话冷恢复、检索。 |
| `safe_rust` | 同机、同环境、同输入测当前 Rust 发行构建。记录已经隔离的项目内 FFI，按实际范围表述安全承诺。 |
| `soa_simd` | 只有 CPU profile 发现可向量化热点且能独立验证才建立该构建。若无适用热点，遥测标明跳过原因。 |
| `pgo_lto` | 使用同版 LLVM 工具生成和合并 profile。训练与评估负载分开，对照当前 thin LTO，并对候选 PGO / fat LTO 构建复跑协议和持久化验收。 |

分别记录主要进程和子进程的内存，给出启动时间 p50/p95、峰值 RSS、空闲稳定 RSS、CPU、读写量、数据库和二进制体积。提前固定热/冷运行规则、采样窗口、并发和数据规模。每组先预热再采样，报告样本数和异常值处理。性能阈值等基线出来后由交付方选定。完整测量后再使用 skill 的报告生成能力。

## V3 WSL 实际部署与云端门槛

WSL 系统工具链仍是 Rust 1.93.1，1.96.0 用于本轮隔离检查。若进入云端发布，先配齐已验证的工具链，再确定生产对应的发行版、架构、镜像和依赖版本。在 WSL 使用与云端相同的部署方法，预期用 Compose 则在 WSL 实跑相同 Compose。至少验证构建、启动、健康检查、登录或客户端联通、变更功能、重启后的持久化和回滚路径。数据库迁移用样本备份演练。将代码或镜像摘要、成功日志和配置差异归入发布记录。实际 WSL 部署验收和云端发布均待执行。

WSL 有阻碍先处理，再用同一已验版本上云。上云后核对服务状态、公网入口、TLS 和实际客户端集成。按项目 `AGENTS.md` 每个通过验收的开发阶段整理一次干净提交，提交前核对 Git 状态，阶段材料应可复现。


### Phase 3 验证记录

- `cargo clippy --workspace --locked --all-targets -- -D warnings`：退出码 `0`，零警告。
- `cargo test --workspace --locked --all-targets` 与 `cargo test --workspace --locked --doc`：全部通过（合计 `passed=131 failed=0 ignored=1`，其中 1 项 ignored 为 `search_latency` 基准护栏，含 `upload.rs` 65 MiB 流式上传/中断清理/超限图拒收测试与新增 `web_peripherals_parity` 集成测试）。
- `cargo build --release --locked -p dsh-cli`：退出码 `0`。
- **Windows 真进程 `dsh.exe` 验证**（隔离临时 `DSH_HOME`）：
  - `--profile web --dump-config`（`exit=0`）与 `--profile web --bundle-patch .../packages/bundle/web-app/cordis.patch.yml --dump-config`（`exit=0`）均成功。
  - `--profile web --host 127.0.0.1 --port 0` 在无 `DEEPSEEK_API_KEY`（`exit` 前监听输出就绪）与有测试 key 两种模式下均正常启动；实连完成认证、`session/create`、`/api/session/uploadFileBinary`、26 项启动/外围 HTTP RPC 与 9 条 `/api/remote.mux` WebSocket 流（`$events`、`session/control`、`sessionStatus/follow`、`account/watch`、`workspace/follow`、`pluginEvents/follow`、`terminal/watch`、`connectorAccounts/watch`、`mcpManager/watch`）均返回有效帧且零报错（上游 `apps/web/dist` 在当前离线环境未预构建，前端通过 HTTP+WS 协议夹具实测覆盖）。

### Phase 4 & 5（Windows + WSL Linux）验证与清理记录

- **Phase 4 Windows（`09f373e`，`rustc 1.98.1`）**：
  - `cargo clippy --workspace --offline --locked --all-targets -- -D warnings` 退出码 `0`。
  - `cargo test --workspace --offline --locked --all-targets` 与 `cargo test --workspace --offline --locked --doc` 全部通过（`passed=146 failed=0 ignored=1`，其中 `ignored=1` 为 `search_latency` 基准护栏；涵盖 `golden_ts_parity` 5 项、`dsh-session-persistence-jsonl` 有界队列/粘滞错误/`Context::dispose()` 排空/截断尾 5 项、`dsh-session-persistence-sqlite` 跨进程租约与 `SQLite -> JSONL` 回滚 5 项、`dsh-cli` 显式补丁组合 4 项）。
- **Phase 5 WSL Ubuntu Linux（`rustc 1.100.1` / `clippy 0.1.100` via `rustup`）**：
  - 修复 `packages/context/context/src/file_reference.rs` 在 Clippy `1.100.1` 下的 `needless_bool` 及 `packages/lsp/lsp/src/stdio.rs` 非 Windows Mock 脚本输出格式。
  - `cargo clippy --workspace --offline --locked --all-targets -- -D warnings` 退出码 `0`。
  - `cargo test --workspace --offline --locked --all-targets --no-fail-fast` 与 `--doc` 全部通过（136 个测试集合计 `passed=146 failed=0 ignored=1`）。
  - `cargo build --release --offline --locked -p dsh-cli` 退出码 `0`，生成 `29M` Linux Release 二进制。
  - **WSL 真进程部署验证**（独立临时 `DSH_HOME`）：验证 `--help`、全部 5 套默认 Profile（`headless`/`sdk`/`sdk-minimal`/`acp`/`web`）`--dump-config`、`--patch apps/cli/patches/sqlite-sessions.cordis.patch.yml --dump-config`、`sdk`/`acp` stdio JSON-RPC `initialize`、`--profile web` `/connect` + RPC + `/api/session/uploadFileBinary`（70B 1x1 PNG）+ `/api/remote.mux` WS 观测流及进程优雅退出，以及 `--export-sqlite-sessions` 真实将 SQLite 会话导出为 `_no-cwd/.../session.v4.jsonl.zstd`。
- **构建缓存清理（遵循 `AGENTS.md`）**：Windows 清理 `dsh-rs/target`（分别释放 `121.7 GiB` 与 `17.7 GiB`），WSL 清理 `/tmp/dsh-wsl-target` 与 `~/.cargo_target/dsh-rs`（释放 `12 GiB`）。
- **剩余云端门槛说明**：云端真实 `DEEPSEEK_API_KEY` 在线回归与正式环境分发发布仍按 V3 门槛留待后续凭据/发布流程执行；`apps/web/dist` 在当前离线检出目录未预构建，Web 前端协议通过真实服务器 HTTP RPC + Streaming Upload + WS Mux 端到端验证。
