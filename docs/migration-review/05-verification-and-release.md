# 05 验证、性能与发布计划

## V0 固定可复现的基线

记录 Rust 取样版本（包含未提交文件的可复现快照）、上游提交、`Cargo.lock`、编译器、链接器、系统与目标架构。检查当前依赖及语法实际要求的工具链后，统一 `rust-version`、成员继承和 CI。Windows 和 WSL/Linux 分别验证。后续如果确认其他 OS 为交付目标，加入对应原生 runner。原版应用的 bin 为 `apps/cli/lib/bin.js`，命令需根据本地 `package.json` 和选定 Profile 核对。上游已有 `test:bench:built`、`test:bench:memory` 命令可作复用入口。

建立 `migration_telemetry.json`，记录基线、待修项、每次运行的输入摘要、失败、修复与实际测量。用 skill 的 `discovery`、`blueprint`、`rewrite`、`test_heal`、`parity`、`pgo_bench` 阶段标记。首次运行前以固定环境准备，后续每轮集中处理一个根因，按 skill 设置最多 5 轮或每阶段 15 分钟的自动修复预算。未完成项保留失败样本和下一步。

## V1 代码与进程级验证

以下为后续执行参考，审查中未运行这些命令。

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

| 阶段 | 负载与记录 |
| --- | --- |
| `legacy_baseline` | 固定上游版本，分别测 headless 启动、SDK 空闲、Web 空闲与固定回放、会话冷恢复、检索。 |
| `safe_rust` | 同机、同环境、同输入测当前 Rust 发行构建。记录已经隔离的项目内 FFI，按实际范围表述安全承诺。 |
| `soa_simd` | 只有 CPU profile 发现可向量化热点且能独立验证才建立该构建。若无适用热点，遥测标明跳过原因。 |
| `pgo_lto` | 使用同版 LLVM 工具生成和合并 profile。训练与评估负载分开，对照当前 thin LTO，并对候选 PGO / fat LTO 构建复跑协议和持久化验收。 |

分别记录主要进程和子进程的内存，给出启动时间 p50/p95、峰值 RSS、空闲稳定 RSS、CPU、读写量、数据库和二进制体积。提前固定热/冷运行规则、采样窗口、并发和数据规模。每组先预热再采样，报告样本数和异常值处理。性能阈值等基线出来后由交付方选定。完整测量后再使用 skill 的报告生成能力。

## V3 WSL 实际部署与云端门槛

如果进入云端发布，先确定生产对应的发行版、架构、镜像和依赖版本。在 WSL 使用与云端相同的部署方法，预期用 Compose 则在 WSL 实跑相同 Compose。至少验证构建、启动、健康检查、登录或客户端联通、变更功能、重启后的持久化和回滚路径。数据库迁移用样本备份演练。将代码或镜像摘要、成功日志和配置差异归入发布记录。WSL 软件包列表显示存在 Ubuntu，尚无本次部署或服务验收证据。

WSL 有阻碍先处理，再用同一已验版本上云。上云后核对服务状态、公网入口、TLS 和实际客户端集成。按项目 `AGENTS.md` 每个通过验收的开发阶段整理一次干净提交，提交前核对 Git 状态，阶段材料应可复现。
