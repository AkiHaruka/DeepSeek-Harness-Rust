# dsh-rs 迁移复审与下一步计划

审查日期 2026-11-28。审查对象是本地 dsh-rs 工作树，HEAD 为 `ad6d775`，包含审查开始时的未提交内容。协议和产品语义以本地 DeepSeek Harness `4b399c39a6` 为准。OpenCode Rune `46de1b38` 仅用于对照 Rust 实现结构。

| 文档 | 用途 |
| --- | --- |
| [目录映射](directory-map.md) | 基线目录、新目录与上游包对应关系 |
| [01 复审发现](01-findings.md) | 按优先级列出源码缺口、影响、证据及验证范围 |
| [02 架构蓝图](02-architecture-blueprint.md) | 按 migrate-to-rust 的六节结构定义迁移边界、模块职责和实施顺序 |
| [03 会话与持久化计划](03-session-durability.md) | 会话并发、SQLite 写入确认、JSONL 迁移、检索与回滚 |
| [04 启动配置与协议计划](04-profile-and-protocol-parity.md) | 官方 Profile、SDK、ACP 和 Web 客户端的对齐与分批交付 |
| [05 验证、性能与发布计划](05-verification-and-release.md) | 工具链、差分验证、内存基线、PGO 与 WSL 发布门槛 |
| [06 模型输入输出分布对齐复审](06-model-facing-parity-audit.md) | 工具结果、DeepSeek Wire、动态 Prompt、SDK/Web/插件与 Linux/WSL 的优先审计 |

建议首批以 **Headless + SDK 的本地可验证版本** 为目标。先固定基线和会话数据契约，再做 SDK 进程互通。随后按实际需求选择 ACP 或 Web 作为下一个交付切片。若 Web 替换现有客户端是首要目标，应把 Web 附件与真实客户端流程移入首批，仍以会话写入和启动配置的门槛为前置。

本套文档复审当前实现，原 [Phase 5–8 路线图](../roadmap/README.md) 继续作为历史设计输入。审查采用源码、Git 状态和离线 Cargo manifest 元数据，未执行构建、测试、WSL 服务或性能测量。计划中的命令与验收项供后续实施。
