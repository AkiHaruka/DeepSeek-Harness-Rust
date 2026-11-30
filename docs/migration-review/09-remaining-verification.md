# 09 剩余待核实清单（remaining verification）

日期：2026-11-30（晚）。master `bec80ce`，工作树干净，三项门禁全绿（test 144 个 result 全 ok、clippy -D warnings、doc tests）。
C 盘缓存已清理（34GB → 约 348GB 可用）。上游基线：`../deepseek-harness@4b399c39a6`（0.2.3-alpha.2）。

本文回答“还剩什么没对齐”：A 是已跟踪的功能缺口；B 是从没开工、也没明文排除过的整块领域，
需要拍板 scope；C 是标过“完成”但从没被系统审计过的项；D 是流程与证据缺口。

## A. 已跟踪功能缺口（按优先级）

| # | 面 | 现状 | 下一步 |
| --- | --- | --- | --- |
| 1 | MCP 图片持久化投影 | 图片内容降级为诊断文本，无落盘链路，模型拿不到图 | 移植上游持久化投影链路 |
| 2 | pi-ai 图像超额替换 | 只算出卸载数量，未实现“文本占位替换最旧图片”（`maxRequestImageBytes` 语义） | 补替换流程 + 回归测试 |
| 3 | pi-ai replay 签名 | v2 envelope 对齐了，上游可选 native signature 字段没恢复 | 补字段 + 契约测试 |
| 4 | Live 证据缺口 | Files API 全套、settings live-apply、流式 abort/retry-after、第三方 OAuth 真实服务器：只有 mock/假端点 | 逐项跑真实链路并记录 |
| 5 | 标准 JS 动态插件服务面 | 固定 adapter 集合 vs 上游无限 Context；浏览器端一半驱动不了 | 最大最难，单独排期 |
| 6 | PTC 证据限制 | 按源码对齐，安装版文本旧，无法逐字 diff | 源码对照 + keyless 测试已做，缺安装版冒烟 |
| 7 | 凭证 watcher | 我们每次读盘；上游 watcher+快照缓存刻意没移植 | 如需移植再开工 |
| 8 | `reset(agent)` 粒度 | 上游按 agent 释放，我们是单例 `release()`，自洽但不等价 | 按需对齐 |

`cargo fmt --check` 非门禁是既定策略，不算功能缺口。

## B. 待拍板 scope 边界（整块未开工）

| 上游范围 | 规模 | 倾向 | 需确认 |
| --- | --- | --- | --- |
| `client/*` GUI 客户端 | 约 100 包 | 排除（Rust 只出 `dsh` CLI） | 是否正式排除并写进 AGENTS.md |
| `experimental/*` 大部分 | 约 60 包（已移植 forge/hooks/speech/webhook/worktree 等少数） | 排除 liveshare/inspector/timeline/ralph 等 | 逐个确认去留 |
| `computer-use` + `cua*` | CUA/电脑操控驱动 | 待定：先对照上游 headless bundle 是否包含 | 是否在 headless 范围内 |
| `host/*` 桌面专属件 | authentication-desktop、directory-picker、frontend-static、open-in-app 等 | 排除（CLI 不需要） | 是否正式排除 |
| `test-support/*` | 上游测试基建 | 排除（非产品代码） | 无需动作，文档注明即可 |
| 外部 subagent provider | ACP/Claude Code/Codex/DSH SDK | 已排除（不在桌面发行版内），seam 归档于 `target/shelved/`（注意：target 清理可能已删，需从 git 历史找回） | 维持排除 |

## C. “已完成”项的待核实点

- 从没做过逐包系统审计：上游 397 包 vs Rust 70 crate（合并式移植），数量差不代表缺口，
  但“标完成 crate 里无微观漂移”这一点未经证明。
- 审计方法（二选一）：① 按上游 group 输出“已对齐/部分/未开始/排除”对照表；
  ② 对已完成 crate 跑上游行为 diff（Node 跑产出物对照）。
- 全仓 grep 过 `TODO/FIXME/unported/not ported`：无隐藏自认缺口（全是误报）。

## D. 流程与证据缺口

- e2e live fixtures（`target/e2e-home`、`target/e2e-ds` 下的隔离 DSH_HOME + patch 文件）
  已随 target 清理删除。下次跑 live 回归前需按 AGENTS.md recipe 重建。
- `git worktree list` 仍有 16 个 worktree（含已合入分支）。按新缓存规则，
  确认分支已合入后用 `git worktree remove` 回收，不要只删 target。
- 注册表缓存（`~/.cargo/registry`）必须保留，`--offline` 构建依赖它。

## 交接 Prompt（新会话直接粘贴）

```text
你是 DeepSeek Harness → Rust 移植（dsh-rs）的执行 agent。先读三份文档：
dsh-rs/AGENTS.md（总纲，含对齐标准、门禁、缓存规则）、
dsh-rs/docs/migration-review/08-handover.md（进度交接）、
dsh-rs/docs/migration-review/09-remaining-verification.md（剩余待核实清单，本文）。

基线事实（2026-11-30 晚，不用重新发现）：
- 上游唯一规范：C:\TRAE\DeepSeek-Harness-Rust\deepseek-harness@4b399c39a6。
  安装的桌面版 0.2.2-rc.5 只做“跨运行时消费者冒烟”，不是对齐目标。
- 主仓 dsh-rs/master 在 bec80ce，干净，三项门禁全绿（test 144 ok / clippy -D warnings / doc）。
- 翻译式移植：文件/目录、模块边界、导出名、类型名、函数名、常量名与上游一一对应；
  只许 idiomatic Rust，不许重新设计分层、合并/拆分模块、改名或顺手重构。
- Rust workspace：C:\TRAE\DeepSeek-Harness-Rust\dsh-rs；只用 lockfile 内依赖，
  全程 cargo --offline。

工作方式（硬性）：
1. 写入只在隔离 worktree + 分支；master 只合并，不直接改。
2. 合并前必须在该 worktree 跑全量 workspace 门禁（test/clippy/doc），不能只看子代理自报。
3. 子代理任务书必须写：可改文件清单、上游 file:line、禁止 git 写操作、不确定就停。
   Codex 子代理无模型参数（走 ~/.codex/config.toml）；内置 team 走 opencode-go 路由。
4. 提交信息直接 -m；禁止先落盘再 git add -A；每次只 add 显式路径。
5. 测试里的服务端必须可终止；跑门禁前检查残留 e2e_mock_sse* 进程。
6. 缓存规则（AGENTS.md 已写死）：合入后删该 worktree 的 target/；开新并行前先看 C 盘剩余；
    finished worktree 用 git worktree remove 回收；绝不删 ~/.cargo/registry。
7. 绝不碰真实 $DSH_HOME（只读 key 做 live 回归）；key 永不落盘/进日志/进 fixture。
8. 缺 live 证据的面必须标注“部分对齐”，不许声称完成。

当前下一步（按优先级，见 09 第 A 节）：
1. MCP 图片持久化投影；2. pi-ai 图像超额替换；3. pi-ai replay 签名；
4. Live 证据；5. 动态插件服务面（大，需排期）。
开工前先确认：用户是否已拍板 09 第 B 节的 scope 排除项；没拍板就先问。
```
