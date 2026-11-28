# 04 启动配置与协议对齐计划

对应 F03、F04、F05、F07。按真实消费者对齐。通用的闸门是用同一份脚本输入驱动原版和 Rust，记录启用服务、协议帧、模型可见内容与本地持久状态。

首批 Windows 进程验证使用上游 `4b399c39a6` 的未修改 `HarnessClient` 和本地模拟模型。内嵌的 `sdk`、`sdk-minimal` 均通过初始化、图文输入及其会话事件、显式时区、取消和重启续跑。Headless 通过独立进程检查。上游五个模式的补丁可导出配置，包括 SDK 配置中的原版 skill 资源目录表达式。完整官方插件图、所有时区别名、命令完成通知和原版模型请求差分仍待验证。

复现官方装配时按顺序使用 `--bundle-patch <上游 Base>` 和 `--bundle-patch <上游模式补丁>`，并用 `--patch` 追加本地覆盖。这样会用指定文件组成 bundle，避免叠加两套 Base 时重复注册。当前已补齐 `LoaderService`（`loader`）、`SdkJsonRpcPlugin` 的 `sdkSessionActivation` 与 `agents`/`workingDirectory` 注入、`dsh-fs::SandboxedFsPlugin`（`fs-sandbox` 提供 `ctx.fs`）、`schedule/resolve-agent` waterfall（含 `initialize` 就绪屏障与 `scheduledSessions` 共享恢复）、`session.query.completed` 观测、`US/Eastern` / `Asia/Chongqing` / `Etc/UTC` 等 109 个 V8/ICU 时区别名规范化、子代先于根 Agent 的 `shutdown` 清理，以及 `apps/cli` 模块拆分与上游包名别名映射。已使用发布版 `dsh.exe` 对原版 5 套 `--bundle-patch` 配置完成 `--dump-config` 验证（`headless` 103、`sdk` 120、`sdk-minimal` 37、`acp` 103、`web` 211 项），并对内嵌 `sdk`、原版 `base + sdk-app` 与原版 `sdk-minimal` 实跑 stdio JSON-RPC 进程级初始化、创建、复用拒绝与退出（均为 exit 0）。剩余未移植的可选桌面/连接器/前端 UI 插件已在 `dsh-boot` 显式分类并按调试/信息级别记录。

## C1 启动配置

- 取本地上游 base、headless、web-app、sdk-app、sdk-minimal、acp-app 的 `cordis.patch.yml`。记录哪些来自正式 Profile、哪些是应用内部 bundle。准备五个 Profile 的默认、家目录、独立 Profile 和多 `--patch` 层覆盖样本。
- 在 `dsh-boot` 记录每行插件来源、解析名称、启停、未移植理由、缺失服务；为确认存在等价行为的名称建立显式映射，例如 PTC runtime 名称。具体版本、必要能力及差异进入映射表。
- 区分必须能力与允许缺席的扩展。必要能力启动失败时输出可定位诊断和非零退出码，使用同一解析器输出挂载预检和启动结果。
- 用真实二进制验证每个入口启动、信号/EOF 关闭、配置错误与资源清理。断言最小 Profile 不启动无关服务，`--dump-config` 与实际启用模块的差异可解释。

## C2 Headless 与 SDK 优先切片

| 任务 | 验收 |
| --- | --- |
| Headless 回放 | 复用上游 headless fixtures 思路与固定 SSE，比较提示词、输出事件、取消、退出码、关闭后的续跑。 |
| 类型化输入 | 在 SDK server 边界明确 text、图片和普通持久块，复用附件服务，校验 JSON 结构和时区。对照上游允许的字段、非法时区的失败前置以及图片顺序。 |
| 附件及命令流程 | 比对文本与图片混合 prompt、带图片的 slash command、附件写入、消息序号。查 `session.query.completed` 与相邻帧的契约及 Rust 分支覆盖。 |
| 协议与生命周期 | 用未改动的本地上游 SDK 客户端拉起 Rust 进程。验证 initialize、prompt、query、resume，以及请求、响应、通知、取消和 EOF 的时序。确保 stdout 只含协议帧，临时文件和进程退出受控。 |
| 多会话运行 | 两个会话并发调用与断线恢复，确认审批消息归属、取消相关性和资源回收。加入最大帧、超时、断开等边界场景。 |

SDK 比较以本地 `packages/sdk/protocol/src/types.ts`、`packages/sdk/server/src/server.ts` 和现有客户端测试为准。CLI 内部 RPC 扩展先登记用途，避免将它们混同为上游公共契约。

## C3 ACP 产品切片

Windows 上已用上游相同版本的 ACP SDK（1.4.0）连接 Rust 进程，验证初始化、创建、切换模型后实际请求使用新模型、流更新、两页游标、关闭和重启恢复。使用本地模拟模型。

- 用上游 ACP 客户端和初始化能力作为参照，覆盖创建、恢复、列表游标、模型切换、prompt、通知、取消和关闭。记录能力宣告与实际执行能力。
- 按上游类型验证更新的 `sessionId`、内容种类和停止原因，覆盖断连时活跃会话。将 RPC 解析与会话处理分开，对任务上限和回收做进程级验收。

## C4 Web 产品切片

Windows 上使用上游同一提交的正式构建产物和真实 Chromium。Host 在 `--client-boot-graph` 指定清单时安装模块加载队列并提供同版本的脚本批次。浏览器验证创建工作区及会话、发起二进制上传、提交带收据的 prompt、显示模拟模型的流式回复、刷新恢复、导出 ZIP 和停止。上传和 prompt 由浏览器内的请求夹具发起。原版设置、插件、连接器等外围接口仍有缺项。

复现时先在临时上游工作区执行 `pnpm run build:artifacts`。从同一构建的上游 Web Host 导出 `window.__DSH_BOOT__` JSON。Rust Web 启动时，同时指定 `--frontend-dist <上游/apps/web/dist>`、`--client-packages-root <上游/packages>` 和 `--client-boot-graph <清单文件>`。清单应来自隔离 Profile，发布前核对其中的同步配置。当前上传入口使用现有受限 HTTP body 缓冲，图片检测尺寸与格式，仍需对齐上游图像规范化和文件分块落盘。

- 复用 `dsh-attachment` 的附件与收据服务，对照 `packages/client/file-upload/src/protocol.ts` 和对应 Host 测试实现受支持的二进制接收入口。验证路径、查询和 header、状态码、响应契约、上传到 prompt 消费的整条链，明确旧路径的兼容需求。
- 将大 body 的读取方式与缓冲上限按路由处理。保留检查大小、取消清理和请求归属，使用固定样本测试多路上传 RSS 与失败后的临时文件回收。
- 启动原版 Web 前端资源，连到 Rust 后端完成创建会话、发送文本和附件、流式回答、停止、刷新恢复、列举与导出。再覆盖 WS 帧对照和通知顺序。
- 浏览器、Office、语音、连接器和原生客户端逐项按实际消费者列入后续阶段。库、已装配 Profile 和真实消费端分别记验收状态。

若 Web 是首发受众使用的入口，把 C4 的上传与基础会话链路提前，与 C2 共享输入和会话基础。


### Phase 3 已完成进展（流式二进制上传与 Web 外围接口对齐）

- **流式上传与图片策略对齐**：`dsh-gateway` 新增 `StreamingHttpEndpointContext` 与 `register_streaming_http_endpoint` 并在 `/api/{*endpoint}` 路由解除全局 `DefaultBodyLimit` 限制，同时对非流式端点的 JSON/body 维持 `64 MiB` `to_bytes` 上限；`dsh-attachment` 对齐上游图片上限（单张 `50 MiB`、单消息 `20` 张 / `200 MiB`、总像素 `64,000,000`、单边 `65,535 px`）与 `ImageNormalizationPolicy`（`4 MiB` / `2048x2048` / `8192 px` 直通策略，离线构建未捆绑原生缩放编码器），新增 `TempBlobGuard`、`AttachmentStore::stream_to_temp_with_digest`、`commit_temp_blob`、`save_file_stream`；`dsh-api` 重写 `/api/session/uploadFileBinary` 为真分块流式落盘（支持 `> 64 MiB` 上传、中断清理零 `.tmp-*` 残留、图片头部 magic 与尺寸超限拒收），并补齐 `fileUploads/upload` 与 `fileReferences/list` 别名。
- **Web 外围 RPC / Stream 接口补齐（Settings/Connectors 语义仍待对齐）**：在 `dsh-api`（含新建 `peripherals.rs` 与 `session.rs`/`settings.rs`/`credentials.rs`/`workspace.rs`/`workspace_files.rs`/`mcp.rs`/`schedule.rs`/`terminal.rs`/`remotes.rs`）、`dsh-account`、`dsh-host`、`dsh-telemetry`、`dsh-storage`、`dsh-terminal`、`dsh-preset`、`dsh-sandbox`、`dsh-web` 补齐 `settings/*`（多命名空间 `SettingsNamespaceView`、`mutate`、`openSettingsDocument`）、`credentials/describe` 批量 `refs`、`account/*` 与 `account/watch`/`watchExpiry`、`session/control`、`sessionStatus/{follow,mark}`、`session/{wait,observeEvent,observeProjections,observeState,updateQueue,initializeDefaultModel,canOpenWorkspacePath,openWorkspacePath,workspacePathApplications}`、`sessionReferenceResolver/candidates`、`agentPresets/*`、`permissionPresets/*`、`web/listProviders`、`llm/*`、`commands/*`、`skills/list`、`goals/*`、`userQuestions/*`、`connectorAccounts/*`、`mcpManager/*`、`terminal/{watch,shells,environment,retain,rename}`、`directoryPicker/{list,createDirectory}`、`workspace/insertSessionBefore`、`workspaceFiles/search`、`pluginEvents/follow`、`pluginManager/*`、`pluginMarket/*`、`schedule/{catalog,view,edit,history,run,deleteInactive,deliveryLimits}`、`sessionFeedback/record` 及宿主默认路由。
