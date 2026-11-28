# 07. Phase 8 工程详设：Web BFF 100% 兼容清零、重型原生能力与可选纯 Rust 客户端演进

> **Phase 8 定位**：先让原版 `deepseek-harness/apps/web` 编译产物零修改地跑在 `dsh-rs` Web 网关上完成 BFF 功能收官（Phase 8A）；随后引入 `opencode-rune` 原生浏览器 Sidecar、Vello Office 预览、`libghostty-vt` 与 `rune-parts`（Phase 8B）；最终规划可选的纯 Rust 桌面与 WASM 客户端彻底取代 Electron（Phase 8C）。

---

## 模块一（Phase 8A）：Gateway Web BFF 100% 兼容性清零

### 1. 多人协作访问控制与远程事件转发：`dsh-gateway` / `dsh-api`

1. **非 Owner 访问控制（`api/remote-access`，[api/remote-access/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/api/remote-access/src/index.ts)）**：
   - 在 `dsh-gateway/src/auth.rs` 引入 `PeerPrincipal` 身份模型区分 `Owner`（本机管理员 / 主 Token）与 `Peer`（受邀协作者，绑定可访问的 Workspace 集合与只读/读写操作集）；
   - 按 `RemoteAccessPolicy` 对入站 `typert` RPC、WebSocket 事件流及 HTTP 路由施行按会话 ID / 角色过滤。
2. **Cordis 白名单事件全双工桥（`api/remotes`，[api/remotes/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/api/remotes/src/index.ts)）**：
   - 建立 `API_REMOTE_FORWARDED_EVENTS` 白名单集合与拦截点：仅显式注册授权的事件经脱敏及 `Scope` 过滤后实时广播到对应的 WebSocket Mux 连接，替代目前 `dsh-api/src/session.rs` 中手写散落的 5 个单独订阅。

### 2. 二进制流传输与 `typert` 严格契约校准（`dsh-api`）

- **修复 [dsh-api/src/workspace_files.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-api/src/workspace_files.rs)**：
  - 目前仅支持 JSON `dataBase64` 且硬限 256 KiB；对照 [docs/api-gateway.md](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/docs/api-gateway.md) 的 `typert` Binary Projection 规范：
    - 当请求或响应负载携带大型二进制块时，在 `dsh-gateway` HTTP 网关统一自动升级为 `multipart/mixed`（或 `application/octet-stream`）流式传输；
    - 支持大文件按 Range / Chunk 流式下载预览（图片、PDF、Office 文档、压缩包 `/session/export`），取消 256 KiB JSON 膨胀限制。

### 3. 新建 `crates/dsh-host`（补齐 `open-in-app`、`directory-picker`、`plugin-inventory`）

- **`open-in-app`（[host/open-in-app/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/host/open-in-app/src/index.ts)）**：
  - 探测本机已安装开发者工具（VS Code、Cursor、Windsurf、Zed、JetBrains、Sublime、系统终端 / 资源管理器 / Finder），解析应用图标并注册 `host/openInApp/*` 网关 RPC 一键独立进程拉起当前工作区或文件。
- **`directory-picker`（[host/directory-picker-native](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/host/directory-picker-native)）**：
  - 本地运行模式使用 `rfd`（或 Windows 原生 `IFileOpenDialog` COM 隔离包装）弹出原生文件夹选择框；无桌面会话/远程 Web 模式优雅降级为安全的远端服务端目录浏览与路径补全 API。
- **`plugin-inventory`**：向 Web 前端报告已安装 Rust 静态组件与 Luau 扩展包的版本、启停状态及图标资源。

### 4. `dsh-mcp` & `dsh-lsp` 完整能力补齐

- **`dsh-mcp`**：
  - 实现 [mcp-resources/src/tools.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/mcp/mcp-resources/src/tools.ts) 的 3 个只读并发安全工具：**`list_mcp_resources`**、**`list_mcp_resource_templates`**、**`read_mcp_resource`**；
  - 对接 `mcp-account` OAuth 2.0 + PKCE 授权回调路由到 `dsh-credentials` 与 Connectors 页；
  - 监听 MCP 服务端 `notifications/tools/list_changed` 自动重载动态新增的工具列表。
- **`dsh-lsp`**：补充 `textDocument/didOpen` / `didChange` / `didClose` 版本跟踪、受文件修改/工作区切换触发的状态失效，以及返回结构化 `LSP_UNAVAILABLE` 错误码。

---

## 模块二（Phase 8B）：重型原生能力（全面参考 `opencode-rune`）

| 新建 / 升级 Crate | 参考原型 | 核心架构设计与特性 |
|---|---|---|
| **`dsh-browser-pane` & `dsh-browser-policy`** | [browser-pane](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/browser-pane/src/protocol.rs) + [browser-policy](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/browser-policy/src/lib.rs) | 1. 按需派生独立 CEF 引擎进程 `apps/dsh-browser-engine`，主进程零 C++ 编译负担；<br>2. 通过 AF_UNIX Socket（Windows 10/11 原生支持）走 Line-delimited JSON 协议传输鼠标/键盘/Tab/Favicon 事件与离屏 GPU/共享内存帧；<br>3. `browser-policy` 强制校验：禁止含凭据的 HTTP(S) URL，限制 `file://` 及所有子资源在物理 canonical 工作区根目录内部（防 symlink & Windows reparse point 逃逸），仅开放 **22 个审核安全 CDP 方法** 供 `browser-use` Agent 自动化工具调用；<br>4. 移植 **5 态驻留机 `TabResidency`**（`Active` / `Hidden` 1FPS / `Frozen` CDP 冻结 / `Hibernated` 销毁引擎保留元信息 / `Waking`）。 |
| **`dsh-office-preview`** | [office-preview](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/office-preview/src/engine.rs) | 1. 每打开文档派发 1 独占后台线程，只保留最新请求 `Job::{Scene, Layout, Frame, Cells, Position, Reopen}`；<br>2. 纯 Rust 解析 `.docx`/`.xlsx`/`.pptx` 输出矢量 `vello::Scene`（电子表格仅渲染当前视口格栅 + 无障碍阅读/复制 Range 提取）；<br>3. 与 `tool-office` 分工：`dsh-office-preview` 负责本地零外部依赖高质量预览与表格提取，可选对接 Python/LibreOffice `office-kit` 实现复杂格式转写或重算。 |
| **`dsh-terminal` (`vt` 升级)** | [terminal/src/core.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/terminal/src/core.rs) + [marks.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/terminal/src/marks.rs) + [render_extract.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/terminal/src/render_extract.rs) | 集成 **`libghostty-vt`** C ABI 封装（加 feature flag 默认静态构建，无可用工具链可回退 `portable-pty` 字节流裁剪）：提供按 `RowId` 缓存的增量屏幕快照、`OSC 133` Shell CommandMark 精确边界捕获（命令耗时+退出码）、Kitty 键盘协议与 Windows `win32-input-mode` `CTRL_BREAK` 序列。 |
| **`dsh-generative-ui`** | [rune-parts/src/catalog.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/rune-parts/src/catalog.rs) + [check.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/rune-parts/src/check.rs) | 引入紧凑安全的 ```` ```ui ```` outline 语法与 `18` 个部件原语（`row/col/box/screen/phone/arrow/title/text/item/kv/say/tools/from/toggle/button/field/chips/rule`）及 `BudgetProfile` 结构化报错自愈检查，供终端/Web/原生端共用富组件卡片。 |
| **`dsh-speech`** | [hex-client/src/lib.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/hex-client/src/lib.rs) | 实现本地语音听写守护进程发现与 `/dictations` + 流式音频上传双模封装；未来可平滑挂载本地 Whisper/SenseVoice ONNX 推理后端，为 Web/桌面端提供低延迟 STT。 |

---

## 模块三（Phase 8C，可选远期）：纯 Rust 桌面客户端与 WebGPU WASM 端

若决定彻底淘汰 Electron + React，构建极速原生桌面端（`apps/dsh-desktop`）与统一浏览器端（`apps/dsh-web` `wasm32`），应直接复用 `opencode-rune` 的已验证底座与打包策略：

1. **内核与状态纪律**：
   - **`dsh-ui-kernel`（对标 [opencode-kernel](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-kernel/src/lib.rs)）**：引入 `Slot<T>` 静态原子槽 + `Tracked<T>` 区域订阅追踪、`LifecycleScheduler` 四相调度（`Ingest -> Derive -> React -> Persist`）、`OverlayDispatcher` 弹窗与按键层次解耦；
   - **`ServerPool<T>`（对标 [server_pool.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-runtime/src/server_pool.rs)）**：一实例同时直连本地内嵌 `dsh` 内核与多台远端 `dsh --profile web` / SSH 主机而无需切换重载窗口。
2. **Feature 插件化与显式状态机**：
   - 遵循 `opencode-rune` **Three-Lane Rule**：所有 UI 特性 crate（Chat Timeline / Diff Viewer / Goal Pill / BTW Panel / Terminal Drawer / SSH Dialog）全部启用 `#![forbid(unsafe_code)]`，全部异步步骤声明为显式 `enum State` + `step() -> Effects`。
3. **Windows 无管理员安装与快速冷启（对标 [win-install](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/win-install/src/lib.rs) + `desktop-thin` / `desktop-library`）**：
   - 拆分为超薄启动器 `dsh-desktop.exe`（仅数百 KB 含图标、单实例检查、HKCU 协议激活）与核心运行时 DLL；安装器全程写 `%LOCALAPPDATA%` 与 `HKEY_CURRENT_USER`，配合 `authenticode` 签名，消除杀软首启全量扫描卡顿与 UAC 弹窗。

---

## Phase 8 验收测试用例清单

1. **原版 Web 前端零修改联调（Phase 8A 核心里程碑）**：
   - 在原仓库构建 `deepseek-harness/apps/web/dist`；
   - 运行 `dsh-cli --profile web --frontend-dist ../deepseek-harness/apps/web/dist`；
   - 在真实浏览器完成：**创建工作区（含原生目录选择）→ 新建对话选择 `ptc`/`standard` preset → 流式输出与审批放行 → `/export` 下载完整 ZIP → 在浏览器右侧面板交互式操作 PTY 终端 → 用编辑器 `open-in-app` 拉起 VS Code**。
2. **`browser-policy` 沙箱红队穿透测试**：构造带用户名密码 URL、穿越 `file://` symlink 指向 `/etc/passwd` 或 `%WINDIR%`、未在 22 个允许列表内的 CDP 方法（如 `Browser.close` 或 `Page.setDownloadBehavior` 无限制路径），验证全数被 `browser-policy` 在协议发往 CEF Sidecar 前精准拦截。
3. **`office-preview` 与 `rune-parts` 边界测试**：投喂带合并单元格与跨页图表的 `.xlsx`/`.docx` 验证线程取消与最新优先队列切换无堆积内存泄露；测试嵌套超 depth=4 或未知零件的 ```` ```ui ```` 字符串返回含准确行号提示的可自愈 `Issue`。
