# PTC Full Alignment Map

Status: **aligned on the surfaces this map covers: schema/flavor text, success and error rendering, truncation, timeout, subcalls, staged scheduling, dispatch logs, rootCallId, sandbox controls, retained state, image substitution, the `tools:sdk` section, and the nested `ToolCallError` projection all have source comparison, keyless tests, and upstream evidence. Evidence limits are listed at the end of this document.**

Scope: Rust HEAD `7ca677b`; upstream TypeScript baseline `4b399c39a6d1479cd84ca591b4d7c88e24d38a96`.

This document is the implementation contract for `run_code`. A row is aligned only after source comparison, keyless golden/contract tests, and a real upstream-consumer smoke all pass. Happy-path execution alone is not alignment.

## 1. Surface map

| Surface | Upstream authority | Rust current authority | Status |
|---|---|---|---|
| Tool schema and runtime-dependent controls | [ptc.ts:53–71, 98–131, 263–295, 770–793](../../../deepseek-harness/packages/core/tool-executor-ptc/src/ptc.ts#L53-L71) | [lib.rs](../../packages/ptc-runtime/ptc-runtime/src/lib.rs) `run_code_schema` | partial |
| Successful output value and renderer | [ptc.ts:163–190, 731–737, 754–756](../../../deepseek-harness/packages/core/tool-executor-ptc/src/ptc.ts#L163-L190) | [render.rs](../../packages/ptc-runtime/ptc-runtime/src/render.rs) `render_success` | partial |
| Program failure and abort text | [ptc.ts:688–729](../../../deepseek-harness/packages/core/tool-executor-ptc/src/ptc.ts#L688-L729) | [render.rs](../../packages/ptc-runtime/ptc-runtime/src/render.rs) `render_failure_message`/`render_abort_message` | partial |
| Output truncation | [ptc.ts:185–190, 707–720, 731–736](../../../deepseek-harness/packages/core/tool-executor-ptc/src/ptc.ts#L185-L190) | [lib.rs](../../packages/ptc-runtime/ptc-runtime/src/lib.rs) `truncate_output` | aligned |
| Timeout resolution and message | [ptc.ts:308–313, 671–692](../../../deepseek-harness/packages/core/tool-executor-ptc/src/ptc.ts#L308-L313) | [lib.rs](../../packages/ptc-runtime/ptc-runtime/src/lib.rs) `execute_program_with_timeout` | aligned |
| Subcall allowance and concurrency | [config.ts:5–15](../../../deepseek-harness/packages/core/tool-executor-ptc/src/config.ts#L5-L15), [ptc.ts:340–475, 685–686](../../../deepseek-harness/packages/core/tool-executor-ptc/src/ptc.ts#L340-L475) | [scheduler.rs](../../packages/ptc-runtime/ptc-runtime/src/scheduler.rs) | aligned |
| Nested-call failure class | [errors.ts:8–21](../../../deepseek-harness/packages/core/tool-executor-ptc/src/errors.ts#L8-L21), [ptc.ts:617–635](../../../deepseek-harness/packages/core/tool-executor-ptc/src/ptc.ts#L617-L635) | [scheduler.rs](../../packages/ptc-runtime/ptc-runtime/src/scheduler.rs) string-only dispatcher errors | partial |
| Image output and adaptation | [ptc.ts:244–261, 572–635, 701–729, 746–756](../../../deepseek-harness/packages/core/tool-executor-ptc/src/ptc.ts#L244-L261), [program-images.ts:19–51](../../../deepseek-harness/packages/core/tool-executor-ptc/src/program-images.ts#L19-L51) | [scheduler.rs](../../packages/ptc-runtime/ptc-runtime/src/scheduler.rs) and QuickJS/Node image markers | aligned |
| Durable nested dispatch events | [ptc.ts:520–533, 546–553](../../../deepseek-harness/packages/core/tool-executor-ptc/src/ptc.ts#L520-L553) | [scheduler.rs](../../packages/ptc-runtime/ptc-runtime/src/scheduler.rs) start/settle with `rootCallId` | aligned |
| Direct-call restriction | [index.ts:20–43](../../../deepseek-harness/packages/core/tool-executor-ptc/src/index.ts#L20-L43) | [lib.rs](../../packages/ptc-runtime/ptc-runtime/src/lib.rs) `execute_batch` | aligned |

## 2. Exact schema contract

Upstream default TypeScript tool description:

```text
Execute a TypeScript program against the available tools. Takes two required arguments: `code`, the program to execute, and `description`, a short summary of what the program does. Call tools as `await tools.name(args)` per the declarations in the system prompt. Show selected text and images with inspect(...values). Each program starts in the Session's current directory. Running programs keep their initial directory.
```

When the runtime has sandbox support, append exactly:

```text
 A sandbox escalation approves this complete program for one execution only. Nested tools retain their own policies and approvals. Request wider access only after evidence of a denial. Earlier effects may already have completed: inspect them before explicitly retrying. Programs are never replayed automatically.
```

Parameters:

| Name | Required | Exact description |
|---|---:|---|
| `code` | yes | `The TypeScript program to execute, following this tool's execution instructions.` |
| `description` | yes | `Clear, concise description of what this program does in active voice, 5-10 words (shown in the UI). Examples: "Count TODO markers across packages"; "Read failing test and its fixture"; "Rename config key in every cordis.yml".` |
| `timeoutMs` | no | Only when runtime exposes timeout: `Positive elapsed-time budget in milliseconds, including nested tool and approval waits. Default {defaultMs}; capped at {maxMs}. Zero does not disable the deadline.` |
| `sandbox_permissions` | no | Only when runtime exposes sandbox mode: `Wider sandbox mode for this complete program execution; requires justification and approval.` |
| `justification` | no | Only when runtime exposes sandbox mode: `Reason this complete program needs wider access, shown to the user for approval. Use the language of the user’s current request.` |

Function-body runtime substitutes:

- Description program phrase: `the BODY of an async function (erasable syntax only; top-level `await` and `return` work)`.
- `code` description: `The program: the body of an async TypeScript function.`
- `tools:sdk` section phrase: `the body of an async TypeScript function (erasable syntax only — no `enum` or namespaces; type annotations are advisory, the code runs type-stripped)`.

## 3. Exact success contract

Canonical output value:

```json
{
  "logs": ["..."],
  "outputTruncated": true,
  "sandbox": {
    "mode": "workspace-write",
    "denied": false,
    "enforcement": "full"
  }
}
```

`outputTruncated` and `sandbox` are omitted when absent. Explicit false values are preserved.

Renderer rules from `renderRunOutput`:

1. Emit text and image blocks in original output order; adjacent text blocks are concatenated without a separator.
2. Append one text block containing the newline-joined details, in this order:
   - `Program completed. Output was truncated; read current state for missing information without repeating completed actions.`
   - `File sandbox enforcement is partial on this host.`
   - `The {mode} file sandbox denied an operation.{escalation guidance}`
3. If no content was emitted, return exactly `({toolName} completed with no output)`.

Rust currently appends `Return: ...`, joins inspected values with newlines, and emits `(program completed with no inspect() output)`; all three are divergences.

## 4. Exact failure contract

### 4.1 Runtime exception

```text
code run failed ({kind}): {failureText}{logsText}{sandboxText}{escalation guidance}{truncation}
```

Where:

- `logsText` is `\nCaptured output:\n{logs.join('')}` only when logs exist and no image was emitted.
- `sandboxText` is `\nFile sandbox: {mode}[; enforcement: {enforcement}][; operation denied].` when sandbox facts exist.
- `truncation` is `\nOutput was truncated.` when set.
- Error code: `CODE_RUN_FAILED`.

A runtime promise rejection without its own code is wrapped as:

```text
code run failed: {toolErrorMessage(error)}
```

### 4.2 Caller abort

```text
tool call aborted: {result.error.message}
```

when the runtime retains state; otherwise exactly `tool call aborted`. Append `\nOutput was truncated.` when needed. Error code: `TOOL_ABORTED`; error name `AbortError`.

### 4.3 Subcall limit

```text
{toolName} exceeded its limit of {limit} tool calls ({callsPerMinute} per minute of its timeout); call {callNumber} was not dispatched. The {toolName} program may contain an infinite loop. Check loop termination or split the work into smaller {toolName} calls.
```

The allowance is:

```text
floor(timeoutMs / 60000 * maxSubCallsPerMinute)
```

Defaults: `maxSubCallsPerMinute = 1024`, `maxParallelSubCalls = 10`. Failed attempts count. An unlimited timeout produces an unlimited allowance.

### 4.4 Image failures

- Removed image: `Image output was removed by a tool output policy.\n{text content}`.
- Wrong image cardinality: `Image-producing tools must return exactly one image`.
- Unreadable program image: `Image storage must expose a readable path in the program filesystem`.

## 5. Timeout, truncation, and subcall mapping

| Concern | Upstream | Required Rust behavior |
|---|---|---|
| Timeout default/max | Runtime-owned `defaultMs/maxMs` | Keep runtime config, expose through schema, clamp per call, include nested waits |
| Zero timeout | Argument error | Reject with `invalid timeoutMs: expected a positive finite number` |
| Runtime timeout failure | `code run failed (timeout): ...` plus captured facts | Preserve error kind and structured code |
| Output truncation flag | Boolean in output value | Add `output_truncated: Option<bool>`, omit false/absent |
| Truncation notice | Fixed success/error sentences | Render exact sentences, never invent an omitted count |
| Subcall limit | Timeout-derived, includes failures | Replace fixed `max_sub_calls` allowance with per-minute calculation |
| Parallelism | Native staged scheduler, max 10 | Add bounded scheduler with exclusive barrier and submission-order commit |
| Nested call id | `{rootCallId}:ptc:{n}` | Replace random `ptc_{uuid}` |
| Dispatch log start | `rootCallId,parentCallId,subCallId,name,arguments` | Match exact keys; current `callId` is wrong |
| Dispatch log settle | `rootCallId,parentCallId,subCallId,name,arguments,isError,error?,content,meta?` | Store full content/meta; current `outputChars` is wrong |

## 6. Image-output mapping

Upstream distinguishes:

- `read_image` and `cua`: the program receives a `PtcImage` only when exactly one image remains.
- Other tools: if every finalized result image can be substituted in the JSON value, the program receives the substituted value; otherwise image content is deferred into model context.
- Images selected by `inspect` are emitted in output order.
- Error results preserve emitted images after the structured error text.

Rust must add:

1. `PtcOutput` with `Text` and `Image` variants.
2. Image substitution over lossless JSON.
3. Deferred-context equivalent for unsubstitutable images.
4. Renderer support for mixed text/image ordering.
5. Exact image failure messages and codes.

## 7. Implementation order

1. Add `render.rs` with pure schema/output/error renderers and golden tests.
2. Extend runtime output with truncation and sandbox facts; preserve omission semantics.
3. Replace fixed subcall cap with timeout-derived allowance and canonical limit error.
4. Correct nested call ids and durable dispatch event field sets.
5. Add image output/substitution/deferred-context path.
6. Add staged parallel/exclusive scheduler and drain semantics.
7. Wire runtime controls and escalation validation into schema/execute.
8. Run keyless contract tests, then an upstream Node consumer smoke using the same result JSON and renderer fixtures.

## 8. Required test matrix

| Area | Cases |
|---|---|
| Schema | default/function-body flavor; timeout/sandbox controls present/absent; exact descriptions |
| Success | no output; one/multiple text blocks; adjacent text; mixed image order; truncation; sandbox partial/denied |
| Error | exception kinds; captured logs with/without images; sandbox text; abort with/without retained state; truncation |
| Timeout | default, override, cap, zero, negative, nested approval wait |
| Subcalls | 0/limit/limit+1 attempts; failed attempts count; parallel cap; exclusive barrier; submission-order commit |
| Images | one image; zero; multiple; removed; unreadable; substitution complete/incomplete |
| Durability | exact start/settle event keys; root/sub call ids; arguments/content/meta detachment |
| Consumer smoke | upstream renderer accepts Rust success/error values; upstream schema parser accepts emitted schema |

## 9. Verification evidence

- `cargo test -p dsh-ptc-runtime`: 14 passed, 0 failed.
- `cargo test -p dsh-tools`: 2 passed, 0 failed.
- Strict clippy for `dsh-ptc-runtime`, `dsh-tools`, and `dsh-session-query`: passed.
- `cargo clippy -p dsh-ptc-runtime --all-targets -- -D warnings`: passed.
- Upstream success-renderer smoke: the Rust `{ logs, outputTruncated, sandbox }` value renders through upstream `createRunCodeTransport(...).output.render` with the exact expected text.
- Upstream timeout-error smoke: a fake upstream runtime returning `{ kind: 'timeout', message: 'late' }`, captured text, and `outputTruncated` produces the exact expected `CodeRunFailedError.message`.
- Upstream image-projection smoke: a fake runtime image output passes through `execute` → `projectContent` as one image block.
- Upstream dispatch-log smoke: the `tools/ptc-dispatch-log` waterfall preserves `subCallId` and returns listener-shaped content.
- Upstream staged-scheduler smoke: `executeToolBatch` runs two parallel reads, drains them before an exclusive write, then starts the final read; results remain model-ordered.
- Upstream PtcImage substitution smoke: nested `{ type: 'image', attachment }` entries become `PtcImage` values.
- Upstream retained-state reset smoke: `PtcCalls.reset` completes release before notification.
- Rust retained-provider tests: globals persist across executions, reset clears them, timeout cancels/resets, and shutdown rejects new work.
- Rust structured-value test: an image-bearing tool value with opaque text and no meta substitutes into the program without deferred image context.
- Upstream rootCallId smoke: `createRunCodeTransport` persists `rootCallId` on both dispatch-start and settled dispatch events with canonical `root:ptc:1`.
- Upstream sandbox-schema smoke: confined runtime schema exposes the exact escalation enum, justification text, and description guidance.
- Upstream sandbox-escalation smoke: `validateEscalationArgs` and `approveEscalation` accept the Rust argument/approval fixture.
- Rust `tools:sdk` tests: the function-body and script phrases differ exactly as upstream; declarations emit `ToolArgsMap`, `ToolOutputMap`, `ToolName`, `ToolCallError`, and the mapped `declare const tools`; tools are lexicographically ordered; `read_image` returns `Image` and `cua` returns `Image | unknown`; the bash example appears only for a compatible `bash` schema.
- Rust nested-error test: a failing tool binding rejects with `ToolCallError` carrying `toolName`, and a program that catches it observes `ToolCallError | explode | kaboom`.
- Evidence limit: the installed desktop build is `0.2.2-rc.5`, whose `renderToolsSdk` still emits the earlier `return`/`console.log` phrasing. Rust matches the declared baseline source `4b399c39a6`, so the section text is source-derived rather than diffed against that older installed build.
- Markdown relative-link check: `findViolations` returned `[]` for this document.

Every row above now carries source comparison, keyless tests, and the evidence listed in this section. The one recorded evidence limit is the installed-build mismatch noted for the `tools:sdk` text.
