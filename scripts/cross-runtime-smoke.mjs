import { registerHooks } from 'node:module'
import { existsSync, mkdirSync, readdirSync, readFileSync, rmSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { zstdDecompressSync } from 'node:zlib'
import { execFileSync } from 'node:child_process'
import ts from '../../deepseek-harness/node_modules/typescript/lib/typescript.js'

const here = dirname(fileURLToPath(import.meta.url))
const dshRsRoot = resolve(here, '..')
const upstreamRoot = resolve(dshRsRoot, '..', 'deepseek-harness')
const packagesRoot = resolve(upstreamRoot, 'packages')

// Build @deepseek-ai/* -> src/*.ts map from upstream package.json files (packages/*/* and vendor/*)
const pkgDirByName = new Map()
for (const group of readdirSync(packagesRoot, { withFileTypes: true })) {
  if (!group.isDirectory()) continue
  const groupDir = resolve(packagesRoot, group.name)
  for (const pkg of readdirSync(groupDir, { withFileTypes: true })) {
    if (!pkg.isDirectory()) continue
    const pkgDir = resolve(groupDir, pkg.name)
    const pkgJsonPath = resolve(pkgDir, 'package.json')
    if (!existsSync(pkgJsonPath)) continue
    const pkgJson = JSON.parse(readFileSync(pkgJsonPath, 'utf8'))
    if (pkgJson.name) pkgDirByName.set(pkgJson.name, pkgDir)
  }
}
const vendorRoot = resolve(upstreamRoot, 'vendor')
if (existsSync(vendorRoot)) {
  for (const pkg of readdirSync(vendorRoot, { withFileTypes: true })) {
    if (!pkg.isDirectory()) continue
    const pkgDir = resolve(vendorRoot, pkg.name)
    const pkgJsonPath = resolve(pkgDir, 'package.json')
    if (!existsSync(pkgJsonPath)) continue
    const pkgJson = JSON.parse(readFileSync(pkgJsonPath, 'utf8'))
    if (pkgJson.name) pkgDirByName.set(pkgJson.name, pkgDir)
  }
}

function resolveTsEntry(pkgDir, subpath = '.') {
  const pkgJson = JSON.parse(readFileSync(resolve(pkgDir, 'package.json'), 'utf8'))
  const exp = pkgJson.exports?.[subpath]
  const rawTarget = typeof exp === 'string' ? exp : (exp?.default ?? pkgJson.main ?? 'lib/index.js')
  const rel = rawTarget.replace(/^\.\//, '').replace(/^lib\//, 'src/').replace(/\.js$/, '.ts')
  const candidate = resolve(pkgDir, rel)
  if (existsSync(candidate)) return candidate
  const fallback = resolve(pkgDir, 'src/index.ts')
  return existsSync(fallback) ? fallback : null
}

registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith('@deepseek-ai/')) {
      const parts = specifier.split('/')
      const pkgName = parts.slice(0, 2).join('/')
      const subpath = parts.length > 2 ? `./${parts.slice(2).join('/')}` : '.'
      const pkgDir = pkgDirByName.get(pkgName)
      if (pkgDir) {
        const tsEntry = resolveTsEntry(pkgDir, subpath)
        if (tsEntry) return { shortCircuit: true, url: pathToFileURL(tsEntry).href }
      }
    }
    if ((specifier.startsWith('./') || specifier.startsWith('../')) && context.parentURL?.startsWith('file:///')) {
      const base = dirname(fileURLToPath(context.parentURL))
      const cand = resolve(base, specifier)
      if (existsSync(cand) && cand.endsWith('.ts')) {
        return { shortCircuit: true, url: pathToFileURL(cand).href }
      }
    }
    return nextResolve(specifier, context)
  },
  load(url, context, nextLoad) {
    if (url.endsWith('.ts')) {
      const src = readFileSync(fileURLToPath(url), 'utf8')
      const out = ts.transpileModule(src, {
        compilerOptions: {
          module: ts.ModuleKind.ESNext,
          target: ts.ScriptTarget.ES2022,
        },
      })
      return { shortCircuit: true, format: 'module', source: out.outputText }
    }
    return nextLoad(url, context)
  },
})

// 1. Upstream pi-ai replay.ts consumes Rust ReplayEnvelope v2 with native signatures
const { toPiAssistant } = await import(pathToFileURL(resolve(packagesRoot, 'llm/llm-pi-ai/src/replay.ts')).href)

function assert(cond, msg) {
  if (!cond) throw new Error(`Cross-runtime smoke failed: ${msg}`)
}

const anthropicMsg = toPiAssistant({
  id: 'm1',
  role: 'assistant',
  content: [
    { type: 'reasoning', text: 'hmm' },
    { type: 'reasoning', text: '' },
    { type: 'text', text: 'answer' },
  ],
  source: {
    type: 'model',
    provider: 'anthropic',
    model: 'claude-test',
    replayState: {
      response: {
        kind: 'pi-ai',
        version: 2,
        api: 'anthropic-messages',
        provider: 'anthropic',
        model: 'claude-test',
        stopReason: 'stop',
      },
      blocks: [
        { type: 'reasoning', thinkingSignature: 'sig_1' },
        { type: 'reasoning', thinkingSignature: 'redacted_blob', redacted: true },
        { type: 'text' },
      ],
    },
  },
}, (reason) => { throw new Error(`unexpected replay degradation: ${reason}`) })

assert(anthropicMsg.api === 'anthropic-messages', `expected anthropic-messages, got ${anthropicMsg.api}`)
assert(anthropicMsg.content[0].thinkingSignature === 'sig_1', 'missing thinkingSignature')
assert(anthropicMsg.content[1].redacted === true, 'missing redacted flag')

const responsesMsg = toPiAssistant({
  id: 'm2',
  role: 'assistant',
  content: [{ type: 'text', text: 'hello' }],
  source: {
    type: 'model',
    provider: 'openai',
    model: 'gpt-test',
    replayState: {
      response: {
        kind: 'pi-ai',
        version: 2,
        api: 'openai-responses',
        provider: 'openai',
        model: 'gpt-test',
        stopReason: 'stop',
      },
      blocks: [{ type: 'text', textSignature: 'msg_123' }],
    },
  },
}, (reason) => { throw new Error(`unexpected replay degradation: ${reason}`) })

assert(responsesMsg.api === 'openai-responses', `expected openai-responses, got ${responsesMsg.api}`)
assert(responsesMsg.content[0].textSignature === 'msg_123', 'missing textSignature')

const completionsMsg = toPiAssistant({
  id: 'm3',
  role: 'assistant',
  content: [{ type: 'tool-call', id: 'call_1', name: 'ping', arguments: '{}' }],
  source: {
    type: 'model',
    provider: 'google',
    model: 'gemini-test',
    replayState: {
      response: {
        kind: 'pi-ai',
        version: 2,
        api: 'openai-completions',
        provider: 'google',
        model: 'gemini-test',
        stopReason: 'toolUse',
      },
      blocks: [{ type: 'tool-call', thoughtSignature: 'tsig_9' }],
    },
  },
}, (reason) => { throw new Error(`unexpected replay degradation: ${reason}`) })

assert(completionsMsg.api === 'openai-completions', `expected openai-completions, got ${completionsMsg.api}`)
assert(completionsMsg.content[0].thoughtSignature === 'tsig_9', 'missing thoughtSignature')
console.log('PASS [1/2]: upstream toPiAssistant accepted all 3 Rust ReplayEnvelope v2 signature shapes without degradation')

// 2. Upstream session-format validates a real Rust session.v4.jsonl.zstd
const sessionFormat = await import(pathToFileURL(resolve(packagesRoot, 'session/session-format/src/index.ts')).href)
const tmpHome = resolve(dshRsRoot, 'target', 'cross-smoke-home')
rmSync(tmpHome, { recursive: true, force: true })
mkdirSync(tmpHome, { recursive: true })
try {
  // Run dsh-cli --dump-config just to verify binary builds/runs; if DEEPSEEK_API_KEY is present, also generate a live session.v4.jsonl.zstd
  if (process.env.DEEPSEEK_API_KEY) {
    execFileSync('cargo', ['run', '--offline', '-q', '-p', 'dsh-cli', '--', '--profile', 'headless', 'Reply with exactly: pong'], {
      cwd: dshRsRoot,
      env: { ...process.env, DSH_HOME: tmpHome },
      stdio: 'pipe',
    })
    const sessionsDir = resolve(tmpHome, 'sessions')
    const zstFiles = []
    for (const proj of readdirSync(sessionsDir, { withFileTypes: true })) {
      if (!proj.isDirectory()) continue
      for (const s of readdirSync(resolve(sessionsDir, proj.name), { withFileTypes: true })) {
        if (!s.isDirectory()) continue
        const f = resolve(sessionsDir, proj.name, s.name, 'session.v4.jsonl.zstd')
        if (existsSync(f)) zstFiles.push(f)
      }
    }
    assert(zstFiles.length > 0, 'no session.v4.jsonl.zstd generated by dsh-cli')
    const rawJsonl = zstdDecompressSync(readFileSync(zstFiles[0])).toString('utf8')
    const lines = rawJsonl.trim().split('\n').map((line) => JSON.parse(line))
    assert(lines.length >= 2, 'expected header + events in session.v4.jsonl.zstd')
    const version = sessionFormat.inspectSessionFormatVersion(lines[0])
    assert(version === 4, `expected formatVersion 4, got ${version}`)
    const header = sessionFormat.snapshotSessionFormatHeader(lines[0])
    assert(header.version === 4, `expected snapshot version 4, got ${header.version}`)
    for (const ev of lines.slice(1)) {
      sessionFormat.snapshotSessionFormatJson(ev)
      assert(typeof ev.seq === 'number' && typeof ev.type === 'string', `invalid event shape: ${JSON.stringify(ev)}`)
    }
    console.log(`PASS [2/2]: upstream session-format validated Rust session.v4.jsonl.zstd (${lines.length} records)`)
  } else {
    console.log('SKIP [2/2]: DEEPSEEK_API_KEY not set; skipping live dsh-cli session.v4.jsonl.zstd generation')
  }
} finally {
  rmSync(tmpHome, { recursive: true, force: true })
}
