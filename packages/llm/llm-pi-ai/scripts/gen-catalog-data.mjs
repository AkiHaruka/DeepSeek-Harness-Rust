#!/usr/bin/env node
/**
 * Regenerate src/catalog.json from the installed pi-ai catalog.
 *
 * The Rust port pins the same catalog the TypeScript package resolves through
 * `@earendil-works/pi-ai/providers/all`, so route defaults (endpoint, api,
 * context window, output capability, modalities, reasoning map, compat) come
 * from data instead of being retyped. Run this after a pi-ai upgrade and commit
 * the result together with provider_data.rs:
 *
 *   node packages/llm/llm-pi-ai/scripts/gen-catalog-data.mjs
 *   node packages/llm/llm-pi-ai/scripts/gen-catalog-data.mjs --check
 *
 * Source layout (pi-ai 1.3.x):
 *   dist/providers/data/<provider>.json   chat/image/classifier models by api group
 *   dist/providers/<provider>.js          provider declaration, incl. baseUrl
 *   ../../../llm-pi-ai/src/provider-data.generated.ts  provider order + endpoint/env
 *
 * `flattenChatModelCatalog` (dist/model-catalog.js) keeps group order, then
 * model order, keeps `type === "chat"`, and keys by `model.id`; a repeated id
 * keeps its first position and its last value. This script reproduces that.
 */
import { readFileSync, writeFileSync, existsSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const here = dirname(fileURLToPath(import.meta.url))
const crate = resolve(here, '..')
const repo = resolve(crate, '../../..')
const defaultSource = join(repo, '../deepseek-harness/packages/llm/llm-pi-ai/node_modules/@earendil-works/pi-ai')
const source = process.argv.find((arg) => arg.startsWith('--source='))?.slice('--source='.length) ?? defaultSource
const check = process.argv.includes('--check')

/** Fields of a pi-ai `Model` this port materializes, in a fixed order. */
const MODEL_FIELDS = [
  'id', 'name', 'api', 'baseUrl', 'reasoning', 'thinkingLevelMap', 'input',
  'contextWindow', 'maxTokens', 'compat', 'inputLimits',
]

/** Provider ids in provider-data.generated.ts order, so both tables agree. */
function providerOrder() {
  const path = join(crate, 'src/provider-data.generated.ts')
  const text = existsSync(path) ? readFileSync(path, 'utf8') : readFileSync(
    join(repo, '../deepseek-harness/packages/llm/llm-pi-ai/src/provider-data.generated.ts'), 'utf8')
  return [...text.matchAll(/^ {2}'([^']+)': \{/gm)].map((match) => match[1])
}

/**
 * The provider's own `baseUrl` when its declaration states a fixed endpoint.
 * A module-level constant (`baseUrl: OPENROUTER_BASE_URL`) is resolved; a
 * factory-computed endpoint (radius, whose models carry their own baseUrl) is not.
 */
function providerBaseUrl(dir, id) {
  const path = join(dir, 'dist/providers', `${id}.js`)
  if (!existsSync(path)) return undefined
  const source = readFileSync(path, 'utf8')
  const match = source.match(/^\s*baseUrl: (.*),?$/m)
  if (match === null) return undefined
  let value = match[1].replace(/,$/, '').trim()
  const identifier = value.match(/^([A-Za-z_$][\w$]*)$/)
  if (identifier !== null) {
    const declared = source.match(new RegExp(`const ${identifier[1]} = "([^"]*)"`))
    value = declared?.[1] ?? ''
  } else {
    value = value.match(/^"([^"]*)"$/)?.[1] ?? ''
  }
  return value === '' ? undefined : value
}

/** `flattenChatModelCatalog`, restricted to the fields this port materializes. */
function chatModels(values) {
  const ordered = new Map()
  for (const group of Object.values(values)) {
    for (const model of Object.values(group)) {
      if (model.type !== 'chat') continue
      const projected = {}
      for (const field of MODEL_FIELDS) {
        if (model[field] === undefined) continue
        if (field === 'baseUrl' && model[field] === '') continue
        projected[field] = model[field]
      }
      ordered.set(model.id, projected)
    }
  }
  return [...ordered.values()]
}

function build() {
  const manifest = JSON.parse(readFileSync(join(source, 'dist/providers/data/.manifest.json'), 'utf8'))
  const version = JSON.parse(readFileSync(join(source, 'package.json'), 'utf8')).version
  const providers = []
  for (const id of providerOrder()) {
    const dataPath = join(source, 'dist/providers/data', `${id}.json`)
    if (!existsSync(dataPath)) throw new Error(`${id}: the installed catalog ships no data file`)
    const models = chatModels(JSON.parse(readFileSync(dataPath, 'utf8')))
    const baseUrl = providerBaseUrl(source, id)
    providers.push({ id, ...(baseUrl === undefined ? {} : { baseUrl }), models })
  }
  return {
    generatedFrom: `@earendil-works/pi-ai ${version} dist/providers/data (generatedAt ${manifest.generatedAt})`,
    providers,
  }
}

/** Pretty structure, compact rows: one model per line keeps the diff skimmable. */
function render(doc) {
  const lines = ['{', `  "generatedFrom": ${JSON.stringify(doc.generatedFrom)},`, '  "providers": [']
  doc.providers.forEach((provider, index) => {
    const fields = [`      "id": ${JSON.stringify(provider.id)},`]
    if (provider.baseUrl !== undefined) fields.push(`      "baseUrl": ${JSON.stringify(provider.baseUrl)},`)
    lines.push('    {', ...fields)
    if (provider.models.length === 0) {
      lines.push('      "models": []')
    } else {
      lines.push('      "models": [')
      provider.models.forEach((model, at) => {
        lines.push(`        ${JSON.stringify(model)}${at === provider.models.length - 1 ? '' : ','}`)
      })
      lines.push('      ]')
    }
    lines.push(`    }${index === doc.providers.length - 1 ? '' : ','}`)
  })
  lines.push('  ]', '}')
  return `${lines.join('\n')}\n`
}

const rendered = render(build())
const target = join(crate, 'src/catalog.json')
if (check) {
  const current = existsSync(target) ? readFileSync(target, 'utf8').replace(/\r\n/g, '\n') : undefined
  if (current !== rendered) throw new Error('src/catalog.json is stale; run node packages/llm/llm-pi-ai/scripts/gen-catalog-data.mjs')
  console.log('catalog data matches the installed pi-ai catalog.')
} else {
  writeFileSync(target, rendered)
  console.log(`wrote ${target} (${rendered.length} bytes)`)
}
