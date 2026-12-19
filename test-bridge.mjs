// Offline smoke test for tool-bridge: mocks the Host ctx, asserts every tool's
// happy path and the important failure paths. Run with: node test-bridge.mjs
import assert from 'node:assert/strict'
import { promises as fs } from 'node:fs'
import os from 'node:os'
import path from 'node:path'

const ROOT = path.join(os.tmpdir(), 'tool-bridge-test-state-' + process.pid)
process.env.DSH_BRIDGE_ROOT = ROOT
await fs.rm(ROOT, { recursive: true, force: true })

const plugin = (await import('./index.mjs')).default

const tools = new Map()
const promptCalls = []
const cancelCalls = []

const sessions = [
  { sessionId: 'session-aaaa1111-0000-0000-0000-000000000000', cwd: 'D:\\work', updatedAt: Date.now(), running: false, blank: false, agentAvailable: true, origin: undefined },
  { sessionId: 'session-bbbb2222-0000-0000-0000-000000000000', cwd: 'D:\\work', updatedAt: Date.now() - 5000, running: false, blank: true, agentAvailable: true, origin: undefined },
  { sessionId: 'session-cccc3333-0000-0000-0000-000000000000', cwd: 'D:\\work', updatedAt: Date.now() - 9000, running: true, blank: false, agentAvailable: true, origin: undefined },
]

const inspection = {
  meta: { version: 1, id: sessions[1].sessionId, createdAt: 1, cwd: 'D:\\work', isSeeded: true },
  inheritedEventCount: 0,
  events: [
    { type: 'user/message', seq: 1, time: Date.now(), data: { content: [{ type: 'text', text: '[bridge:tester] reply BRIDGE-OK' }] } },
    { type: 'tool/call', seq: 2, time: Date.now(), data: {} },
    { type: 'assistant/message', seq: 3, time: Date.now(), data: { message: { role: 'assistant', content: [{ type: 'text', text: 'BRIDGE-OK' }] } } },
    { type: 'user/message', seq: 4, time: Date.now(), data: { content: [{ type: 'text', text: 'Current runtime context. This snapshot supersedes earlier ones.' }] } },
  ],
}

const ctx = {
  effect(fn) { return fn() },
  tools: { register(definition) { tools.set(definition.name, definition); return () => {} } },
  sessionController: {
    async list() { return { items: sessions } },
    async inspect() { return inspection },
    async prompt(request) {
      promptCalls.push(request)
      const text = request.content[0].text
      if (text.includes('PING')) {
        inspection.events.push({
          type: 'assistant/message', seq: 100, time: Date.now(),
          data: { message: { role: 'assistant', content: [{ type: 'text', text: 'PONG' }] } },
        })
      }
      return { accepted: true }
    },
    cancel(request) { cancelCalls.push(request); return { accepted: true } },
  },
}

plugin.apply(ctx)

const signal = new AbortController().signal
const me = { agent: { id: sessions[0].sessionId }, signal }
const peer = { agent: { id: sessions[1].sessionId }, signal }

const call = async (toolName, args, exec = me) => {
  const tool = tools.get(toolName)
  assert.ok(tool, `tool ${toolName} is registered`)
  return tool.execute(args, exec)
}

let failures = 0
const check = async (name, fn) => {
  try { await fn(); console.log(`ok   ${name}`) } catch (error) { failures += 1; console.error(`FAIL ${name}: ${error.message}`) }
}

  await check('eleven bridge tools registered', () => {
    const expected = ['bridge_register', 'bridge_sessions', 'bridge_send', 'bridge_ask', 'bridge_read',
      'bridge_cancel', 'bridge_state', 'bridge_lock', 'bridge_unlock', 'bridge_locks', 'bridge_wait']
  assert.deepEqual([...tools.keys()].sort(), expected.sort())
})

await check('register binds a name to the calling session', async () => {
  const result = await call('bridge_register', { name: 'tester', role: 'smoke' })
  assert.match(result.text, /registered tester \(smoke\) -> session-aaaa1111/)
})

await check('registry persists to disk', async () => {
  const raw = await fs.readFile(path.join(ROOT, 'registry.json'), 'utf8')
  const data = JSON.parse(raw)
  assert.equal(data.sessions[sessions[0].sessionId].name, 'tester')
})

await check('sessions lists peers, marks self and blank', async () => {
  const result = await call('bridge_sessions', {})
  assert.match(result.text, /\* tester/)
  assert.match(result.text, /session-bbbb2222/)
  assert.match(result.text, /blank\/agent\/root/)
})

await check('send resolves an id prefix and injects a real prompt', async () => {
  const result = await call('bridge_send', { target: 'bbbb', text: 'reply BRIDGE-OK' })
  assert.match(result.text, /sent to bbbb2222/)
  assert.equal(promptCalls.length, 1)
  const request = promptCalls[0]
  assert.equal(request.sessionId, sessions[1].sessionId)
  assert.equal(request.mode, 'queue')
  assert.equal(request.content[0].type, 'text')
  assert.match(request.content[0].text, /^\[bridge:tester\] reply BRIDGE-OK/)
  assert.match(request.content[0].text, /bridge_send target "session-aaaa1111/)
  assert.match(request.requestId, /^bridge-/)
})

await check('send honours steer mode', async () => {
  await call('bridge_send', { target: 'session-cccc3333', text: 'heads up', mode: 'steer' })
  const request = promptCalls.at(-1)
  assert.equal(request.mode, 'steer')
  assert.match(promptCalls.at(-1).content[0].text, /heads up/)
})

await check('send rejects an unknown name', async () => {
  const result = await call('bridge_send', { target: 'nobody', text: 'hi' })
  assert.match(result.text, /unknown target 'nobody'/)
})

await check('read returns recent messages and hides bootstrap turns', async () => {
  const result = await call('bridge_read', { target: 'bbbb2222', limit: 4 })
  assert.match(result.text, /BRIDGE-OK/)
  assert.match(result.text, /#1 \[user/)
  assert.match(result.text, /#3 \[assistant/)
  assert.match(result.text, /1 bootstrap turns hidden/)
  const raw = await call('bridge_read', { target: 'bbbb2222', limit: 4, raw: true })
  assert.match(raw.text, /Current runtime context/)
})

await check('ask injects and waits for the next reply', async () => {
  const result = await call('bridge_ask', { target: 'bbbb2222', text: 'PING', timeout_seconds: 5 })
  assert.match(result.text, /reply from bbbb2222 after \ds:/)
  assert.match(result.text, /PONG/)
  const request = promptCalls.at(-1)
  assert.match(request.content[0].text, /^\[bridge:tester\] PING/)
})

await check('lock acquires, renews and normalizes the key', async () => {
  const first = await call('bridge_lock', { resource: 'CPU-Heavy', ttl_seconds: 60, note: 'benchmark' })
  assert.match(first.text, /lock acquired: 'cpu-heavy' for 60s/)
  const second = await call('bridge_lock', { resource: 'cpu-heavy', ttl_seconds: 120 })
  assert.match(second.text, /lock renewed: 'cpu-heavy' for 120s/)
  const listed = await call('bridge_locks', {})
  assert.match(listed.text, /cpu-heavy/)
  assert.match(listed.text, /holder=tester \(you\)/)
})

await check('lock reports a conflict with the holder', async () => {
  const result = await call('bridge_lock', { resource: 'cpu-heavy' }, peer)
  assert.match(result.text, /busy: 'cpu-heavy' is held by tester/)
})

await check('unlock refuses foreign leases without force, then forces', async () => {
  const refused = await call('bridge_unlock', { resource: 'cpu-heavy' }, peer)
  assert.match(refused.text, /pass force=true/)
  const forced = await call('bridge_unlock', { resource: 'cpu-heavy', force: true }, peer)
  assert.match(forced.text, /released 'cpu-heavy' \(forced, was tester\)/)
})

await check('wait times out on a busy lease, then acquires once free', async () => {
  await call('bridge_lock', { resource: 'gpu', ttl_seconds: 30 })
  const busy = await call('bridge_wait', { resource: 'gpu', timeout_seconds: 1, ttl_seconds: 30 }, peer)
  assert.match(busy.text, /timeout after \d+s: 'gpu' is held by tester/)
  await call('bridge_unlock', { resource: 'gpu' })
  const acquired = await call('bridge_wait', { resource: 'gpu', timeout_seconds: 5, ttl_seconds: 30 }, peer)
  assert.match(acquired.text, /lock acquired after 0s: 'gpu'/)
})

await check('unlock * releases the caller only (leaves peer lease intact)', async () => {
  const mine = await call('bridge_unlock', { resource: '*' })
  assert.match(mine.text, /you hold no leases|released \d+ lease/)
  const listed = await call('bridge_locks', {})
  assert.match(listed.text, /holder=bbbb2222/) // peer's gpu lease survives
})

await check('cancel refuses self and stops a peer', async () => {
  const self = await call('bridge_cancel', { target: 'session-aaaa1111' })
  assert.match(self.text, /refusing to cancel your own conversation/)
  const other = await call('bridge_cancel', { target: 'cccc3333', reason: 'hogging cpu' })
  assert.match(other.text, /cancelled active turn of cccc3333/)
  assert.match(other.text, /hogging cpu/)
  assert.equal(cancelCalls.length, 1)
  assert.equal(cancelCalls[0].sessionId, sessions[2].sessionId)
})

await fs.rm(ROOT, { recursive: true, force: true })
if (failures > 0) {
  console.error(`\n${failures} test(s) failed`)
  process.exit(1)
}
console.log('\nall bridge tests passed')
