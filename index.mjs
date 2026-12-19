// tool-bridge.mjs — cross-session injection + compute-resource leases.
//
// The gap this closes. A DSH profile can run several conversations at once, and
// they share one Host process (one web server, one plugin tree, one filesystem).
// DSH can READ another conversation (session_search / session_event_read) and
// can create subagents inside one conversation, but nothing lets conversation A
// *write into* conversation B: no wake-up, no hand-off, no way to say "I am
// about to hammer the CPU for ten minutes, wait".
//
// This plugin exposes that missing half as ordinary tools:
//
//   bridge_sessions  list conversations (id, running/blank, cwd, registered name)
//   bridge_register  bind the calling conversation to a short human name
//   bridge_send      inject a user message into another conversation
//                    (queue = next turn boundary, steer = current turn)
//   bridge_read      read back the last user/assistant messages of a conversation
//   bridge_cancel    stop a conversation's active turn (keeps its queued inbox)
//   bridge_lock      take a named lease with a TTL (cpu, gpu, port:7860, ...)
//   bridge_unlock    release a lease (or all of your leases with '*')
//   bridge_locks     list live leases and who holds them
//   bridge_wait      block until a lease is free, then take it
//
// Injection goes through the Host's own `sessionController.prompt`, the same
// service the Web UI uses to send a message. That means it resumes a cold
// session through the normal lifecycle, appends a real `user/message` event and
// starts a turn — the target sees an ordinary message prefixed with [bridge:...].
//
// Leases live in this plugin instance, which is process-wide, so every session
// in the profile sees the same table. They are also snapshotted to disk for the
// audit trail, and expire on their own TTL: a crashed session can never hold a
// lease forever.
//
// Design notes
//  1. injects only 'tools' and 'sessionController'; no other coupling.
//  1b. delivery semantics (measured on this Host, 2026-11-17): mode=queue waits
//      until the target's current TURN ENDS (it answers without a tool call);
//      mode=steer reaches a running target at its next step in seconds and jumps
//      ahead of already-queued prompts. bridge_ask defaults to queue, so asking a
//      target that is mid-turn needs mode=steer or a very long timeout.
//  2. every handler is fail-soft: an expected failure (unknown target, busy
//     lease, missing service) comes back as a short result string, never a
//     thrown tool error.
//  3. leases are advisory. They coordinate *cooperating* agents; they do not
//     stop an uncooperative process from using the CPU.

import { promises as fs } from 'node:fs'
import { randomUUID } from 'node:crypto'
import os from 'node:os'
import path from 'node:path'

export const name = 'tool-bridge'

// 'tools' registers the tool definitions; 'sessionController' is the Host
// service that admits a prompt into an arbitrary session.
export const inject = ['tools', 'sessionController']

const ROOT = process.env.DSH_BRIDGE_ROOT || path.join(os.homedir(), '.dsh', 'bridge')
const REGISTRY_FILE = path.join(ROOT, 'registry.json')
const LOCKS_FILE = path.join(ROOT, 'locks.json')

const NAME_RE = /^[A-Za-z0-9._-]{1,32}$/
const MAX_MSG = 8000
const MIN_TTL_S = 10
const MAX_TTL_S = 7200

// ── state ────────────────────────────────────────────────────────────────────
// sessionId -> { name, role, at }
const registry = new Map()
// resourceKey -> { resource, owner, ownerName, note, at, expiresAt, ttlMs }
const leases = new Map()
let loaded = false

// ── small helpers ────────────────────────────────────────────────────────────
function pad(n, w = 2) { return String(n).padStart(w, '0') }

function fmtTime(t) {
  if (!t) return '-'
  const d = new Date(t)
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ` +
    `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}

function fmtClock(t) {
  const d = new Date(t)
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}

function shortId(id) { return String(id || '').replace(/^session-/, '').slice(0, 8) }

function labelFor(sessionId) {
  const entry = registry.get(sessionId)
  return entry && entry.name ? entry.name : shortId(sessionId)
}

function errCode(error) {
  return (error && (error.code || error.name)) || 'error'
}

function errText(error) {
  return (error && error.message) || String(error)
}

function out(text) { return { text: String(text) } }

function clampInt(value, min, max, fallback) {
  const n = Math.trunc(Number(value))
  if (!Number.isFinite(n)) return fallback
  return Math.min(max, Math.max(min, n))
}

async function ensureLoaded() {
  if (loaded) return
  loaded = true
  try {
    const raw = await fs.readFile(REGISTRY_FILE, 'utf8')
    const data = JSON.parse(raw)
    for (const [sessionId, entry] of Object.entries(data.sessions || {})) {
      if (entry && typeof entry.name === 'string') {
        registry.set(sessionId, { name: entry.name, role: entry.role || '', at: entry.at || '' })
      }
    }
  } catch { /* first run, or unreadable: an empty registry is fine */ }
  try {
    const raw = await fs.readFile(LOCKS_FILE, 'utf8')
    const data = JSON.parse(raw)
    for (const [key, lease] of Object.entries(data.locks || {})) {
      if (lease && Number.isFinite(lease.expiresAt)) leases.set(key, lease)
    }
  } catch { /* no snapshot yet */ }
  purgeLeases(false)
}

async function persistRegistry() {
  try {
    await fs.mkdir(ROOT, { recursive: true })
    const data = {
      updatedAt: new Date().toISOString(),
      note: 'tool-bridge name registry (sessionId -> display name). Written by @local/tool-bridge.',
      sessions: Object.fromEntries(registry),
    }
    await fs.writeFile(REGISTRY_FILE, JSON.stringify(data, null, 2), 'utf8')
  } catch { /* persistence is best effort; tools keep working from memory */ }
}

async function persistLocks() {
  try {
    await fs.mkdir(ROOT, { recursive: true })
    const data = {
      updatedAt: new Date().toISOString(),
      note: 'tool-bridge lease snapshot for audit. In-memory table is authoritative.',
      locks: Object.fromEntries(leases),
    }
    await fs.writeFile(LOCKS_FILE, JSON.stringify(data, null, 2), 'utf8')
  } catch { /* best effort */ }
}

// Drop expired leases. Returns true when something changed.
function purgeLeases(persist = true) {
  const t = Date.now()
  let changed = false
  for (const [key, lease] of leases) {
    if (!lease || !(lease.expiresAt > t)) {
      leases.delete(key)
      changed = true
    }
  }
  if (changed && persist) void persistLocks()
  return changed
}

async function summaries(ctx, signal) {
  const value = await ctx.sessionController.list({}, signal)
  const items = (value && value.items) || []
  return items.slice().sort((a, b) => (b.updatedAt || 0) - (a.updatedAt || 0))
}

// Resolve a user-supplied target to a session id. Accepts:
//   - a registered name,
//   - a full session id,
//   - an unambiguous id prefix (usually the 8-char short form).
async function resolveTarget(ctx, target, signal) {
  await ensureLoaded()
  const raw = String(target || '').trim()
  if (!raw) return { error: 'target is required' }

  if (registry.has(raw)) return { sessionId: raw }

  for (const [sessionId, entry] of registry) {
    if (entry.name === raw) return { sessionId }
  }

  let items = []
  try {
    items = await summaries(ctx, signal)
  } catch (error) {
    if (raw.startsWith('session-')) return { sessionId: raw }
    return { error: `session list unavailable (${errCode(error)}); pass a full session id` }
  }

  const exact = items.find((item) => item.sessionId === raw)
  if (exact) return { sessionId: raw, summary: exact }

  const prefixed = items.filter((item) =>
    String(item.sessionId).startsWith(raw) || shortId(item.sessionId).startsWith(raw))
  if (prefixed.length === 1) return { sessionId: prefixed[0].sessionId, summary: prefixed[0] }
  if (prefixed.length > 1) {
    return {
      error: `target '${raw}' is ambiguous: ` +
        prefixed.map((item) => `${labelFor(item.sessionId)}=${shortId(item.sessionId)}`).join(', '),
    }
  }

  if (raw.startsWith('session-')) return { sessionId: raw }
  return { error: `unknown target '${raw}'; call bridge_sessions for ids, or bridge_register a name first` }
}

function contentText(content) {
  if (!Array.isArray(content)) return ''
  const parts = []
  for (const block of content) {
    if (block && block.type === 'text' && typeof block.text === 'string') parts.push(block.text)
  }
  return parts.join('\n').trim()
}

function truncate(text, max) {
  const value = String(text)
  return value.length <= max ? value : `${value.slice(0, max)}…[+${value.length - max} chars]`
}

// A resumed session receives its runtime context, skill catalog and clock as
// ordinary user/message events. Those are bootstrap turns, not conversation
// content, so bridge_read/bridge_ask hide them unless the caller asks for the
// raw transcript.
const SYNTHETIC_PREFIXES = [
  'Current runtime context.',
  '<system-reminder>',
  'Time sampled while preparing',
]

function isSyntheticUserText(text) {
  if (SYNTHETIC_PREFIXES.some((prefix) => text.startsWith(prefix))) return true
  return /^Elapsed since the preceding/.test(text)
}

async function readSession(ctx, targetId, signal) {
  const controller = ctx.sessionController
  let lastError = null

  // `follow` opens with a snapshot frame that carries both the header and the most
  // recent records, so it is the cheapest path; breaking out of the loop closes the
  // stream. `page` is the cold-safe fallback, and `inspect` is the legacy internal
  // method (still present on some Host builds).
  if (typeof controller.follow === 'function') {
    try {
      const address = { kind: 'session', sessionId: targetId }
      const stream = controller.follow({ address, maxMessages: 64 }, signal)
      for await (const frame of stream) {
        if (frame && frame.type === 'snapshot') {
          return { meta: frame.header || {}, records: frame.records || [] }
        }
        break
      }
      lastError = new Error('session follow returned no snapshot frame')
    } catch (error) {
      lastError = error
    }
  }

  if (typeof controller.page === 'function') {
    try {
      const address = { kind: 'session', sessionId: targetId }
      const page = await controller.page({
        address,
        throughSeq: Number.MAX_SAFE_INTEGER,
        maxMessages: 64,
      }, signal)
      return { meta: {}, records: (page && page.records) || [] }
    } catch (error) {
      lastError = error
    }
  }

  if (typeof controller.inspect === 'function') {
    const inspection = await controller.inspect(targetId, signal)
    return {
      meta: (inspection && inspection.meta) || {},
      records: (inspection && inspection.events || []).map((event) => ({ type: 'event', event })),
    }
  }

  throw lastError || new Error('session history API unavailable (follow/page/inspect)')
}

async function collectMessages(ctx, targetId, signal) {
  const { meta, records } = await readSession(ctx, targetId, signal)
  const picked = []
  let lastSeq = 0
  for (const record of records) {
    const event = record && record.type === 'event' ? record.event : record
    if (!event) continue
    if (Number.isFinite(event.seq) && event.seq > lastSeq) lastSeq = event.seq
    let role = ''
    let content
    if (event.type === 'user/message') {
      role = 'user'
      content = event.data && event.data.content
    } else if (event.type === 'assistant/message') {
      role = 'assistant'
      content = event.data && event.data.message && event.data.message.content
    } else {
      continue
    }
    const text = contentText(content)
    if (!text) continue
    picked.push({
      role,
      seq: event.seq,
      time: event.time,
      text,
      synthetic: role === 'user' && isSyntheticUserText(text),
    })
  }
  return { meta, picked, lastSeq }
}

function bridgeMessage(selfId, body) {
  return `[bridge:${labelFor(selfId)}] ${body}\n\n` +
    `(from session ${selfId}; reply with bridge_send target "${selfId}")`
}

async function admitPrompt(ctx, targetId, mode, body, signal) {
  await ctx.sessionController.prompt({
    requestId: `bridge-${randomUUID()}`,
    sessionId: targetId,
    mode,
    content: [{ type: 'text', text: body }],
  }, signal)
}

function leaseLine(lease, selfId) {
  const mine = selfId && lease.owner === selfId
  const remaining = Math.max(0, Math.round((lease.expiresAt - Date.now()) / 1000))
  return `${lease.resource.padEnd(18)} holder=${labelFor(lease.owner)}${mine ? ' (you)' : ''} ` +
    `age=${Math.round((Date.now() - lease.at) / 1000)}s ttl_left=${remaining}s ` +
    `note=${lease.note || '-'}`
}

// A uniform output contract: every bridge tool returns { text }.
function makeTool({ toolName, description, parameters, execute, extra = {} }) {
  return {
    name: toolName,
    description,
    parameters,
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: { text: { type: 'string' } },
        required: ['text'],
      },
      render(_args, value) {
        return [{ type: 'text', text: String((value && value.text) || '') }]
      },
    },
    execute,
    ...extra,
  }
}

// ── tool factory ─────────────────────────────────────────────────────────────
function createTools(ctx) {
  return [
    makeTool({
      toolName: 'bridge_register',
      description: 'Register the calling conversation under a short name so peers can address ' +
        'it without knowing its session id. The binding persists across Host restarts. ' +
        'Registering again from the same conversation updates the role. A name taken by ' +
        'another conversation is refused unless force=true.',
      parameters: {
        type: 'object',
        properties: {
          name: { type: 'string', description: 'Display name: letters, digits, . _ - ; max 32.' },
          role: { type: 'string', description: 'Optional one-line description of what this conversation works on.' },
          force: { type: 'boolean', description: 'Reassign the name even when another conversation holds it.' },
        },
        required: ['name'],
      },
      async execute(args, exec) {
        const selfId = exec && exec.agent && exec.agent.id
        if (!selfId) return out('bridge_register: no calling conversation')
        const displayName = String(args.name || '').trim()
        if (!NAME_RE.test(displayName)) {
          return out(`bridge_register: invalid name '${displayName}' (letters, digits, . _ -; 1-32 chars)`)
        }
        await ensureLoaded()
        for (const [otherId, entry] of registry) {
          if (entry.name === displayName && otherId !== selfId && args.force !== true) {
            return out(`bridge_register: '${displayName}' is already used by ${shortId(otherId)}; ` +
              'pass force=true to take it over')
          }
        }
        registry.set(selfId, {
          name: displayName,
          role: String(args.role || '').trim(),
          at: new Date().toISOString(),
        })
        await persistRegistry()
        const role = String(args.role || '').trim()
        return out(`registered ${displayName}${role ? ` (${role})` : ''} -> ${selfId}`)
      },
    }),

    makeTool({
      toolName: 'bridge_sessions',
      description: 'List conversations in this DSH profile: session id, registered name, whether ' +
        'an agent is running, whether it is still a blank session, its working directory and ' +
        'last activity. Also shows the leases currently held. Call this before routing work.',
      parameters: {
        type: 'object',
        properties: {
          all: {
            type: 'boolean',
            description: 'Include subagent sessions and conversations idle for more than 24h. Default false.',
          },
        },
        required: [],
      },
      async execute(args, exec) {
        const selfId = exec && exec.agent && exec.agent.id
        await ensureLoaded()
        purgeLeases()
        let items = []
        try {
          items = await summaries(ctx, exec && exec.signal)
        } catch (error) {
          return out(`bridge_sessions: session list unavailable (${errCode(error)}: ${errText(error)})`)
        }
        const cutoff = Date.now() - 24 * 3600 * 1000
        const visible = args.all === true
          ? items
          : items.filter((item) => item.sessionId === selfId ||
            (item.origin !== 'subagent' && (item.blank || (item.updatedAt || 0) >= cutoff)))
        const lines = []
        lines.push(`sessions (${visible.length}${visible.length === items.length ? '' : ` of ${items.length}`}) ` +
          '— * = this conversation' +
          (args.all === true ? '' : '; pass all=true to include subagents and older sessions'))
        for (const item of visible) {
          const isSelf = item.sessionId === selfId
          const entry = registry.get(item.sessionId)
          const name = entry && entry.name ? entry.name : '-'
          const flags = [
            item.running ? 'running' : 'idle',
            item.blank ? 'blank' : 'used',
            item.agentAvailable ? 'agent' : 'cold',
            item.origin === 'subagent' ? 'subagent' : 'root',
          ].join('/')
          lines.push(
            `${isSelf ? '*' : ' '} ${name.padEnd(12)} ${item.sessionId}  ${flags.padEnd(24)} ` +
            `cwd=${item.cwd || '-'} updated=${fmtClock(item.updatedAt)}` +
            (entry && entry.role ? `  role=${truncate(entry.role, 60)}` : ''),
          )
        }
        const mine = [...leases.values()].filter((lease) => lease.owner === selfId)
        lines.push('')
        if (leases.size === 0) {
          lines.push('leases: none held')
        } else {
          lines.push(`leases (${leases.size}):`)
          for (const lease of leases.values()) lines.push(`  ${leaseLine(lease, selfId)}`)
        }
        if (mine.length > 0) lines.push(`you hold ${mine.length} lease(s)`)
        return out(lines.join('\n'))
      },
    }),

    makeTool({
      toolName: 'bridge_state',
      description: 'Read one conversation\'s live delivery state without sending anything: whether an ' +
        'agent is running, which prompts are still queued (placement queued/steering/context), and ' +
        'whether it waits on input. Use it before bridge_ask (do not wait on a busy turn) and after a ' +
        'timeout, to tell "still queued" from "lost".',
      parameters: {
        type: 'object',
        properties: {
          target: { type: 'string', description: 'Registered name or session id (full or unique prefix).' },
        },
        required: ['target'],
      },
      async execute(args, exec) {
        const resolved = await resolveTarget(ctx, args.target, exec && exec.signal)
        if (resolved.error) return out(`bridge_state: ${resolved.error}`)
        const targetId = resolved.sessionId
        let state
        try {
          state = await ctx.sessionController.state({ sessionId: targetId }, exec && exec.signal)
        } catch (error) {
          return out(`bridge_state failed (${errCode(error)}): ${errText(error)}`)
        }
        const lines = [`session ${targetId} (${labelFor(targetId)}) ` +
          `running=${state && state.running ? 'yes' : 'no'} ` +
          `active=${state && state.active ? 'yes' : 'no'} ` +
          `cursor=${state && Number.isFinite(state.cursor) ? state.cursor : '-'}`]
        const queue = state && Array.isArray(state.queue) ? state.queue : null
        if (queue === null) lines.push('queue: unavailable (host reported none)')
        else if (queue.length === 0) lines.push('queue: empty — nothing waiting')
        else {
          lines.push(`queue: ${queue.length} item(s) — ADMITTED but not yet processed`)
          for (const item of queue.slice(0, 8)) {
            const text = contentText(item && item.content)
            lines.push(`  placement=${(item && item.placement) || '?'} ` +
              truncate(text.replace(/\s+/g, ' '), 90))
          }
          if (queue.length > 8) lines.push(`  … and ${queue.length - 8} more`)
        }
        const pending = state && Array.isArray(state.pendingInput) ? state.pendingInput : []
        lines.push(`pendingInput: ${pending.length ? pending.join(', ') : 'none'}`)
        if (state && state.running && queue && queue.length) {
          lines.push('note: target is mid-turn — queue items land when it ends; ' +
            'bridge_send mode=steer reaches it now')
        }
        return out(lines.join('\n'))
      },
    }),
    
    makeTool({
      toolName: 'bridge_send',
      description: 'Inject a user message into another conversation and wake it. This is a real ' +
        'message in that conversation\'s history; the target agent reads it and acts on it, so ' +
        'only send what you want it to process. Delivery: mode=queue waits until the target\'s CURRENT ' +
        'TURN ENDS (it answers without a tool call) — a long turn can delay it for many minutes; ' +
        'mode=steer bypasses the queue and reaches a RUNNING target at its next step (measured ~2-6 s, and ' +
        'it jumps ahead of already-queued prompts). Use steer for urgent coordination, queue otherwise. ' +
        'The message is prefixed with [bridge:<you>] ' +
        'and ends with the sender session id so it can reply with bridge_send.',
      parameters: {
        type: 'object',
        properties: {
          target: { type: 'string', description: 'Registered name or session id (full or unique prefix).' },
          text: { type: 'string', description: 'Message body, max 8000 chars.' },
          mode: {
            type: 'string',
            enum: ['queue', 'steer'],
            description: 'queue = next turn boundary (default, safe); steer = current turn.',
          },
        },
        required: ['target', 'text'],
      },
      async execute(args, exec) {
        const selfId = exec && exec.agent && exec.agent.id
        const body = String(args.text || '').trim()
        if (!body) return out('bridge_send: text is required')
        if (body.length > MAX_MSG) return out(`bridge_send: text too long (${body.length} > ${MAX_MSG})`)
        const mode = args.mode === 'steer' ? 'steer' : 'queue'
        const resolved = await resolveTarget(ctx, args.target, exec && exec.signal)
        if (resolved.error) return out(`bridge_send: ${resolved.error}`)
        await ensureLoaded()
        const targetId = resolved.sessionId
        try {
          await admitPrompt(ctx, targetId, mode, bridgeMessage(selfId, body), exec && exec.signal)
        } catch (error) {
          return out(`bridge_send failed (${errCode(error)}): ${errText(error)}`)
        }
        const targetLabel = labelFor(targetId)
        const selfNote = targetId === selfId ? ' [self-injection]' : ''
        const running = resolved.summary && resolved.summary.running
        return out(`sent to ${targetLabel} (${targetId}) mode=${mode}` +
          `${running ? (mode === 'steer'
            ? ' — target is running: delivered into its current turn at its next step'
            : ' — target is running: queued until its current turn ends (mode=steer jumps the queue)')
            : ' — target is idle: it will resume and start a turn'}${selfNote}`)
      },
    }),

    makeTool({
      toolName: 'bridge_ask',
      description: 'Send a message to another conversation and wait for its next reply in the same ' +
        'call (cross-session request/response). Best for SHORT questions against an IDLE target. ' +
        'Delivery is mode=queue by default, which waits for the target\'s current turn to end, so asking a ' +
        'target that is mid-turn usually exceeds any sane timeout — pass mode=steer to reach a running ' +
        'target immediately, or check bridge_state first. ' +
        'bridge_send is fire-and-forget. The reply is the next assistant message after the message ' +
        'is admitted. On timeout the message is never lost (it stays queued) and the result includes the ' +
        'target\'s live state; read it later with bridge_read, or watch it with bridge_state.',
      parameters: {
        type: 'object',
        properties: {
          target: { type: 'string', description: 'Registered name or session id (full or unique prefix).' },
          text: { type: 'string', description: 'Question or request body, max 8000 chars.' },
          timeout_seconds: {
            type: 'integer',
            description: 'How long to wait for the reply, 1-1800 seconds. Default 120. ' +
              'Long turns need a long wait; 60 s only suits idle targets.',
          },
          mode: {
            type: 'string',
            enum: ['queue', 'steer'],
            description: 'queue = wait for the target\'s turn to end (default, polite); ' +
              'steer = deliver into its current turn now (reaches a running target in seconds).',
          },
        },
        required: ['target', 'text'],
      },
      timeoutMs: 300000,
      async execute(args, exec) {
        const selfId = exec && exec.agent && exec.agent.id
        const body = String(args.text || '').trim()
        if (!body) return out('bridge_ask: text is required')
        if (body.length > MAX_MSG) return out(`bridge_ask: text too long (${body.length} > ${MAX_MSG})`)
        const askMode = args.mode === 'steer' ? 'steer' : 'queue'
        // 60 s used to be the cap, which made every ask against a long turn time out by construction.
        const timeoutMs = clampInt(args.timeout_seconds, 1, 1800, 120) * 1000
        const resolved = await resolveTarget(ctx, args.target, exec && exec.signal)
        if (resolved.error) return out(`bridge_ask: ${resolved.error}`)
        const targetId = resolved.sessionId
        await ensureLoaded()
        let baseline = 0
        try {
          baseline = (await collectMessages(ctx, targetId, exec && exec.signal)).lastSeq
        } catch { /* a never-persisted blank session has no log yet; seq starts at 0 */ }
        try {
          await admitPrompt(ctx, targetId, askMode, bridgeMessage(selfId, body), exec && exec.signal)
        } catch (error) {
          return out(`bridge_ask failed (${errCode(error)}): ${errText(error)}`)
        }
        const startedAt = Date.now()
        const deadline = startedAt + timeoutMs
        for (;;) {
          let collected
          try {
            collected = await collectMessages(ctx, targetId, exec && exec.signal)
          } catch (error) {
            return out(`bridge_ask: message sent, but reading the reply failed ` +
              `(${errCode(error)}: ${errText(error)})`)
          }
          const reply = collected.picked.find((message) =>
            message.role === 'assistant' && message.seq > baseline)
          if (reply) {
            const elapsed = Math.round((Date.now() - startedAt) / 1000)
            return out(`reply from ${labelFor(targetId)} after ${elapsed}s:\n${truncate(reply.text, 2000)}`)
          }
          if (Date.now() >= deadline) {
              let snapshot = ''
              try {
                const state = await ctx.sessionController.state({ sessionId: targetId }, exec && exec.signal)
                const queued = Array.isArray(state && state.queue) ? state.queue.length : null
                snapshot = ` [state: ${state && state.running ? 'running' : 'idle'}` +
                  `${queued === null ? '' : `, queued=${queued}`}` +
                  `${state && Array.isArray(state.pendingInput) && state.pendingInput.length
                    ? `, pendingInput=${state.pendingInput.join('/')}` : ''}]`
              } catch { /* state is best-effort */ }
              return out(`no reply from ${labelFor(targetId)} within ${Math.round(timeoutMs / 1000)}s ` +
                `(mode=${askMode}); the message stays queued and is never lost — ` +
                `use bridge_read later, or bridge_state to watch it${snapshot}`)
          }
          if (exec && exec.signal && exec.signal.aborted) {
            return out('bridge_ask cancelled; the message was already sent')
          }
          await new Promise((resolve) => setTimeout(resolve, 1500))
        }
      },
    }),

    makeTool({
      toolName: 'bridge_read',
      description: 'Read the last user/assistant messages of a conversation (any session, cold or ' +
        'live) so you can see how a peer responded to an injected message. Returns message ' +
        'snippets with sequence numbers; long messages are truncated.',
      parameters: {
        type: 'object',
        properties: {
          target: { type: 'string', description: 'Registered name or session id.' },
          limit: { type: 'integer', description: 'How many recent messages to return, 1-30. Default 6.' },
          raw: {
            type: 'boolean',
            description: 'Include session bootstrap turns (runtime context, skill catalog). Default false.',
          },
        },
        required: ['target'],
      },
      async execute(args, exec) {
        const limit = clampInt(args.limit, 1, 30, 6)
        const raw = args.raw === true
        const resolved = await resolveTarget(ctx, args.target, exec && exec.signal)
        if (resolved.error) return out(`bridge_read: ${resolved.error}`)
        const targetId = resolved.sessionId
        let collected
        try {
          collected = await collectMessages(ctx, targetId, exec && exec.signal)
        } catch (error) {
          return out(`bridge_read failed (${errCode(error)}): ${errText(error)}`)
        }
        const { meta, picked } = collected
        const visible = raw ? picked : picked.filter((message) => !message.synthetic)
        const header = `session ${targetId} (${labelFor(targetId)}) cwd=${meta.cwd || '-'}` +
          ` parent=${meta.parentSession || '-'} messages=${visible.length}` +
          (visible.length === picked.length
            ? ''
            : ` (${picked.length - visible.length} bootstrap turns hidden; raw=true shows them)`)
        if (visible.length === 0) return out(`${header}\n(no user/assistant messages yet)`)
        const lines = [header, '']
        for (const message of visible.slice(-limit)) {
          lines.push(`#${message.seq} [${message.role} ${fmtClock(message.time)}]`)
          lines.push(truncate(message.text, 400))
          lines.push('')
        }
        return out(lines.join('\n').trimEnd())
      },
    }),

    makeTool({
      toolName: 'bridge_cancel',
      description: 'Stop the active turn of another conversation immediately. Its queued inbox is ' +
        'kept, so it can continue later. Use only when the target is stuck or is hogging a ' +
        'resource you need; it discards whatever that turn was doing.',
      parameters: {
        type: 'object',
        properties: {
          target: { type: 'string', description: 'Registered name or session id (not yourself).' },
          reason: { type: 'string', description: 'Optional reason recorded in the result.' },
        },
        required: ['target'],
      },
      async execute(args, exec) {
        const selfId = exec && exec.agent && exec.agent.id
        const resolved = await resolveTarget(ctx, args.target, exec && exec.signal)
        if (resolved.error) return out(`bridge_cancel: ${resolved.error}`)
        const targetId = resolved.sessionId
        if (targetId === selfId) return out('bridge_cancel: refusing to cancel your own conversation')
        try {
          ctx.sessionController.cancel({ sessionId: targetId })
        } catch (error) {
          return out(`bridge_cancel failed (${errCode(error)}): ${errText(error)}`)
        }
        return out(`cancelled active turn of ${labelFor(targetId)} (${targetId})` +
          (args.reason ? ` — reason: ${args.reason}` : ''))
      },
    }),

    makeTool({
      toolName: 'bridge_lock',
      description: 'Take an exclusive lease on a named resource so two conversations do not fight ' +
        'over it (cpu, gpu, memory, port:7860, D:/work/models, ...). The lease expires after ' +
        'ttl_seconds even if you forget to release it. Taking a lease you already hold renews ' +
        'it. A lease is advisory: it coordinates cooperating agents only.',
      parameters: {
        type: 'object',
        properties: {
          resource: { type: 'string', description: 'Resource key, e.g. "cpu-heavy", "gpu", "port:7860".' },
          ttl_seconds: {
            type: 'integer',
            description: `Lease lifetime, ${MIN_TTL_S}-${MAX_TTL_S} seconds. Default 300.`,
          },
          note: { type: 'string', description: 'Optional note visible to everyone: what are you running and how long.' },
        },
        required: ['resource'],
      },
      async execute(args, exec) {
        const selfId = exec && exec.agent && exec.agent.id
        const resource = String(args.resource || '').trim().toLowerCase()
        if (!resource) return out('bridge_lock: resource is required')
        if (resource.length > 64) return out('bridge_lock: resource name too long (max 64)')
        const ttlMs = clampInt(args.ttl_seconds, MIN_TTL_S, MAX_TTL_S, 300) * 1000
        const note = truncate(String(args.note || '').trim(), 300)
        await ensureLoaded()
        purgeLeases()
        const current = leases.get(resource)
        if (current && current.owner !== selfId) {
          const remaining = Math.max(0, Math.round((current.expiresAt - Date.now()) / 1000))
          return out(`busy: '${resource}' is held by ${labelFor(current.owner)} (${current.owner}) ` +
            `for another ${remaining}s; note=${current.note || '-'}. ` +
            'Use bridge_wait to queue for it, or pick another resource.')
        }
        const lease = {
          resource,
          owner: selfId,
          ownerName: labelFor(selfId),
          note,
          at: Date.now(),
          expiresAt: Date.now() + ttlMs,
          ttlMs,
        }
        leases.set(resource, lease)
        void persistLocks()
        const verb = current ? 'renewed' : 'acquired'
        return out(`lock ${verb}: '${resource}' for ${ttlMs / 1000}s ` +
          `(holder ${labelFor(selfId)}${selfId ? ` ${shortId(selfId)}` : ''}${note ? `, note=${note}` : ''})`)
      },
    }),

    makeTool({
      toolName: 'bridge_unlock',
      description: 'Release a lease you hold. Pass "*" to release every lease you hold (useful at ' +
        'the end of a task). A lease held by someone else is refused unless force=true; use ' +
        'force only for a clearly stale holder.',
      parameters: {
        type: 'object',
        properties: {
          resource: { type: 'string', description: 'Resource key, or "*" for all of yours.' },
          force: { type: 'boolean', description: 'Break a lease held by another conversation.' },
        },
        required: ['resource'],
      },
      async execute(args, exec) {
        const selfId = exec && exec.agent && exec.agent.id
        const raw = String(args.resource || '').trim()
        await ensureLoaded()
        purgeLeases()
        if (raw === '*') {
          let released = 0
          for (const [key, lease] of leases) {
            if (lease.owner === selfId) { leases.delete(key); released += 1 }
          }
          if (released > 0) void persistLocks()
          return out(released === 0 ? 'bridge_unlock: you hold no leases' : `released ${released} lease(s)`)
        }
        const resource = raw.toLowerCase()
        if (!resource) return out('bridge_unlock: resource is required')
        const current = leases.get(resource)
        if (!current) return out(`bridge_unlock: '${resource}' is not leased`)
        if (current.owner !== selfId && args.force !== true) {
          return out(`bridge_unlock: '${resource}' is held by ${labelFor(current.owner)}; ` +
            'pass force=true to break it')
        }
        leases.delete(resource)
        void persistLocks()
        return out(`released '${resource}'` +
          (current.owner !== selfId ? ` (forced, was ${labelFor(current.owner)})` : '') +
          (current.note ? ` — note was: ${current.note}` : ''))
      },
    }),

    makeTool({
      toolName: 'bridge_locks',
      description: 'List every lease currently held, with holder, age, remaining TTL and note. ' +
        'Expired leases are dropped automatically.',
      parameters: { type: 'object', properties: {}, required: [] },
      async execute(_args, exec) {
        const selfId = exec && exec.agent && exec.agent.id
        await ensureLoaded()
        const changed = purgeLeases(false)
        if (changed) void persistLocks()
        if (leases.size === 0) return out('no active leases')
        const lines = [`leases (${leases.size}):`]
        for (const lease of leases.values()) lines.push(`  ${leaseLine(lease, selfId)}`)
        return out(lines.join('\n'))
      },
    }),

    makeTool({
      toolName: 'bridge_wait',
      description: 'Wait until a named lease is free, then take it. Bounded by timeout_seconds. ' +
        'Returns as soon as the lease is acquired; on timeout it reports the current holder. ' +
        'Use this instead of polling bridge_locks in a loop.',
      parameters: {
        type: 'object',
        properties: {
          resource: { type: 'string', description: 'Resource key to wait for.' },
          timeout_seconds: {
            type: 'integer',
            description: 'How long to wait, 1-120 seconds. Default 30.',
          },
          ttl_seconds: {
            type: 'integer',
            description: `Lease lifetime once acquired, ${MIN_TTL_S}-${MAX_TTL_S}s. Default 300.`,
          },
          note: { type: 'string', description: 'Optional note stored on the lease.' },
        },
        required: ['resource'],
      },
      timeoutMs: 180000,
      async execute(args, exec) {
        const selfId = exec && exec.agent && exec.agent.id
        const resource = String(args.resource || '').trim().toLowerCase()
        if (!resource) return out('bridge_wait: resource is required')
        const timeoutMs = clampInt(args.timeout_seconds, 1, 120, 30) * 1000
        const ttlMs = clampInt(args.ttl_seconds, MIN_TTL_S, MAX_TTL_S, 300) * 1000
        const note = truncate(String(args.note || '').trim(), 300)
        await ensureLoaded()
        const deadline = Date.now() + timeoutMs
        let waited = 0
        for (;;) {
          purgeLeases()
          const current = leases.get(resource)
          if (!current || current.owner === selfId) {
            const lease = {
              resource,
              owner: selfId,
              ownerName: labelFor(selfId),
              note,
              at: Date.now(),
              expiresAt: Date.now() + ttlMs,
              ttlMs,
            }
            leases.set(resource, lease)
            void persistLocks()
            return out(`lock acquired after ${Math.round(waited / 1000)}s: '${resource}' for ` +
              `${ttlMs / 1000}s${note ? `, note=${note}` : ''}`)
          }
          if (Date.now() >= deadline) {
            const remaining = Math.max(0, Math.round((current.expiresAt - Date.now()) / 1000))
            return out(`timeout after ${Math.round(waited / 1000)}s: '${resource}' is held by ` +
              `${labelFor(current.owner)} for another ${remaining}s` +
              `${current.note ? ` (note=${current.note})` : ''}`)
          }
          if (exec && exec.signal && exec.signal.aborted) {
            return out(`bridge_wait cancelled after ${Math.round(waited / 1000)}s; '${resource}' not acquired`)
          }
          await new Promise((resolve) => setTimeout(resolve, 750))
          waited = timeoutMs - Math.max(0, deadline - Date.now())
        }
      },
    }),
  ]
}

export function apply(ctx) {
  const tools = createTools(ctx)
  for (const tool of tools) {
    ctx.effect(() => ctx.tools.register(tool))
  }
}

export default { name, inject, apply }
