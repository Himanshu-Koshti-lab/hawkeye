import { useEffect, useMemo, useRef, useState, type MutableRefObject } from 'react'
import { api, type Cluster, type FlowLink, type GroupLag, type Overview, type TopicDetail, type TopicProducer } from '../api'
import { count } from '../format'
import { readQuery, usePoll, writeQuery } from '../hooks'
import FlowGenerator from './FlowGenerator'
import { Confirm, type Notify } from './ui'

/*
 * Live flow: one topic drawn as producers → brokers (each partition's leader and followers) → consumer groups and
 * their members, with dots moving along the links as records are written, replicated and read.
 *
 * The motion is driven by real numbers, not a canned animation: every second Hawkeye reads the partitions' latest
 * offsets, the groups' committed offsets and the producers' record counts, and turns each change
 * into dots (one dot per record, up to a few per partition per second). Producers: the brokers know every idempotent
 * or transactional producer (the client default) by producer id with its record count per partition, so each is its
 * own node, named by its transactional id or a record header when it has one. Writes nobody claims (non-idempotent
 * clients) are drawn as coming from "other producers".
 * Each broker has a clean button that deletes the records of the partitions it leads.
 *
 * Chain: when an app reads the topic in a group and writes another topic under the same name (EDS reads card-swipes
 * as group "eds" and writes card-swipes-approved with the header ers-producer: eds), the server reports that link
 * (GET …/downstream) and the next topic is drawn to the right as a stage of its own. The group becomes a processor:
 * records read go into its gear, and its writes leave from there for the next topic's leaders. Up to MAX_STAGES topics.
 */

const POLL_MS = 1000
/** Consumer rates (from committed offsets) average over this long. */
const RATE_WINDOW_MS = 10_000
/** Offset growth no producer has claimed after this long was written by someone else. */
const CLAIM_MS = 2500
/** Topics drawn at most: the chosen one and the ones its records go on to. */
const MAX_STAGES = 3
/** How far right each next stage is drawn. */
const DX = 930
const PROD_X = 24
const PROD_W = 210
const BROKER_X = 400
const BROKER_W = 330
const CONS_X = 866
const CONS_W = 290
/** The strip on the right of a processor box that holds its gear. */
const PROC_W = 46
/** The line under a processor's members: in → out. */
const PROC_FOOT = 24
const ROW = 26
const HEAD = 34
const GAP = 16
const TOP = 16
const MAX_DOTS_PER_LINK = 10
const MAX_DOTS = 900
const MIN_ZOOM = 0.3
const MAX_ZOOM = 4

interface View {
  k: number
  x: number
  y: number
}

type Kind = 'produce' | 'replicate' | 'consume' | 'process'
interface Pt {
  x: number
  y: number
}

interface BrokerBox {
  id: number
  y: number
  h: number
  controller: boolean
  rows: { partition: number; leader: boolean; inSync: boolean; y: number }[]
}
interface GroupBox {
  groupId: string
  state: string
  lag: number
  y: number
  h: number
  members: { id: string; partitions: number[]; y: number }[]
  /** the next stage's topic, when this group's app writes it: a processor */
  feeds?: string
  /** a processor's gear, centred on its members */
  gearY: number
}
interface ProducerNode {
  /** `pid:<producer id>` for a producer the brokers know, or 'ext' for writes nobody claims */
  id: string
  x: number
  y: number
  w: number
  h: number
  app?: TopicProducer
  /** the previous stage's group this producer is (drawn as that group's box, not a node of its own) */
  via?: string
}
interface Stage {
  index: number
  topic: string
  /** offset of this stage's columns */
  x: number
  producers: ProducerNode[]
  brokers: BrokerBox[]
  groups: GroupBox[]
  /** partition → leader broker id (null when offline) */
  leader: Map<number, number | null>
  /** partition → its row on every broker that holds a replica */
  rows: Map<number, { broker: number; y: number; leader: boolean; inSync: boolean }[]>
  /** `${group}|${partition}` → the member reading it, when the group says */
  owner: Map<string, string>
}
interface Layout {
  width: number
  height: number
  stages: Stage[]
}
interface StageInput {
  topic: string
  detail: TopicDetail
  groups: GroupLag[]
  apps: TopicProducer[]
  showExt: boolean
}

const PROD_H = 64

function buildLayout(inputs: StageInput[], brokerIds: number[], controllerId: number | null, links: FlowLink[]): Layout {
  const stages: Stage[] = []
  /** per stage: where its consumer column ends (the next stage's other producers stack under the groups) */
  const colBottom: number[] = []
  let height = 0
  inputs.forEach((inp, s) => {
    const { detail } = inp
    const x = s * DX
    const next = inputs[s + 1]?.topic
    const leader = new Map<number, number | null>()
    const rows = new Map<number, { broker: number; y: number; leader: boolean; inSync: boolean }[]>()
    const ids = [...new Set([...brokerIds, ...detail.partitions.flatMap((p) => p.replicas)])].sort((a, b) => a - b)

    let y = TOP
    const brokers: BrokerBox[] = ids.map((id) => {
      const hosted = detail.partitions.filter((p) => p.replicas.includes(id))
      const box: BrokerBox = { id, y, h: 0, controller: id === controllerId, rows: [] }
      let ry = y + HEAD + ROW / 2
      for (const p of hosted) {
        const row = { partition: p.partition, leader: p.leader === id, inSync: p.isr.includes(id), y: ry }
        box.rows.push(row)
        rows.set(p.partition, [...(rows.get(p.partition) ?? []), { broker: id, y: ry, leader: row.leader, inSync: row.inSync }])
        ry += ROW
      }
      box.h = HEAD + Math.max(1, hosted.length) * ROW + 8
      y += box.h + GAP
      return box
    })
    for (const p of detail.partitions) leader.set(p.partition, p.leader)
    height = Math.max(height, y - GAP)

    // Consumer side: each group with the members the group reports; a group whose app writes the next topic is a
    // processor, with a gear and a line for its in → out rates.
    const owner = new Map<string, string>()
    let gy = TOP
    const groups: GroupBox[] = inp.groups.map((g) => {
      const members = new Map<string, Set<number>>()
      for (const p of g.partitions) {
        if (!p.member) continue
        owner.set(`${g.groupId}|${p.partition}`, p.member)
        members.set(p.member, (members.get(p.member) ?? new Set()).add(p.partition))
      }
      const list = [...members.entries()].sort(([a], [b]) => a.localeCompare(b))
      const feeds = next && links.some((l) => l.from === inp.topic && l.to === next && l.group === g.groupId) ? next : undefined
      const box: GroupBox = { groupId: g.groupId, state: g.state, lag: g.lag, y: gy, h: 0, members: [], feeds, gearY: 0 }
      let my = gy + HEAD + ROW / 2
      for (const [id, parts] of list) {
        box.members.push({ id, partitions: [...parts].sort((a, b) => a - b), y: my })
        my += ROW
      }
      const body = Math.max(1, list.length) * ROW
      box.gearY = gy + HEAD + body / 2
      box.h = HEAD + body + 8 + (feeds ? PROC_FOOT : 0)
      gy += box.h + GAP
      return box
    })
    colBottom[s] = inp.groups.length ? gy - GAP : TOP + PROD_H + 6

    // Producers. On the first topic: each one the brokers know, then the writes nobody claims (only while there are
    // some, or when there is nothing else). On a later topic: a producer that is the previous stage's processor is
    // that group's box; the others stack under the previous stage's groups.
    const producers: ProducerNode[] = []
    if (s === 0) {
      for (const a of inp.apps) producers.push({ id: `pid:${a.producerId}`, app: a, x: PROD_X, y: 0, w: PROD_W, h: PROD_H })
      if (inp.showExt || inp.apps.length === 0) producers.push({ id: 'ext', x: PROD_X, y: 0, w: PROD_W, h: PROD_H })
    } else {
      const prev = stages[s - 1]
      const px = prev.x + CONS_X
      const place = (n: Omit<ProducerNode, 'x' | 'y' | 'w' | 'h'>) => {
        const top = colBottom[s - 1] + GAP
        producers.push({ ...n, x: px, y: top, w: CONS_W, h: PROD_H })
        colBottom[s - 1] = top + PROD_H
      }
      for (const a of inp.apps) {
        const link = links.find((l) => l.from === prev.topic && l.to === inp.topic && l.producerName === a.name)
        const box = link && prev.groups.find((g) => g.groupId === link.group)
        if (box) producers.push({ id: `pid:${a.producerId}`, app: a, via: box.groupId, x: px, y: box.gearY - PROD_H / 2, w: CONS_W, h: PROD_H })
        else place({ id: `pid:${a.producerId}`, app: a })
      }
      if (inp.showExt) place({ id: 'ext' })
    }
    stages.push({ index: s, topic: inp.topic, x, producers, brokers, groups, leader, rows, owner })
  })
  for (const b of colBottom) height = Math.max(height, b)

  // The first topic's producers, centred.
  const first = stages[0]?.producers ?? []
  const stack = first.length * PROD_H + Math.max(0, first.length - 1) * GAP
  height = Math.max(height, TOP + stack) + TOP
  let py = Math.max(TOP + 4, (height - stack) / 2)
  for (const p of first) {
    p.y = py
    py += PROD_H + GAP
  }
  return { width: CONS_X + CONS_W + 24 + Math.max(0, stages.length - 1) * DX, height, stages }
}

/** Where a dot leaves or lands, by node key: kind, stage, then the node's own ids. */
function anchor(l: Layout, key: string, side: 'in' | 'out'): Pt | null {
  const [kind, si, a, b] = key.split('\u0000')
  const st = l.stages[Number(si)]
  if (!st) return null
  if (kind === 'prod') {
    const p = st.producers.find((x) => x.id === a)
    return p ? { x: p.x + p.w, y: p.y + p.h / 2 } : null
  }
  if (kind === 'part') {
    const r = st.rows.get(Number(a))?.find((x) => x.broker === Number(b))
    if (!r) return null
    return { x: st.x + (side === 'in' ? BROKER_X : BROKER_X + BROKER_W), y: r.y }
  }
  const g = st.groups.find((x) => x.groupId === a)
  if (!g) return null
  if (kind === 'mem') {
    const m = g.members.find((x) => x.id === b)
    // into a member from the left; out of it (to the gear) from its row's right end
    if (side === 'out') return { x: st.x + CONS_X + CONS_W - PROC_W - 8, y: m ? m.y : g.gearY }
    return { x: st.x + CONS_X, y: m ? m.y : g.y + HEAD / 2 }
  }
  if (kind === 'gear') return { x: st.x + CONS_X + CONS_W - PROC_W / 2, y: g.gearY }
  return null
}

const K = (...parts: (string | number)[]) => parts.join('\u0000')

/** A cubic from a to b: horizontal for links between columns, a loop out to the right between two brokers. */
function curve(a: Pt, b: Pt, kind: Kind) {
  if (kind === 'replicate') {
    const bulge = 46 + Math.min(60, Math.abs(b.y - a.y) * 0.08)
    return { c1: { x: a.x + bulge, y: a.y }, c2: { x: b.x + bulge, y: b.y } }
  }
  const dx = (b.x - a.x) * 0.5
  return { c1: { x: a.x + dx, y: a.y }, c2: { x: b.x - dx, y: b.y } }
}

function pathD(a: Pt, b: Pt, kind: Kind) {
  const { c1, c2 } = curve(a, b, kind)
  return `M${a.x},${a.y} C${c1.x},${c1.y} ${c2.x},${c2.y} ${b.x},${b.y}`
}

interface Dot {
  a: Pt
  c1: Pt
  c2: Pt
  b: Pt
  start: number
  dur: number
  kind: Kind
  hit: string
  el: SVGCircleElement | null
  then?: () => void
}

const DURATION: Record<Kind, number> = { produce: 1150, consume: 1150, replicate: 650, process: 600 }

/**
 * Moves the dots. Kept out of React: up to a few hundred circles are positioned every frame by setting attributes,
 * from a small pool of elements.
 */
class Engine {
  dots: Dot[] = []
  pool: SVGCircleElement[] = []
  raf = 0
  layer: SVGGElement | null = null
  svg: SVGSVGElement | null = null
  running = false

  start() {
    if (this.running) return
    this.running = true
    const frame = (t: number) => {
      this.step(t)
      this.raf = requestAnimationFrame(frame)
    }
    this.raf = requestAnimationFrame(frame)
  }

  stop() {
    this.running = false
    cancelAnimationFrame(this.raf)
    // The layer may be thrown away (another topic): drop the circles rather than reuse detached ones.
    for (const d of this.dots) d.el?.remove()
    for (const el of this.pool) el.remove()
    this.dots = []
    this.pool = []
  }

  emit(a: Pt, b: Pt, kind: Kind, n: number, spreadMs: number, hit: string, then?: () => void) {
    if (!this.running || document.hidden) return
    const now = performance.now()
    const { c1, c2 } = curve(a, b, kind)
    const dur = DURATION[kind]
    for (let i = 0; i < n && this.dots.length < MAX_DOTS; i++) {
      const jitter = (Math.random() - 0.5) * 6
      this.dots.push({
        a: { x: a.x, y: a.y + jitter },
        c1: { x: c1.x, y: c1.y + jitter },
        c2: { x: c2.x, y: c2.y + jitter },
        b,
        start: now + (spreadMs * (i + Math.random() * 0.6)) / Math.max(1, n),
        dur: dur * (0.9 + Math.random() * 0.2),
        kind,
        hit,
        el: null,
        then,
      })
    }
  }

  private take(kind: Kind) {
    let el = this.pool.pop()
    if (!el) {
      el = document.createElementNS('http://www.w3.org/2000/svg', 'circle')
      this.layer?.appendChild(el)
    }
    el.setAttribute('class', `flow-dot ${kind}`)
    el.setAttribute('r', kind === 'replicate' || kind === 'process' ? '2.4' : '3.4')
    el.style.display = ''
    return el
  }

  private release(d: Dot) {
    if (d.el) {
      d.el.style.display = 'none'
      this.pool.push(d.el)
      d.el = null
    }
  }

  private flash(key: string) {
    const el = this.svg?.querySelector(`[data-hit="${CSS.escape(key)}"]`)
    if (!el) return
    el.classList.remove('hit')
    void el.getBoundingClientRect()
    el.classList.add('hit')
  }

  private step(t: number) {
    const keep: Dot[] = []
    for (const d of this.dots) {
      if (t < d.start) {
        keep.push(d)
        continue
      }
      const u = (t - d.start) / d.dur
      if (u >= 1) {
        this.release(d)
        this.flash(d.hit)
        d.then?.()
        continue
      }
      if (!d.el) d.el = this.take(d.kind)
      const e = u < 0.5 ? 2 * u * u : 1 - (-2 * u + 2) ** 2 / 2
      const m = 1 - e
      const x = m * m * m * d.a.x + 3 * m * m * e * d.c1.x + 3 * m * e * e * d.c2.x + e * e * e * d.b.x
      const y = m * m * m * d.a.y + 3 * m * m * e * d.c1.y + 3 * m * e * e * d.c2.y + e * e * e * d.b.y
      d.el.setAttribute('cx', x.toFixed(1))
      d.el.setAttribute('cy', y.toFixed(1))
      d.el.style.opacity = String(Math.min(1, u * 6, (1 - u) * 6))
      keep.push(d)
    }
    this.dots = keep
  }
}

interface Rates {
  /** msg/s written that no producer claims */
  ext: number
  /** msg/s written by each application producer, by producer id */
  app: Map<number, number>
  partition: Map<number, number>
  /** msg/s read, by `${group}|${member or ''}` */
  member: Map<string, number>
  /** links that carried something in the last few seconds */
  live: Set<string>
  consumed: number
}

const emptyRates = (): Rates => ({ ext: 0, app: new Map(), partition: new Map(), member: new Map(), live: new Set(), consumed: 0 })
const reducedMotion = () => window.matchMedia?.('(prefers-reduced-motion: reduce)').matches ?? false
const fmtRate = (r: number) => (r === 0 ? '0' : r < 10 ? r.toFixed(1) : Math.round(r).toLocaleString('en-US'))
const short = (id: string, n = 21) => (id.length > n ? `${id.slice(0, n - 1)}…` : id)
const groupRate = (rates: Rates, group: string) => [...rates.member.entries()].filter(([k]) => k.startsWith(`${group}|`)).reduce((n, [, v]) => n + v, 0)

/**
 * One topic of the flow (stage s): its polls, and the rates and dots worked out from what changed since the last
 * poll. Called once per possible stage, with an empty topic for the stages not drawn.
 */
function useStageFlow(
  clusterId: string,
  topic: string,
  s: number,
  layoutRef: MutableRefObject<Layout | null>,
  engine: MutableRefObject<Engine>,
  liveUntil: MutableRefObject<Map<string, number>>,
) {
  const detail = usePoll(() => (topic ? api.topic(clusterId, topic) : Promise.resolve(null)), [clusterId, topic], POLL_MS)
  // Groups cost the most to read (list, describe, committed offsets) and commit every few seconds anyway.
  const groups = usePoll(() => (topic ? api.topicConsumers(clusterId, topic) : Promise.resolve([])), [clusterId, topic], 2 * POLL_MS)
  // Application producers, as the partition leaders know them (by producer id).
  const appState = usePoll(() => (topic ? api.topicProducers(clusterId, topic) : Promise.resolve([])), [clusterId, topic], POLL_MS)
  const apps = useMemo(() => [...(appState.data ?? [])].sort((a, b) => a.producerId - b.producerId), [appState.data])
  const appKey = apps.map((a) => `${a.producerId}:${a.name ?? ''}`).join(',')
  const groupList = useMemo(() => [...(groups.data ?? [])].sort((a, b) => a.groupId.localeCompare(b.groupId)), [groups.data])
  // The "other producers" node shows while unclaimed writes were seen in the last 30 s.
  const extSeenAt = useRef(0)
  const [showExt, setShowExt] = useState(false)

  const [rates, setRates] = useState<Rates>(emptyRates)
  // Matching offset growth with what producers reported, per partition. The two come from separate requests, so
  // either side can be seen first: `credit` is reported-but-not-yet-seen, `unclaimed` is seen-but-not-yet-reported.
  // Unclaimed growth still unclaimed after CLAIM_MS was written by someone else.
  const credit = useRef(new Map<number, { n: number; at: number }>())
  const unclaimed = useRef(new Map<number, { n: number; at: number }[]>())
  const prevLatest = useRef<{ at: number; topic: string; latest: Map<number, number> } | null>(null)
  const prevCommitted = useRef<{ at: number; topic: string; committed: Map<string, number> } | null>(null)
  /** Committed offsets of the last RATE_WINDOW_MS, oldest first: apps commit in bursts, so rates average over it. */
  const committedHistory = useRef<{ at: number; topic: string; committed: Map<string, number> }[]>([])
  const consumeRate = useRef(new Map<string, number>())
  const prevApps = useRef<{ topic: string; sent: Map<string, number> } | null>(null)
  /** Each application producer's record total over the last RATE_WINDOW_MS, for a steady rate. */
  const appHistory = useRef<{ at: number; topic: string; total: Map<number, number> }[]>([])
  const appRate = useRef(new Map<number, number>())
  const shownAt = useRef(0)
  useEffect(() => {
    shownAt.current = performance.now()
    credit.current.clear()
    unclaimed.current.clear()
    consumeRate.current.clear()
    appRate.current.clear()
    extSeenAt.current = 0
    setShowExt(false)
    setRates(emptyRates())
  }, [topic])

  /** Offset growth a producer reported: claim what was already seen unclaimed, keep the rest as credit. */
  const claim = (partition: number, n: number, now: number) => {
    let left = n
    for (const u of unclaimed.current.get(partition) ?? []) {
      const take = Math.min(left, u.n)
      u.n -= take
      left -= take
    }
    if (left > 0) {
      const c = credit.current.get(partition)
      credit.current.set(partition, { n: (c?.n ?? 0) + left, at: now })
    }
  }

  const markLive = (key: string) => liveUntil.current.set(key, performance.now() + 3000)
  /** This stage of the current layout, when it is still about this topic. */
  const stage = () => {
    const st = layoutRef.current?.stages[s]
    return st && st.topic === topic ? layoutRef.current : null
  }

  /** n records from a producer node into a partition leader; some are copied on to the in-sync followers. */
  const writeDots = (l: Layout, producer: string, partition: number, n: number) => {
    const lead = l.stages[s].leader.get(partition)
    if (lead == null || n <= 0) return
    const from = anchor(l, K('prod', s, producer), 'out')
    const to = anchor(l, K('part', s, partition, lead), 'in')
    if (!from || !to) return
    const followers = (l.stages[s].rows.get(partition) ?? []).filter((r) => !r.leader && r.inSync)
    markLive(K('produce', s, producer, partition))
    for (const f of followers) markLive(K('replicate', s, partition, f.broker))
    const replicate = () => {
      const ll = stage()
      if (!ll) return
      const out = anchor(ll, K('part', s, partition, lead), 'out')
      for (const f of followers) {
        const fto = anchor(ll, K('part', s, partition, f.broker), 'out')
        if (out && fto) engine.current.emit(out, fto, 'replicate', 1, 0, K('part', s, partition, f.broker))
      }
    }
    // Every third dot that lands is copied on to the followers, so replication shows without doubling the noise.
    let landed = 0
    engine.current.emit(from, to, 'produce', Math.min(n, MAX_DOTS_PER_LINK), POLL_MS, K('part', s, partition, lead), () => {
      if (landed++ % 3 === 0) replicate()
    })
  }

  // Writes: latest offsets per partition.
  useEffect(() => {
    const d = detail.data
    const l = stage()
    if (!d || !l || d.name !== topic) return
    const now = performance.now()
    const latest = new Map(d.partitions.map((p) => [p.partition, p.latest]))
    const prev = prevLatest.current
    prevLatest.current = { at: now, topic, latest }
    if (!prev || prev.topic !== topic) return
    const dt = Math.max(0.25, (now - prev.at) / 1000)

    const partition = new Map<number, number>()
    for (const p of d.partitions) {
      const delta = p.latest - (prev.latest.get(p.partition) ?? p.latest)
      partition.set(p.partition, Math.max(0, delta) / dt)
      if (delta <= 0) continue
      const c = credit.current.get(p.partition)
      const matched = Math.min(delta, c?.n ?? 0)
      if (c) c.n -= matched
      if (delta > matched) unclaimed.current.set(p.partition, [...(unclaimed.current.get(p.partition) ?? []), { n: delta - matched, at: now }])
    }
    // Whatever stayed unclaimed long enough came from other producers.
    let ext = 0
    for (const [part, list] of unclaimed.current) {
      const keep = list.filter((u) => now - u.at < CLAIM_MS && u.n > 0)
      for (const u of list) {
        if (now - u.at < CLAIM_MS || u.n <= 0) continue
        ext += u.n
        writeDots(l, 'ext', part, u.n)
      }
      unclaimed.current.set(part, keep)
    }
    for (const [part, c] of credit.current) if (now - c.at > 3000) credit.current.delete(part)

    const live = new Set<string>()
    for (const [k, until] of liveUntil.current) if (until > now) live.add(k)
    // The first seconds on a topic, before the producers' counts have a previous poll, everything looks unclaimed.
    if (ext > 0 && now - shownAt.current > 5000) extSeenAt.current = now
    setShowExt(extSeenAt.current > 0 && now - extSeenAt.current < 30_000)
    setRates((r) => ({
      ...r,
      ext: ext / dt,
      partition,
      live,
      member: new Map(consumeRate.current),
      consumed: [...consumeRate.current.values()].reduce((a, b) => a + b, 0),
      app: new Map(appRate.current),
    }))
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [detail.data, topic])

  // Writes by application producers: the record count per partition the leaders keep for each producer id.
  useEffect(() => {
    const l = stage()
    const now = performance.now()
    const sent = new Map<string, number>()
    const total = new Map<number, number>()
    for (const a of apps)
      for (const p of a.partitions) {
        sent.set(K(a.producerId, a.epoch, p.partition), p.records)
        total.set(a.producerId, (total.get(a.producerId) ?? 0) + p.records)
      }
    const prev = prevApps.current
    prevApps.current = { topic, sent }
    const hist = appHistory.current.filter((h) => h.topic === topic && now - h.at <= RATE_WINDOW_MS)
    hist.push({ at: now, topic, total })
    appHistory.current = hist
    const span = Math.max(0.25, (now - hist[0].at) / 1000)
    appRate.current = new Map([...total].map(([id, t]) => [id, Math.max(0, t - (hist[0].total.get(id) ?? t)) / span]))
    if (!prev || prev.topic !== topic || !l) return
    for (const [k, v] of sent) {
      const [id, , part] = k.split('\u0000')
      // A producer seen for the first time wrote before this page looked: only growth from now on counts.
      if (!prev.sent.has(k)) continue
      const before = prev.sent.get(k) ?? 0
      const delta = v >= before ? v - before : v
      if (delta <= 0) continue
      writeDots(l, `pid:${id}`, Number(part), delta)
      claim(Number(part), delta, now)
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [appState.data, topic])

  // Reads: drawn from the groups' committed offsets, which move when they commit. A processor's records then go on
  // into its gear.
  const readDots = (group: string, member: string | null, partition: number, n: number) => {
    const l = stage()
    if (!l || n <= 0) return
    const lead = l.stages[s].leader.get(partition)
    if (lead == null) return
    const from = anchor(l, K('part', s, partition, lead), 'out')
    const to = anchor(l, K('mem', s, group, member ?? ''), 'in')
    if (!from || !to) return
    markLive(K('consume', s, group, member ?? '', partition))
    const processor = !!l.stages[s].groups.find((g) => g.groupId === group)?.feeds
    if (processor) markLive(K('process', s, group, member ?? ''))
    const toGear = () => {
      const ll = stage()
      if (!ll) return
      const out = anchor(ll, K('mem', s, group, member ?? ''), 'out')
      const gear = anchor(ll, K('gear', s, group), 'in')
      if (out && gear) engine.current.emit(out, gear, 'process', 1, 0, K('gear', s, group))
    }
    engine.current.emit(from, to, 'consume', Math.min(n, MAX_DOTS_PER_LINK), POLL_MS, member ? K('mem', s, group, member) : K('grp', s, group), processor ? toGear : undefined)
  }

  useEffect(() => {
    const g = groups.data
    if (!g) return
    const now = performance.now()
    const committed = new Map<string, number>()
    for (const grp of g) for (const p of grp.partitions) committed.set(K(grp.groupId, p.partition), p.committed)
    const prev = prevCommitted.current
    prevCommitted.current = { at: now, topic, committed }
    if (!prev || prev.topic !== topic) return
    // Rates from the oldest sample still in the window, so a group that commits every few seconds reads steadily.
    const hist = committedHistory.current.filter((h) => h.topic === topic && now - h.at <= RATE_WINDOW_MS)
    hist.push({ at: now, topic, committed })
    committedHistory.current = hist
    const base = hist[0]
    const span = Math.max(0.25, (now - base.at) / 1000)
    for (const grp of g) {
      for (const k of [...consumeRate.current.keys()]) if (k.startsWith(`${grp.groupId}|`)) consumeRate.current.delete(k)
      for (const p of grp.partitions) {
        const k = K(grp.groupId, p.partition)
        const delta = p.committed - (prev.committed.get(k) ?? p.committed)
        if (delta > 0) readDots(grp.groupId, p.member, p.partition, delta)
        // Per member (the partition's owner), the key the member rows read; the group's rate is their sum.
        const moved = Math.max(0, p.committed - (base.committed.get(k) ?? p.committed))
        const rk = `${grp.groupId}|${p.member ?? ''}`
        consumeRate.current.set(rk, (consumeRate.current.get(rk) ?? 0) + moved / span)
      }
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [groups.data, topic])

  const refresh = () => {
    detail.refresh()
    groups.refresh()
  }
  return { topic, detail, groups, apps, appKey, groupList, rates, showExt, refresh }
}

type StageFlow = ReturnType<typeof useStageFlow>

export default function FlowView({ cluster, overview, notify }: { cluster: Cluster; overview: Overview | null; notify: Notify }) {
  const topics = usePoll(() => api.topics(cluster.id, false), [cluster.id], 15000)
  const [topic, setTopic] = useState(() => readQuery('tp'))
  const [chainOn, setChainOn] = useState(() => readQuery('chain') !== 'off')
  const list = topics.data ?? []
  const chosen = list.find((t) => t.name === topic) ?? list[0] ?? null
  const name = chosen?.name ?? ''

  useEffect(() => {
    writeQuery({ tp: name, chain: chainOn ? '' : 'off' })
  }, [name, chainOn])

  // The topics this one's records go on to, through apps that read it and write another (every 10 s).
  const chain = usePoll(() => (name && chainOn ? api.downstream(cluster.id, name) : Promise.resolve([])), [cluster.id, name, chainOn], 10_000)
  const linksKey = JSON.stringify((chain.data ?? []).map((l) => [l.from, l.group, l.to, l.producerName]))
  // eslint-disable-next-line react-hooks/exhaustive-deps
  const links = useMemo(() => chain.data ?? [], [linksKey])
  /** The chosen topic, then one topic it feeds, then one that feeds, and so on. */
  const stageTopics = useMemo(() => {
    const out = name ? [name] : []
    while (out.length && out.length < MAX_STAGES) {
      const cur = out[out.length - 1]
      const next = links.find((l) => l.from === cur && !out.includes(l.to))
      if (!next) break
      out.push(next.to)
    }
    return out
  }, [links, name])
  const chainKey = stageTopics.join('>')
  /** Topics fed from the drawn ones that are not drawn (a topic feeding two): offered as a hint. */
  const notDrawn = [...new Set(links.filter((l) => stageTopics.includes(l.from) && !stageTopics.includes(l.to)).map((l) => l.to))]

  const engine = useRef(new Engine())
  const layoutRef = useRef<Layout | null>(null)
  const liveUntil = useRef(new Map<string, number>())
  const f0 = useStageFlow(cluster.id, stageTopics[0] ?? '', 0, layoutRef, engine, liveUntil)
  const f1 = useStageFlow(cluster.id, stageTopics[1] ?? '', 1, layoutRef, engine, liveUntil)
  const f2 = useStageFlow(cluster.id, stageTopics[2] ?? '', 2, layoutRef, engine, liveUntil)
  const flows: StageFlow[] = [f0, f1, f2].slice(0, MAX_STAGES)

  const brokerIds = useMemo(() => overview?.brokers.map((b) => b.id) ?? [], [overview])
  const layout = useMemo(() => {
    const inputs: StageInput[] = []
    for (const f of flows) {
      const d = f.detail.data
      if (!f.topic || !d || d.name !== f.topic) break
      inputs.push({ topic: f.topic, detail: d, groups: f.groupList, apps: f.apps, showExt: f.showExt })
    }
    return inputs.length ? buildLayout(inputs, brokerIds, overview?.controllerId ?? null, links) : null
    // apps changes every poll (record counts): lay out again only when the producers themselves change.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [
    f0.detail.data, f0.groupList, f0.appKey, f0.showExt,
    f1.detail.data, f1.groupList, f1.appKey, f1.showExt,
    f2.detail.data, f2.groupList, f2.appKey, f2.showExt,
    brokerIds, overview?.controllerId, links,
  ])
  useEffect(() => {
    layoutRef.current = layout
  }, [layout])
  const hasLayout = !!layout
  const width = layout?.width ?? 1180

  // ---- the animation engine ----
  const svgRef = useRef<SVGSVGElement>(null)
  const layerRef = useRef<SVGGElement>(null)
  const [paused, setPaused] = useState(reducedMotion)
  useEffect(() => {
    const e = engine.current
    e.svg = svgRef.current
    e.layer = layerRef.current
    if (!paused && hasLayout) e.start()
    return () => e.stop()
  }, [paused, hasLayout, chainKey])

  // ---- clean a broker: delete the records of the partitions it leads (the topic and its offsets stay) ----
  const [cleaning, setCleaning] = useState<{ stage: number; broker: number } | null>(null)
  const ledBy = (stage: number, broker: number) => (flows[stage]?.detail.data?.partitions ?? []).filter((p) => p.leader === broker)
  const cleanBroker = async (stage: number, broker: number) => {
    const f = flows[stage]
    const parts = ledBy(stage, broker)
    const n = parts.reduce((a, p) => a + p.latest - p.earliest, 0)
    await api.purge(cluster.id, f.topic, broker)
    notify(`Broker ${broker} cleaned: ${count(n)} record${n === 1 ? '' : 's'} deleted from ${parts.length} partition${parts.length === 1 ? '' : 's'} of ${f.topic}`)
    f.refresh()
  }

  // ---- zoom (wheel, buttons, + / - / 0 keys) and pan (drag); double-click resets ----
  const [view, setView] = useState<View>({ k: 1, x: 0, y: 0 })
  const [dragging, setDragging] = useState(false)
  const drag = useRef<{ id: number; px: number; py: number; x: number; y: number } | null>(null)
  /** Screen point → viewBox units (the SVG is scaled to its box). */
  const toSvg = (clientX: number, clientY: number): Pt => {
    const m = svgRef.current?.getScreenCTM()?.inverse()
    if (!m) return { x: 0, y: 0 }
    const p = new DOMPoint(clientX, clientY).matrixTransform(m)
    return { x: p.x, y: p.y }
  }
  const zoomAt = (factor: number, at: Pt) =>
    setView((v) => {
      const k = Math.min(MAX_ZOOM, Math.max(MIN_ZOOM, v.k * factor))
      const f = k / v.k
      return { k, x: at.x - (at.x - v.x) * f, y: at.y - (at.y - v.y) * f }
    })
  const zoomBy = (factor: number) => zoomAt(factor, { x: width / 2, y: (layout?.height ?? 0) / 2 })
  const resetView = () => setView({ k: 1, x: 0, y: 0 })
  useEffect(resetView, [chainKey])

  useEffect(() => {
    const svg = svgRef.current
    if (!svg) return
    const onWheel = (e: WheelEvent) => {
      e.preventDefault()
      zoomAt(Math.exp(-e.deltaY * (e.deltaMode === 1 ? 0.05 : 0.0015)), toSvg(e.clientX, e.clientY))
    }
    svg.addEventListener('wheel', onWheel, { passive: false })
    return () => svg.removeEventListener('wheel', onWheel)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [hasLayout, name])

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const t = e.target as HTMLElement | null
      if (e.ctrlKey || e.metaKey || e.altKey || t?.closest?.('input, textarea, select, [contenteditable]')) return
      if (e.key === '+' || e.key === '=') zoomBy(1.25)
      else if (e.key === '-') zoomBy(0.8)
      else if (e.key === '0') resetView()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  })

  const onPointerDown = (e: React.PointerEvent<SVGSVGElement>) => {
    if (e.button !== 0) return
    e.currentTarget.setPointerCapture(e.pointerId)
    drag.current = { id: e.pointerId, px: e.clientX, py: e.clientY, x: view.x, y: view.y }
    setDragging(true)
  }
  const onPointerMove = (e: React.PointerEvent<SVGSVGElement>) => {
    const d = drag.current
    if (!d || d.id !== e.pointerId) return
    const a = toSvg(d.px, d.py)
    const b = toSvg(e.clientX, e.clientY)
    setView((v) => ({ ...v, x: d.x + b.x - a.x, y: d.y + b.y - a.y }))
  }
  const onPointerUp = (e: React.PointerEvent<SVGSVGElement>) => {
    if (drag.current?.id !== e.pointerId) return
    drag.current = null
    setDragging(false)
  }

  const first = f0.rates
  const totalIn = [...first.partition.values()].reduce((a, b) => a + b, 0)
  const totalLag = f0.groupList.reduce((n, g) => n + g.lag, 0)
  const live = new Set<string>()
  for (const f of flows) for (const k of f.rates.live) live.add(k)
  const drawn = layout?.stages ?? []
  const chained = drawn.length > 1

  return (
    <div className="main">
      <section className="card workbench flow">
        <div className="toolbar">
          <span className="strong">Live flow</span>
          <label>
            topic
            <select value={name} onChange={(e) => setTopic(e.target.value)} disabled={!list.length}>
              {list.map((t) => (
                <option key={t.name} value={t.name}>
                  {t.name} · {t.partitions} partition{t.partitions === 1 ? '' : 's'}
                </option>
              ))}
            </select>
          </label>
          <span className="pill" title={`Records written per second to ${name}, all producers`}>
            <b>in</b> {fmtRate(totalIn)}/s
          </span>
          <span className="pill" title={`Records read per second from ${name}, all groups`}>
            <b>out</b> {fmtRate(first.consumed)}/s
          </span>
          <span className="pill" title={`Records of ${name} not yet read, summed over the groups`}>
            <b>lag</b> {count(totalLag)}
          </span>
          {chained && (
            <span
              className="pill flow-chain-pill"
              title={`Records of ${name} go on through the apps that read them and write the next topic, matched by name (consumer group = producer name)${
                notDrawn.length ? `
Also fed, not drawn: ${notDrawn.join(', ')}` : ''
              }`}
            >
              <b>chain</b>{' '}
              {drawn.map((st, i) => (
                <span key={st.topic}>
                  {i > 0 && <span className="faint"> → {st.producers.find((p) => p.via)?.via ?? '?'} → </span>}
                  {st.topic}
                </span>
              ))}
            </span>
          )}
          <div className="spacer" />
          <button
            className={`tiny ${chainOn ? 'on' : ''}`}
            onClick={() => setChainOn((c) => !c)}
            title="Follow the records on: draw the topics that apps reading this one write next (consumer group named like the producer)"
          >
            {chainOn ? '⛓ chain on' : '⛓ chain off'}
          </button>
          <button className="tiny" onClick={() => setPaused((p) => !p)} title="Pause or resume the moving dots; the numbers keep updating">
            {paused ? '▶ motion' : '❚❚ motion'}
          </button>
        </div>

        {topics.error && <div className="banner bad">{topics.error}</div>}
        {f0.detail.error && <div className="banner bad">{f0.detail.error}</div>}
        {!topics.error && topics.data && !list.length && <div className="empty">No topics yet: create one under Topics.</div>}

        {layout && (
          <div className="flow-canvas">
            <div className="flow-stage">
              <div className="flow-dock">
                <FlowGenerator cluster={cluster} topic={name} notify={notify} />
                <ZoomControls zoom={view.k} onZoom={(f) => zoomBy(f)} onReset={resetView} />
              </div>
              <svg
                ref={svgRef}
                viewBox={`0 0 ${width} ${layout.height}`}
                width="100%"
                height="100%"
                role="img"
                aria-label={`Data flow for ${stageTopics.join(', ')}`}
                className={dragging ? 'dragging' : ''}
                onPointerDown={onPointerDown}
                onPointerMove={onPointerMove}
                onPointerUp={onPointerUp}
                onPointerCancel={onPointerUp}
                onDoubleClick={resetView}
              >
                <g transform={`translate(${view.x} ${view.y}) scale(${view.k})`}>
                  <ColumnTitle x={PROD_X} label="Producers" />
                  {drawn.map((st) => (
                    <g key={st.topic}>
                      <ColumnTitle x={st.x + BROKER_X} label={`Brokers · ${st.topic}`} />
                      <ColumnTitle x={st.x + CONS_X} label={drawn[st.index + 1] ? 'Consumer groups · processors' : 'Consumer groups'} />
                    </g>
                  ))}

                  <Links layout={layout} live={live} />

                  {drawn.map((st) => (
                    <StageView
                      key={st.topic}
                      st={st}
                      next={drawn[st.index + 1] ?? null}
                      flow={flows[st.index]}
                      nextFlow={flows[st.index + 1] ?? null}
                      readOnly={!!cluster.readOnly}
                      onClean={(broker) => setCleaning({ stage: st.index, broker })}
                    />
                  ))}

                  <g ref={layerRef} className="flow-dots" />
                </g>
              </svg>
            </div>
            <div className="flow-legend">
              <span>
                <i className="produce" /> write: producer → partition leader
              </span>
              <span>
                <i className="replicate" /> replicate: leader → in-sync followers
              </span>
              <span>
                <i className="consume" /> read: leader → group member
              </span>
              {chained && (
                <span>
                  <i className="process" /> process: app works on what it read, then writes the next topic
                </span>
              )}
              <span className="faint">One dot per record, at most {MAX_DOTS_PER_LINK} per link per second. Updated every second from offsets.</span>
            </div>
          </div>
        )}
      </section>
      {cleaning !== null &&
        (() => {
          const { stage, broker } = cleaning
          const t = flows[stage]?.topic ?? ''
          const parts = ledBy(stage, broker)
          const n = parts.reduce((a, p) => a + p.latest - p.earliest, 0)
          return (
            <Confirm title={`Clean broker ${broker}?`} action="Clean broker" onClose={() => setCleaning(null)} onConfirm={() => cleanBroker(stage, broker)}>
              {parts.length === 0 ? (
                <p>
                  Broker {broker} leads no partition of <b>{t}</b>, so there is nothing to clean.
                </p>
              ) : (
                <p>
                  Deletes the <b>{count(n)}</b> record{n === 1 ? '' : 's'} now in {parts.map((p) => `P${p.partition}`).join(', ')} of <b>{t}</b>, the partition
                  {parts.length === 1 ? '' : 's'} broker {broker} leads. Kafka deletes records per partition, so the follower copies on other brokers go too. The
                  topic, its offsets and the groups' committed offsets stay; producers keep writing. This cannot be undone.
                </p>
              )}
            </Confirm>
          )
        })()}
    </div>
  )
}

/** One topic's nodes: its producers (other than processors), brokers with their partition rows, and its groups. */
function StageView({
  st,
  next,
  flow,
  nextFlow,
  readOnly,
  onClean,
}: {
  st: Stage
  next: Stage | null
  flow: StageFlow
  nextFlow: StageFlow | null
  readOnly: boolean
  onClean: (broker: number) => void
}) {
  const rates = flow.rates
  const detail = flow.detail.data!
  const maxMessages = Math.max(1, ...detail.partitions.map((p) => p.latest - p.earliest))
  const bx = st.x + BROKER_X
  const cx = st.x + CONS_X
  return (
    <g>
      {st.producers.map((p) => {
        if (p.via) return null
        if (p.app) return <AppProducer key={p.id} a={p.app} x={p.x} y={p.y} w={p.w} rate={rates.app.get(p.app.producerId) ?? 0} />
        return (
          <g key={p.id} className={`flow-node ${rates.ext > 0 ? 'on' : 'off'}`}>
            <rect x={p.x} y={p.y} width={p.w} height={PROD_H} rx={9} className="flow-box producer" />
            <text x={p.x + 14} y={p.y + 24} className="flow-title">
              ↥ Other producers
              <title>Writes no producer claims: clients with idempotence off, which the brokers keep no state for</title>
            </text>
            <text x={p.x + p.w - 14} y={p.y + 24} className="flow-rate produce" textAnchor="end">
              {fmtRate(rates.ext)}/s
            </text>
            <text x={p.x + 14} y={p.y + 46} className="flow-sub">
              {st.index > 0 ? `writes ${short(st.topic, 18)} · ` : ''}not idempotent · from offsets
            </text>
          </g>
        )
      })}

      {st.brokers.map((b) => (
        <g key={b.id}>
          <rect x={bx} y={b.y} width={BROKER_W} height={b.h} rx={10} className="flow-box broker" />
          <text x={bx + 14} y={b.y + 22} className="flow-title">
            ◫ broker {b.id}
          </text>
          {b.controller && (
            <text x={bx + BROKER_W - (readOnly ? 14 : 42)} y={b.y + 22} className="flow-sub" textAnchor="end">
              controller
            </text>
          )}
          {!readOnly && (
            <FlowButton
              x={bx + BROKER_W - 34}
              y={b.y + 9}
              label="⌫"
              title={`Clean broker ${b.id}: delete the records of the ${st.topic} partitions it leads`}
              danger
              onClick={() => onClean(b.id)}
            />
          )}
          {b.rows.length === 0 && (
            <text x={bx + 14} y={b.y + HEAD + ROW / 2 + 4} className="flow-sub">
              no replicas of this topic
            </text>
          )}
          {b.rows.map((r) => {
            const p = detail.partitions.find((x) => x.partition === r.partition)!
            const msgs = p.latest - p.earliest
            const rate = rates.partition.get(r.partition) ?? 0
            return (
              <g key={r.partition} className={`flow-row ${r.leader ? 'leader' : 'follower'} ${r.inSync ? '' : 'out'}`} data-hit={K('part', st.index, r.partition, b.id)}>
                <rect x={bx + 8} y={r.y - ROW / 2 + 2} width={BROKER_W - 16} height={ROW - 4} rx={5} className="flow-row-bg" />
                <text x={bx + 18} y={r.y + 4} className="flow-part">
                  P{r.partition}
                </text>
                <text x={bx + 52} y={r.y + 4} className="flow-role">
                  {r.leader ? 'leader' : r.inSync ? 'follower' : 'out of sync'}
                </text>
                <rect x={bx + 128} y={r.y - 3} width={76} height={6} rx={3} className="flow-bar-bg" />
                <rect x={bx + 128} y={r.y - 3} width={Math.max(msgs > 0 ? 2 : 0, (76 * msgs) / maxMessages)} height={6} rx={3} className="flow-bar" />
                <text x={bx + 262} y={r.y + 4} className="flow-offset" textAnchor="end">
                  {count(msgs)}
                </text>
                {r.leader && (
                  <text x={bx + BROKER_W - 14} y={r.y + 4} className={`flow-rate small ${rate > 0 ? 'produce' : ''}`} textAnchor="end">
                    {fmtRate(rate)}/s
                  </text>
                )}
                <title>
                  {`${st.topic} P${r.partition} on broker ${b.id}: ${r.leader ? 'leader, takes the writes and serves the reads' : r.inSync ? 'follower, copies the leader' : 'follower, out of sync'}
${count(msgs)} records kept (offsets ${count(p.earliest)} to ${count(p.latest)}; offsets never go back, so a clean or purge moves the earliest up to the latest)`}
                </title>
              </g>
            )
          })}
        </g>
      ))}

      {st.groups.length === 0 && (
        <g className="flow-node off">
          <rect x={cx} y={TOP} width={CONS_W} height={PROD_H + 6} rx={9} className="flow-box consumer" />
          <text x={cx + 14} y={TOP + 26} className="flow-title">
            ↧ No consumer groups
          </text>
          <text x={cx + 14} y={TOP + 48} className="flow-sub">
            none read this topic yet
          </text>
        </g>
      )}
      {st.groups.map((g) => {
        const inRate = groupRate(rates, g.groupId)
        const writers = next && g.feeds ? next.producers.filter((p) => p.via === g.groupId && p.app) : []
        const outRate = writers.reduce((n, p) => n + (nextFlow?.rates.app.get(p.app!.producerId) ?? 0), 0)
        const proc = !!g.feeds
        const rowW = CONS_W - 16 - (proc ? PROC_W : 0)
        const busy = inRate > 0 || outRate > 0
        const kept = inRate > 0 ? Math.min(100, Math.round((100 * outRate) / inRate)) : null
        return (
          <g key={g.groupId} className={proc ? `flow-proc ${busy ? 'on' : ''}` : undefined}>
            <rect x={cx} y={g.y} width={CONS_W} height={g.h} rx={10} className={`flow-box consumer ${proc ? 'processor' : ''}`} data-hit={K('grp', st.index, g.groupId)} />
            <text x={cx + 14} y={g.y + 21} className="flow-title">
              {proc ? '⟳' : '⧉'} {short(g.groupId)}
              <title>
                {`${g.groupId} · ${g.state.toLowerCase()} · lag ${count(g.lag)}${
                  proc
                    ? `
Processor: reads ${st.topic} as this group and writes ${g.feeds} as producer "${writers[0]?.app?.name ?? g.groupId}".
What it reads goes into its gear; what it writes leaves from there. Records read but not written on were filtered by the app (declined, dropped or dead-lettered).`
                    : ''
                }`}
              </title>
            </text>
            <text x={cx + CONS_W - 14} y={g.y + 21} className={`flow-sub ${g.lag > 0 ? 'lagging' : ''}`} textAnchor="end">
              lag {count(g.lag)}
            </text>
            {g.members.length === 0 && (
              <text x={cx + 14} y={g.y + HEAD + ROW / 2 + 4} className="flow-sub">
                {g.state.toLowerCase()} · {fmtRate(inRate)}/s
              </text>
            )}
            {g.members.map((m) => {
              const r = rates.member.get(`${g.groupId}|${m.id}`) ?? 0
              return (
                <g key={m.id} className="flow-row member" data-hit={K('mem', st.index, g.groupId, m.id)}>
                  <rect x={cx + 8} y={m.y - ROW / 2 + 2} width={rowW} height={ROW - 4} rx={5} className="flow-row-bg" />
                  <text x={cx + 16} y={m.y + 4} className="flow-member">
                    {m.id.slice(0, proc ? 12 : 14)}
                  </text>
                  <text x={cx + (proc ? 104 : 116)} y={m.y + 4} className="flow-role">
                    {m.partitions.length === 0
                      ? 'idle'
                      : m.partitions.length <= 3
                        ? m.partitions.map((p) => `P${p}`).join(' ')
                        : `${m.partitions.slice(0, 2).map((p) => `P${p}`).join(' ')} +${m.partitions.length - 2}`}
                  </text>
                  <text x={cx + 8 + rowW - 6} y={m.y + 4} className={`flow-rate small ${r > 0 ? 'consume' : ''}`} textAnchor="end">
                    {fmtRate(r)}/s
                  </text>
                  <title>{`${m.id}
reads ${m.partitions.map((p) => `P${p}`).join(', ') || 'nothing (more members than partitions)'}`}</title>
                </g>
              )
            })}
            {proc && (
              <>
                <g className="flow-gear" data-hit={K('gear', st.index, g.groupId)}>
                  <circle cx={cx + CONS_W - PROC_W / 2} cy={g.gearY} r={15} className="flow-gear-bg" />
                  {/* a gear: a thick dashed ring makes the teeth */}
                  <g className="flow-gear-icon">
                    <circle cx={cx + CONS_W - PROC_W / 2} cy={g.gearY} r={8} className="teeth" />
                    <circle cx={cx + CONS_W - PROC_W / 2} cy={g.gearY} r={5.5} className="rim" />
                    <circle cx={cx + CONS_W - PROC_W / 2} cy={g.gearY} r={2.2} className="hub" />
                  </g>
                  <title>{`${g.groupId} processing: ${fmtRate(inRate)}/s read from ${st.topic}, ${fmtRate(outRate)}/s written to ${g.feeds}`}</title>
                </g>
                <text x={cx + 14} y={g.y + g.h - 12} className="flow-sub">
                  <tspan className="flow-rate small consume">{fmtRate(inRate)}/s</tspan> in →{' '}
                  <tspan className="flow-rate small produce">{fmtRate(outRate)}/s</tspan> out
                  <title>{`Reads ${st.topic}, writes ${g.feeds}`}</title>
                </text>
                {kept !== null && (
                  <text x={cx + CONS_W - 14} y={g.y + g.h - 12} className="flow-sub" textAnchor="end">
                    {kept}% passed on
                    <title>Share of what it read that it wrote on to {g.feeds} (10 s average); the rest it filtered out</title>
                  </text>
                )}
              </>
            )}
          </g>
        )
      })}
    </g>
  )
}

function ZoomControls({ zoom, onZoom, onReset }: { zoom: number; onZoom: (factor: number) => void; onReset: () => void }) {
  return (
    <div className="flow-zoom" onPointerDown={(e) => e.stopPropagation()}>
      <button className="icon" onClick={() => onZoom(1.25)} disabled={zoom >= MAX_ZOOM} title="Zoom in  (+ or wheel)" aria-label="Zoom in">
        +
      </button>
      <button className="icon flow-zoom-level" onClick={onReset} title="Reset to fit  (0 or double-click)" aria-label="Reset zoom">
        {Math.round(zoom * 100)}%
      </button>
      <button className="icon" onClick={() => onZoom(0.8)} disabled={zoom <= MIN_ZOOM} title="Zoom out  (- or wheel)" aria-label="Zoom out">
        −
      </button>
    </div>
  )
}

/** A small button drawn in the diagram. It stops the pointer from starting a pan. */
function FlowButton({ x, y, label, title, onClick, danger }: { x: number; y: number; label: string; title: string; onClick: () => void; danger?: boolean }) {
  return (
    <g
      className={`flow-btn ${danger ? 'danger' : ''}`}
      role="button"
      tabIndex={0}
      aria-label={title}
      onPointerDown={(e) => e.stopPropagation()}
      onDoubleClick={(e) => e.stopPropagation()}
      onClick={(e) => {
        e.stopPropagation()
        onClick()
      }}
      onKeyDown={(e) => (e.key === 'Enter' || e.key === ' ') && onClick()}
    >
      <rect x={x} y={y} width={20} height={16} rx={4} />
      <text x={x + 10} y={y + 11.5} textAnchor="middle">
        {label}
      </text>
      <title>{title}</title>
    </g>
  )
}

function ColumnTitle({ x, label }: { x: number; label: string }) {
  return (
    <text x={x} y={10} className="flow-col">
      {label.toUpperCase()}
    </text>
  )
}

/** The faint wiring between nodes; a link that carried records in the last few seconds runs a moving dash. */
function Links({ layout, live }: { layout: Layout; live: Set<string> }) {
  const paths: { key: string; d: string; kind: Kind; on: boolean }[] = []
  for (const st of layout.stages) {
    const s = st.index
    for (const [partition, lead] of st.leader) {
      if (lead == null) continue
      const into = anchor(layout, K('part', s, partition, lead), 'in')!
      const out = anchor(layout, K('part', s, partition, lead), 'out')!
      for (const who of st.producers.map((p) => p.id)) {
        const from = anchor(layout, K('prod', s, who), 'out')
        const key = K('produce', s, who, partition)
        if (from && into) paths.push({ key, d: pathD(from, into, 'produce'), kind: 'produce', on: live.has(key) })
      }
      for (const f of st.rows.get(partition) ?? []) {
        if (f.leader) continue
        const to = anchor(layout, K('part', s, partition, f.broker), 'out')
        const key = K('replicate', s, partition, f.broker)
        if (out && to) paths.push({ key, d: pathD(out, to, 'replicate'), kind: 'replicate', on: live.has(key) })
      }
      for (const g of st.groups) {
        const member = st.owner.get(`${g.groupId}|${partition}`) ?? ''
        const to = anchor(layout, K('mem', s, g.groupId, member), 'in')
        const key = K('consume', s, g.groupId, member, partition)
        if (out && to) paths.push({ key, d: pathD(out, to, 'consume'), kind: 'consume', on: live.has(key) })
      }
    }
    // Inside a processor: each member into the gear.
    for (const g of st.groups) {
      if (!g.feeds) continue
      const gear = anchor(layout, K('gear', s, g.groupId), 'in')
      for (const m of g.members.length ? g.members : [{ id: '' }]) {
        const from = anchor(layout, K('mem', s, g.groupId, m.id), 'out')
        const key = K('process', s, g.groupId, m.id)
        if (from && gear) paths.push({ key, d: pathD(from, gear, 'process'), kind: 'process', on: live.has(key) })
      }
    }
  }
  return (
    <g className="flow-links">
      {paths.map((p) => (
        <path key={p.key} d={p.d} className={`flow-link ${p.kind} ${p.on ? 'on' : ''}`} />
      ))}
    </g>
  )
}

/**
 * An application producer: its name (transactional id or record header) or producer id, its write rate from the
 * record counts the partition leaders keep, and which partitions it writes to.
 */
function AppProducer({ a, x, y, w, rate }: { a: TopicProducer; x: number; y: number; w: number; rate: number }) {
  const total = a.partitions.reduce((n, p) => n + p.records, 0)
  const parts = a.partitions.map((p) => `P${p.partition}`)
  const title = a.name ?? `producer ${a.producerId}`
  const how = a.nameSource === 'transactional-id' ? 'its transactional.id' : a.nameSource?.startsWith('header:') ? `the record header "${a.nameSource.slice(7)}"` : null
  return (
    <g className={`flow-node ${rate > 0 ? 'on' : 'off'}`}>
      <rect x={x} y={y} width={w} height={PROD_H} rx={9} className="flow-box producer" />
      <text x={x + 14} y={y + 24} className="flow-title">
        ↥ {title.length > 17 ? `${title.slice(0, 16)}…` : title}
        <title>
          {`${title}\nproducer id ${a.producerId} · epoch ${a.epoch}${a.transactional ? ' · transactional' : ''}\n${count(total)} records this epoch · writes ${parts.join(', ')}\n${
            how ? `Named from ${how}.` : 'No name: set a "producer" (or app / service) header on its records, or use a transactional.id.'
          }`}
        </title>
      </text>
      <text x={x + w - 14} y={y + 24} className="flow-rate produce" textAnchor="end">
        {fmtRate(rate)}/s
      </text>
      <text x={x + 14} y={y + 46} className="flow-sub">
        {a.name ? `id ${a.producerId}` : `id ${a.producerId} · no name header`} · {parts.length <= 3 ? parts.join(' ') : `${parts.length} partitions`}
      </text>
    </g>
  )
}
