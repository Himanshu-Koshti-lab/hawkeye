import { useEffect, useMemo, useRef, useState } from 'react'
import { api, type Cluster, type DevConsumer, type DevProducer, type GroupLag, type Overview, type TopicDetail, type TopicProducer } from '../api'
import { count, errorText } from '../format'
import { readQuery, usePoll, writeQuery } from '../hooks'
import { producerActive } from '../dev'
import { Confirm, type Notify } from './ui'

/*
 * Live flow: one topic drawn as producers → brokers (each partition's leader and followers) → consumer groups and
 * their members, with dots moving along the links as records are written, replicated and read.
 *
 * The motion is driven by real numbers, not a canned animation: every second Hawkeye reads the partitions' latest
 * offsets, the groups' committed offsets and the development consumers' per-partition counts, and turns each change
 * into dots (one dot per record, up to a few per partition per second). Producers: the brokers know every idempotent
 * or transactional producer (the client default) by producer id with its record count per partition, so each is its
 * own node, named by its transactional id or a record header when it has one. The development producers report what
 * they sent themselves. Writes nobody claims (non-idempotent clients) are drawn as coming from "other producers".
 * Each development producer and consumer has its own start / stop / delete buttons on the diagram, and each broker a
 * clean button that deletes the records of the partitions it leads.
 */

const POLL_MS = 1000
/** Consumer rates (from committed offsets) average over this long. */
const RATE_WINDOW_MS = 10_000
/** Offset growth no producer has claimed after this long was written by someone else. */
const CLAIM_MS = 2500
const W = 1180
const PROD_X = 24
const PROD_W = 210
const BROKER_X = 400
const BROKER_W = 330
const CONS_X = 866
const CONS_W = 290
const ROW = 26
const HEAD = 34
const GAP = 16
const TOP = 16
const MAX_DOTS_PER_LINK = 10
const MAX_DOTS = 700
const PRODUCER_RATES = [2, 10, 50] as const
const MIN_ZOOM = 0.4
const MAX_ZOOM = 4

interface View {
  k: number
  x: number
  y: number
}

type Kind = 'produce' | 'replicate' | 'consume'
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
  members: { id: string; partitions: number[]; y: number; dev?: DevConsumer }[]
}
interface ProducerNode {
  /** a development producer's id, `pid:<producer id>` for an application producer, or 'ext' for writes nobody claims */
  id: string
  y: number
  dev?: DevProducer
  app?: TopicProducer
}
interface Layout {
  height: number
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

const PROD_H = 64

function buildLayout(detail: TopicDetail, brokerIds: number[], controllerId: number | null, groups: GroupLag[], dev: DevConsumer[], devProducers: DevProducer[], apps: TopicProducer[], showExt: boolean): Layout {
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
  const brokersBottom = y - GAP

  // Consumer side: each group with the members the group reports, plus the development consumers in it.
  const owner = new Map<string, string>()
  let gy = TOP
  const groupBoxes: GroupBox[] = groups.map((g) => {
    const members = new Map<string, Set<number>>()
    for (const p of g.partitions) {
      if (!p.member) continue
      owner.set(`${g.groupId}|${p.partition}`, p.member)
      members.set(p.member, (members.get(p.member) ?? new Set()).add(p.partition))
    }
    // Development consumers show even when stopped, so they can be started again from here.
    const devBy = new Map<string, DevConsumer>()
    for (const c of dev) {
      if (c.groupId !== g.groupId) continue
      devBy.set(c.clientId, c)
      if (!members.has(c.clientId)) members.set(c.clientId, new Set())
    }
    const list = [...members.entries()].sort(([a], [b]) => a.localeCompare(b))
    const box: GroupBox = { groupId: g.groupId, state: g.state, lag: g.lag, y: gy, h: 0, members: [] }
    let my = gy + HEAD + ROW / 2
    for (const [id, parts] of list) {
      box.members.push({ id, partitions: [...parts].sort((a, b) => a - b), y: my, dev: devBy.get(id) })
      my += ROW
    }
    box.h = HEAD + Math.max(1, list.length) * ROW + 8
    gy += box.h + GAP
    return box
  })
  const groupsBottom = gy - GAP

  // Producers: each development producer on this topic, each application producer, then the writes nobody claims
  // (only while there are some, or when there is nothing else); centred on the brokers.
  const nodes: Omit<ProducerNode, 'y'>[] = [
    ...devProducers.map((p) => ({ id: p.id, dev: p })),
    ...apps.map((a) => ({ id: `pid:${a.producerId}`, app: a })),
    ...(showExt || (devProducers.length === 0 && apps.length === 0) ? [{ id: 'ext' }] : []),
  ]
  const stack = nodes.length * PROD_H + (nodes.length - 1) * GAP
  const height = Math.max(brokersBottom, groupsBottom, TOP + stack) + TOP
  let py = Math.max(TOP + 4, (height - stack) / 2)
  const producers = nodes.map((n) => {
    const node = { ...n, y: py }
    py += PROD_H + GAP
    return node
  })
  return { height, producers, brokers, groups: groupBoxes, leader, rows, owner }
}

/** Where a dot leaves or lands, by node key. */
function anchor(l: Layout, key: string, side: 'in' | 'out'): Pt | null {
  const [kind, a, b] = key.split('\u0000')
  if (kind === 'prod') {
    const p = l.producers.find((x) => x.id === a)
    return p ? { x: PROD_X + PROD_W, y: p.y + PROD_H / 2 } : null
  }
  if (kind === 'part') {
    const r = l.rows.get(Number(a))?.find((x) => x.broker === Number(b))
    if (!r) return null
    return { x: side === 'in' ? BROKER_X : BROKER_X + BROKER_W, y: r.y }
  }
  if (kind === 'mem') {
    const g = l.groups.find((x) => x.groupId === a)
    if (!g) return null
    const m = g.members.find((x) => x.id === b)
    return { x: CONS_X, y: m ? m.y : g.y + HEAD / 2 }
  }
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
    const dur = kind === 'replicate' ? 650 : 1150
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
    el.setAttribute('r', kind === 'replicate' ? '2.4' : '3.4')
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
const short = (id: string) => (id.length > 21 ? `${id.slice(0, 20)}…` : id)

export default function FlowView({ cluster, overview, notify }: { cluster: Cluster; overview: Overview | null; notify: Notify }) {
  const topics = usePoll(() => api.topics(cluster.id, false), [cluster.id], 15000)
  const [topic, setTopic] = useState(() => readQuery('tp'))
  const list = topics.data ?? []
  const chosen = list.find((t) => t.name === topic) ?? list[0] ?? null
  const name = chosen?.name ?? ''

  useEffect(() => {
    writeQuery({ tp: name })
  }, [name])

  const detail = usePoll(() => (name ? api.topic(cluster.id, name) : Promise.resolve(null)), [cluster.id, name], POLL_MS)
  // Groups cost the most to read (list, describe, committed offsets) and commit every few seconds anyway.
  const groups = usePoll(() => (name ? api.topicConsumers(cluster.id, name) : Promise.resolve([])), [cluster.id, name], 2 * POLL_MS)
  const devState = usePoll(api.devConsumers, [], POLL_MS)
  const prodState = usePoll(api.devProducers, [], POLL_MS)
  // Application producers, as the partition leaders know them (by producer id).
  const appState = usePoll(() => (name ? api.topicProducers(cluster.id, name) : Promise.resolve([])), [cluster.id, name], POLL_MS)
  const devProducers = useMemo(
    // The server lists them in creation order, which stays put when one is stopped and started again.
    () => (prodState.data?.producers ?? []).filter((p) => p.clusterId === cluster.id && p.topic === name),
    [prodState.data, cluster.id, name],
  )
  const dev = useMemo(
    () => (devState.data?.consumers ?? []).filter((c) => c.clusterId === cluster.id && c.topic === name),
    [devState.data, cluster.id, name],
  )
  // Hawkeye's test producers tag their records (header source = client id): they are drawn from their own reports.
  const apps = useMemo(() => {
    const devIds = new Set((prodState.data?.producers ?? []).map((p) => p.clientId))
    return (appState.data ?? [])
      .filter((a) => !(a.name && (devIds.has(a.name) || a.name.startsWith('hawkeye-devp-'))))
      .sort((a, b) => a.producerId - b.producerId)
  }, [appState.data, prodState.data])
  // The "other producers" node shows while unclaimed writes were seen in the last 30 s.
  const extSeenAt = useRef(0)
  const [showExt, setShowExt] = useState(false)
  const appKey = apps.map((a) => `${a.producerId}:${a.name ?? ''}`).join(',')

  // Groups that read this topic; a development consumer's group shows up before its first commit too.
  const groupList = useMemo(() => {
    const out = [...(groups.data ?? [])]
    for (const c of dev) {
      if (!out.some((g) => g.groupId === c.groupId)) {
        out.push({ groupId: c.groupId, state: 'STABLE', members: 0, lag: c.lag ?? 0, partitions: [] })
      }
    }
    return out.sort((a, b) => a.groupId.localeCompare(b.groupId))
  }, [groups.data, dev])

  const brokerIds = useMemo(() => overview?.brokers.map((b) => b.id) ?? [], [overview])
  const layout = useMemo(
    () => (detail.data ? buildLayout(detail.data, brokerIds, overview?.controllerId ?? null, groupList, dev, devProducers, apps, showExt) : null),
    // apps changes every poll (record counts): lay out again only when the producers themselves change.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [detail.data, brokerIds, overview?.controllerId, groupList, dev, devProducers, appKey, showExt],
  )
  const layoutRef = useRef<Layout | null>(null)
  useEffect(() => {
    layoutRef.current = layout
  }, [layout])
  const hasLayout = !!layout

  // ---- the animation engine ----
  const engine = useRef(new Engine())
  const svgRef = useRef<SVGSVGElement>(null)
  const layerRef = useRef<SVGGElement>(null)
  const [paused, setPaused] = useState(reducedMotion)
  useEffect(() => {
    const e = engine.current
    e.svg = svgRef.current
    e.layer = layerRef.current
    if (!paused && hasLayout) e.start()
    return () => e.stop()
  }, [paused, hasLayout, name])

  // ---- rates and dots from what changed since the last poll ----
  const [rates, setRates] = useState<Rates>(emptyRates)
  const liveUntil = useRef(new Map<string, number>())
  // Matching offset growth with what development producers reported, per partition. The two come from separate
  // requests, so either side can be seen first: `credit` is reported-but-not-yet-seen, `unclaimed` is seen-but-not-
  // yet-reported. Unclaimed growth still unclaimed after 1.5 s was written by someone else.
  const credit = useRef(new Map<number, { n: number; at: number }>())
  const unclaimed = useRef(new Map<number, { n: number; at: number }[]>())
  const prevSent = useRef<{ topic: string; sent: Map<string, number> } | null>(null)
  const prevLatest = useRef<{ at: number; topic: string; latest: Map<number, number> } | null>(null)
  const prevCommitted = useRef<{ at: number; topic: string; committed: Map<string, number> } | null>(null)
  /** Committed offsets of the last RATE_WINDOW_MS, oldest first: apps commit in bursts, so rates average over it. */
  const committedHistory = useRef<{ at: number; topic: string; committed: Map<string, number> }[]>([])
  const prevDev = useRef<{ at: number; topic: string; consumed: Map<string, number> } | null>(null)
  const consumeRate = useRef(new Map<string, number>())
  const prevApps = useRef<{ topic: string; sent: Map<string, number> } | null>(null)
  /** Each application producer's record total over the last RATE_WINDOW_MS, for a steady rate. */
  const appHistory = useRef<{ at: number; topic: string; total: Map<number, number> }[]>([])
  const appRate = useRef(new Map<number, number>())
  const shownAt = useRef(0)
  useEffect(() => {
    shownAt.current = performance.now()
  }, [name])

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

  /** n records from a producer node into a partition leader; some are copied on to the in-sync followers. */
  const writeDots = (l: Layout, producer: string, partition: number, n: number) => {
    const lead = l.leader.get(partition)
    if (lead == null || n <= 0) return
    const from = anchor(l, K('prod', producer), 'out')
    const to = anchor(l, K('part', partition, lead), 'in')
    if (!from || !to) return
    const followers = (l.rows.get(partition) ?? []).filter((r) => !r.leader && r.inSync)
    markLive(K('produce', producer, partition))
    for (const f of followers) markLive(K('replicate', partition, f.broker))
    const replicate = () => {
      const ll = layoutRef.current
      if (!ll) return
      const out = anchor(ll, K('part', partition, lead), 'out')
      for (const f of followers) {
        const fto = anchor(ll, K('part', partition, f.broker), 'out')
        if (out && fto) engine.current.emit(out, fto, 'replicate', 1, 0, K('part', partition, f.broker))
      }
    }
    // Every third dot that lands is copied on to the followers, so replication shows without doubling the noise.
    let landed = 0
    engine.current.emit(from, to, 'produce', Math.min(n, MAX_DOTS_PER_LINK), POLL_MS, K('part', partition, lead), () => {
      if (landed++ % 3 === 0) replicate()
    })
  }

  // Writes: latest offsets per partition.
  useEffect(() => {
    const d = detail.data
    const l = layoutRef.current
    if (!d || !l || d.name !== name) return
    const now = performance.now()
    const latest = new Map(d.partitions.map((p) => [p.partition, p.latest]))
    const prev = prevLatest.current
    prevLatest.current = { at: now, topic: name, latest }
    if (!prev || prev.topic !== name) return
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
    const extOn = extSeenAt.current > 0 && now - extSeenAt.current < 30_000
    setShowExt(extOn)
    setRates((r) => ({
      ...r,
      ext: ext / dt,
      partition,
      live,
      member: new Map(consumeRate.current),
      consumed: [...consumeRate.current.values()].reduce((a, b) => a + b, 0),
      app: new Map(appRate.current),
    }))
  }, [detail.data, name])

  // Writes by development producers: they report what the brokers acknowledged, per partition, every second.
  useEffect(() => {
    const l = layoutRef.current
    const now = performance.now()
    const sent = new Map<string, number>()
    for (const p of devProducers) for (const x of p.partitions) sent.set(K(p.id, x.partition), x.sent)
    const prev = prevSent.current
    prevSent.current = { topic: name, sent }
    if (!prev || prev.topic !== name || !l) return
    for (const [k, v] of sent) {
      const [id, part] = k.split('\u0000')
      const before = prev.sent.get(k) ?? 0 // new producer, or started again: counts begin at 0
      const delta = v >= before ? v - before : v
      if (delta <= 0) continue
      const partition = Number(part)
      writeDots(l, id, partition, delta)
      claim(partition, delta, now)
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [prodState.data, name])

  // Writes by application producers: the record count per partition the leaders keep for each producer id.
  useEffect(() => {
    const l = layoutRef.current
    const now = performance.now()
    const sent = new Map<string, number>()
    const total = new Map<number, number>()
    for (const a of apps)
      for (const p of a.partitions) {
        sent.set(K(a.producerId, a.epoch, p.partition), p.records)
        total.set(a.producerId, (total.get(a.producerId) ?? 0) + p.records)
      }
    const prev = prevApps.current
    prevApps.current = { topic: name, sent }
    const hist = appHistory.current.filter((h) => h.topic === name && now - h.at <= RATE_WINDOW_MS)
    hist.push({ at: now, topic: name, total })
    appHistory.current = hist
    const span = Math.max(0.25, (now - hist[0].at) / 1000)
    appRate.current = new Map([...total].map(([id, t]) => [id, Math.max(0, t - (hist[0].total.get(id) ?? t)) / span]))
    if (!prev || prev.topic !== name || !l) return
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
  }, [appState.data, name])

  // Reads: development consumers report per-partition counts every second, so they move smoothly; other groups
  // are drawn from their committed offsets, which move when they commit (often every 5 s).
  const readDots = (group: string, member: string | null, partition: number, n: number) => {
    const l = layoutRef.current
    if (!l || n <= 0) return
    const lead = l.leader.get(partition)
    if (lead == null) return
    const from = anchor(l, K('part', partition, lead), 'out')
    const to = anchor(l, K('mem', group, member ?? ''), 'in')
    if (!from || !to) return
    markLive(K('consume', group, member ?? '', partition))
    engine.current.emit(from, to, 'consume', Math.min(n, MAX_DOTS_PER_LINK), POLL_MS, member ? K('mem', group, member) : K('grp', group))
  }

  useEffect(() => {
    const now = performance.now()
    const consumed = new Map<string, number>()
    for (const c of dev) for (const p of c.partitions) consumed.set(K(c.id, c.groupId, c.clientId, p.partition), p.consumed)
    const prev = prevDev.current
    prevDev.current = { at: now, topic: name, consumed }
    if (!prev || prev.topic !== name) return
    const dt = Math.max(0.25, (now - prev.at) / 1000)
    const byMember = new Map<string, number>()
    for (const [k, v] of consumed) {
      const [, group, client, part] = k.split('\u0000')
      const delta = v - (prev.consumed.get(k) ?? v)
      if (delta <= 0) continue
      readDots(group, client, Number(part), delta)
      byMember.set(`${group}|${client}`, (byMember.get(`${group}|${client}`) ?? 0) + delta / dt)
    }
    for (const k of [...consumeRate.current.keys()]) if (dev.some((c) => k.startsWith(`${c.groupId}|`))) consumeRate.current.delete(k)
    for (const [k, v] of byMember) consumeRate.current.set(k, v)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [devState.data, name])

  useEffect(() => {
    const g = groups.data
    if (!g) return
    const now = performance.now()
    const committed = new Map<string, number>()
    for (const grp of g) for (const p of grp.partitions) committed.set(K(grp.groupId, p.partition), p.committed)
    const prev = prevCommitted.current
    prevCommitted.current = { at: now, topic: name, committed }
    if (!prev || prev.topic !== name) return
    const devGroups = new Set(dev.map((c) => c.groupId))
    // Rates from the oldest sample still in the window, so a group that commits every few seconds reads steadily.
    const hist = committedHistory.current.filter((h) => h.topic === name && now - h.at <= RATE_WINDOW_MS)
    hist.push({ at: now, topic: name, committed })
    committedHistory.current = hist
    const base = hist[0]
    const span = Math.max(0.25, (now - base.at) / 1000)
    for (const grp of g) {
      if (devGroups.has(grp.groupId)) continue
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
  }, [groups.data, name])

  // ---- development producers and consumers: add, start, stop, delete ----
  const [newRate, setNewRate] = useState<(typeof PRODUCER_RATES)[number]>(10)
  const act = async (fn: () => Promise<unknown>, ok?: string) => {
    try {
      await fn()
      if (ok) notify(ok)
    } catch (e) {
      notify(errorText(e), 'bad')
    }
    devState.refresh()
    prodState.refresh()
  }
  const startProducer = () =>
    act(() => api.startDevProducer({ clusterId: cluster.id, topic: name, rate: newRate }), `A producer started on ${name} at ${newRate}/s`)
  const producerAction = (p: DevProducer, what: 'start' | 'stop' | 'delete') =>
    act(
      () => (what === 'start' ? api.restartDevProducer(p.id) : what === 'stop' ? api.stopDevProducer(p.id) : api.removeDevProducer(p.id)),
      what === 'delete' ? `${p.clientId} deleted` : undefined,
    )
  const consumerAction = (c: DevConsumer, what: 'start' | 'stop' | 'delete') =>
    act(
      () => (what === 'start' ? api.restartDevConsumer(c.id) : what === 'stop' ? api.stopDevConsumer(c.id) : api.removeDevConsumer(c.id)),
      what === 'delete' ? `${c.clientId} deleted` : undefined,
    )

  const startConsumer = async () => {
    const groupId = groupList.find((g) => g.groupId.startsWith('hawkeye-flow'))?.groupId ?? `hawkeye-flow-${name}`
    try {
      await api.startDevConsumer({ clusterId: cluster.id, topic: name, groupId, offsetReset: 'latest', delayMs: 0 })
      notify(`A consumer joined ${groupId}`)
      devState.refresh()
    } catch (e) {
      notify(errorText(e), 'bad')
    }
  }
  const stopAll = () => {
    const ps = devProducers.filter(producerActive)
    const cs = dev.filter((c) => c.status === 'RUNNING' || c.status === 'STARTING')
    return act(
      () => Promise.all([...ps.map((p) => api.stopDevProducer(p.id)), ...cs.map((c) => api.stopDevConsumer(c.id))]),
      `Stopped ${ps.length} producer${ps.length === 1 ? '' : 's'} and ${cs.length} consumer${cs.length === 1 ? '' : 's'}`,
    )
  }

  // ---- clean a broker: delete the records of the partitions it leads (the topic and its offsets stay) ----
  const [cleaning, setCleaning] = useState<number | null>(null)
  const ledBy = (broker: number) => (detail.data?.partitions ?? []).filter((p) => p.leader === broker)
  const cleanBroker = async (broker: number) => {
    const parts = ledBy(broker)
    const n = parts.reduce((a, p) => a + p.latest - p.earliest, 0)
    await api.purge(cluster.id, name, broker)
    notify(`Broker ${broker} cleaned: ${count(n)} record${n === 1 ? '' : 's'} deleted from ${parts.length} partition${parts.length === 1 ? '' : 's'} of ${name}`)
    detail.refresh()
    groups.refresh()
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
  const zoomBy = (factor: number) => zoomAt(factor, { x: W / 2, y: (layout?.height ?? 0) / 2 })
  const resetView = () => setView({ k: 1, x: 0, y: 0 })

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

  const devEnabled = devState.data?.enabled ?? false
  const producersEnabled = prodState.data?.enabled ?? false
  const running = devProducers.filter(producerActive).length + dev.filter((c) => c.status === 'RUNNING' || c.status === 'STARTING').length
  const totalIn = [...rates.partition.values()].reduce((a, b) => a + b, 0)
  const totalLag = groupList.reduce((n, g) => n + g.lag, 0)
  const maxMessages = Math.max(1, ...(detail.data?.partitions.map((p) => p.latest - p.earliest) ?? [1]))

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
          <span className="pill" title="Records written per second, all producers">
            <b>in</b> {fmtRate(totalIn)}/s
          </span>
          <span className="pill" title="Records read per second, all groups">
            <b>out</b> {fmtRate(rates.consumed)}/s
          </span>
          <span className="pill" title="Records not yet read, summed over the groups">
            <b>lag</b> {count(totalLag)}
          </span>
          <div className="spacer" />
          <div
            className="field-inline"
            title={
              producersEnabled
                ? 'Start a test producer on this topic at this rate (order-{{n}} keys, JSON values). Each has its own ▶ / ❚❚ / ✕ on the diagram'
                : 'Development producers are off (HAWKEYE_DEV_PRODUCERS=true)'
            }
          >
            <div className="segmented">
              {PRODUCER_RATES.map((r) => (
                <button key={r} type="button" className={newRate === r ? 'active' : ''} onClick={() => setNewRate(r)}>
                  {r}/s
                </button>
              ))}
            </div>
            <button className="tiny" disabled={!producersEnabled || cluster.readOnly || !name} onClick={startProducer}>
              + producer
            </button>
          </div>
          <button
            className="tiny"
            disabled={!devEnabled || cluster.readOnly || !name}
            onClick={startConsumer}
            title={devEnabled ? 'Start a test consumer in the hawkeye-flow group: each one added shares out the partitions again' : 'Development consumers are off (HAWKEYE_DEV_CONSUMERS=true)'}
          >
            + consumer
          </button>
          {running > 0 && (
            <button className="tiny" onClick={stopAll} title="Stop every test producer and consumer on this topic (they stay listed, to start again)">
              ■ stop all
            </button>
          )}
          <button className="tiny" onClick={() => setPaused((p) => !p)} title="Pause or resume the moving dots; the numbers keep updating">
            {paused ? '▶ motion' : '❚❚ motion'}
          </button>
        </div>

        {topics.error && <div className="banner bad">{topics.error}</div>}
        {detail.error && <div className="banner bad">{detail.error}</div>}
        {!topics.error && topics.data && !list.length && <div className="empty">No topics yet: create one under Topics.</div>}

        {layout && detail.data && (
          <div className="flow-canvas">
            <div className="flow-stage">
            <ZoomControls zoom={view.k} onZoom={(f) => zoomBy(f)} onReset={resetView} />
            <svg
              ref={svgRef}
              viewBox={`0 0 ${W} ${layout.height}`}
              width="100%"
              height="100%"
              role="img"
              aria-label={`Data flow for ${name}`}
              className={dragging ? 'dragging' : ''}
              onPointerDown={onPointerDown}
              onPointerMove={onPointerMove}
              onPointerUp={onPointerUp}
              onPointerCancel={onPointerUp}
              onDoubleClick={resetView}
            >
              <g transform={`translate(${view.x} ${view.y}) scale(${view.k})`}>
              <ColumnTitle x={PROD_X} label="Producers" />
              <ColumnTitle x={BROKER_X} label={`Brokers · ${name}`} />
              <ColumnTitle x={CONS_X} label="Consumer groups" />

              <Links layout={layout} live={rates.live} />

              {layout.producers.map((p) => {
                const d = p.dev
                if (p.app) return <AppProducer key={p.id} a={p.app} y={p.y} rate={rates.app.get(p.app.producerId) ?? 0} />
                const on = d ? producerActive(d) : rates.ext > 0
                const r = d ? (producerActive(d) ? d.rate : 0) : rates.ext
                return (
                  <g key={p.id} className={`flow-node ${on ? 'on' : 'off'}`}>
                    <rect x={PROD_X} y={p.y} width={PROD_W} height={PROD_H} rx={9} className="flow-box producer" />
                    {d && <circle cx={PROD_X + 16} cy={p.y + 20} r={3.5} className={`flow-status ${d.status.toLowerCase()}`} />}
                    <text x={PROD_X + (d ? 26 : 14)} y={p.y + 24} className="flow-title">
                      {d ? d.clientId.replace(/^hawkeye-devp-/, 'producer ') : '↥ Other producers'}
                      <title>{d ? `${d.clientId} · ${d.status.toLowerCase()} · ${count(d.sent)} sent${d.lastError ? `\n${d.lastError}` : ''}` : 'Writes no producer claims: clients with idempotence off, which the brokers keep no state for'}</title>
                    </text>
                    <text x={PROD_X + PROD_W - 14} y={p.y + 24} className="flow-rate produce" textAnchor="end">
                      {fmtRate(r)}/s
                    </text>
                    <text x={PROD_X + 14} y={p.y + 46} className="flow-sub">
                      {d ? `${producerActive(d) ? `${d.targetRate}/s` : d.status.toLowerCase()} · ${count(d.sent)} sent` : 'not idempotent · from offsets'}
                    </text>
                    {d && (
                      <>
                        {producerActive(d) ? (
                          <FlowButton x={PROD_X + PROD_W - 52} y={p.y + 36} label="❚❚" title="Stop this producer" onClick={() => producerAction(d, 'stop')} />
                        ) : (
                          <FlowButton x={PROD_X + PROD_W - 52} y={p.y + 36} label="▶" title="Start this producer again" onClick={() => producerAction(d, 'start')} />
                        )}
                        <FlowButton x={PROD_X + PROD_W - 30} y={p.y + 36} label="✕" title="Delete this producer" danger onClick={() => producerAction(d, 'delete')} />
                      </>
                    )}
                  </g>
                )
              })}

              {layout.brokers.map((b) => (
                <g key={b.id}>
                  <rect x={BROKER_X} y={b.y} width={BROKER_W} height={b.h} rx={10} className="flow-box broker" />
                  <text x={BROKER_X + 14} y={b.y + 22} className="flow-title">
                    ◫ broker {b.id}
                  </text>
                  {b.controller && (
                    <text x={BROKER_X + BROKER_W - (cluster.readOnly ? 14 : 42)} y={b.y + 22} className="flow-sub" textAnchor="end">
                      controller
                    </text>
                  )}
                  {!cluster.readOnly && (
                    <FlowButton
                      x={BROKER_X + BROKER_W - 34}
                      y={b.y + 9}
                      label="⌫"
                      title={`Clean broker ${b.id}: delete the records of the ${name} partitions it leads`}
                      danger
                      onClick={() => setCleaning(b.id)}
                    />
                  )}
                  {b.rows.length === 0 && (
                    <text x={BROKER_X + 14} y={b.y + HEAD + ROW / 2 + 4} className="flow-sub">
                      no replicas of this topic
                    </text>
                  )}
                  {b.rows.map((r) => {
                    const p = detail.data!.partitions.find((x) => x.partition === r.partition)!
                    const msgs = p.latest - p.earliest
                    const rate = rates.partition.get(r.partition) ?? 0
                    return (
                      <g key={r.partition} className={`flow-row ${r.leader ? 'leader' : 'follower'} ${r.inSync ? '' : 'out'}`} data-hit={K('part', r.partition, b.id)}>
                        <rect x={BROKER_X + 8} y={r.y - ROW / 2 + 2} width={BROKER_W - 16} height={ROW - 4} rx={5} className="flow-row-bg" />
                        <text x={BROKER_X + 18} y={r.y + 4} className="flow-part">
                          P{r.partition}
                        </text>
                        <text x={BROKER_X + 52} y={r.y + 4} className="flow-role">
                          {r.leader ? 'leader' : r.inSync ? 'follower' : 'out of sync'}
                        </text>
                        <rect x={BROKER_X + 128} y={r.y - 3} width={76} height={6} rx={3} className="flow-bar-bg" />
                        <rect x={BROKER_X + 128} y={r.y - 3} width={Math.max(msgs > 0 ? 2 : 0, (76 * msgs) / maxMessages)} height={6} rx={3} className="flow-bar" />
                        <text x={BROKER_X + 262} y={r.y + 4} className="flow-offset" textAnchor="end">
                          {count(msgs)}
                        </text>
                        {r.leader && (
                          <text x={BROKER_X + BROKER_W - 14} y={r.y + 4} className={`flow-rate small ${rate > 0 ? 'produce' : ''}`} textAnchor="end">
                            {fmtRate(rate)}/s
                          </text>
                        )}
                        <title>
                          {`P${r.partition} on broker ${b.id}: ${r.leader ? 'leader, takes the writes and serves the reads' : r.inSync ? 'follower, copies the leader' : 'follower, out of sync'}\n${count(msgs)} records kept (offsets ${count(p.earliest)} to ${count(p.latest)}; offsets never go back, so a clean or purge moves the earliest up to the latest)`}
                        </title>
                      </g>
                    )
                  })}
                </g>
              ))}

              {layout.groups.length === 0 && (
                <g className="flow-node off">
                  <rect x={CONS_X} y={TOP} width={CONS_W} height={PROD_H + 6} rx={9} className="flow-box consumer" />
                  <text x={CONS_X + 14} y={TOP + 26} className="flow-title">
                    ↧ No consumer groups
                  </text>
                  <text x={CONS_X + 14} y={TOP + 48} className="flow-sub">
                    {devEnabled ? 'add one with + consumer' : 'none read this topic yet'}
                  </text>
                </g>
              )}
              {layout.groups.map((g) => {
                const groupRate = [...rates.member.entries()].filter(([k]) => k.startsWith(`${g.groupId}|`)).reduce((n, [, v]) => n + v, 0)
                return (
                  <g key={g.groupId}>
                    <rect x={CONS_X} y={g.y} width={CONS_W} height={g.h} rx={10} className="flow-box consumer" data-hit={K('grp', g.groupId)} />
                    <text x={CONS_X + 14} y={g.y + 21} className="flow-title">
                      ⧉ {short(g.groupId)}
                      <title>{`${g.groupId} · ${g.state.toLowerCase()} · lag ${count(g.lag)}`}</title>
                    </text>
                    <text x={CONS_X + CONS_W - 14} y={g.y + 21} className={`flow-sub ${g.lag > 0 ? 'lagging' : ''}`} textAnchor="end">
                      lag {count(g.lag)}
                    </text>
                    {g.members.length === 0 && (
                      <text x={CONS_X + 14} y={g.y + HEAD + ROW / 2 + 4} className="flow-sub">
                        {g.state.toLowerCase()} · {fmtRate(groupRate)}/s
                      </text>
                    )}
                    {g.members.map((m) => {
                      const r = rates.member.get(`${g.groupId}|${m.id}`) ?? 0
                      const c = m.dev
                      const live = !c || c.status === 'RUNNING' || c.status === 'STARTING'
                      return (
                        <g key={m.id} className={`flow-row member ${live ? '' : 'stopped'}`} data-hit={K('mem', g.groupId, m.id)}>
                          <rect x={CONS_X + 8} y={m.y - ROW / 2 + 2} width={CONS_W - 16} height={ROW - 4} rx={5} className="flow-row-bg" />
                          <text x={CONS_X + 16} y={m.y + 4} className="flow-member">
                            {m.id.replace(/^hawkeye-dev-/, 'dev-').slice(0, 14)}
                          </text>
                          <text x={CONS_X + 116} y={m.y + 4} className="flow-role">
                            {!live
                              ? (c?.status.toLowerCase() ?? '')
                              : m.partitions.length === 0
                              ? 'idle'
                              : m.partitions.length <= 3
                                ? m.partitions.map((p) => `P${p}`).join(' ')
                                : `${m.partitions.slice(0, 2).map((p) => `P${p}`).join(' ')} +${m.partitions.length - 2}`}
                          </text>
                          <text x={CONS_X + CONS_W - (c ? 62 : 14)} y={m.y + 4} className={`flow-rate small ${r > 0 ? 'consume' : ''}`} textAnchor="end">
                            {fmtRate(live ? r : 0)}/s
                          </text>
                          {c &&
                            (live ? (
                              <FlowButton x={CONS_X + CONS_W - 56} y={m.y - 8} label="❚❚" title="Stop this consumer (it leaves the group)" onClick={() => consumerAction(c, 'stop')} />
                            ) : (
                              <FlowButton x={CONS_X + CONS_W - 56} y={m.y - 8} label="▶" title="Start this consumer again (it rejoins the group)" onClick={() => consumerAction(c, 'start')} />
                            ))}
                          {c && <FlowButton x={CONS_X + CONS_W - 34} y={m.y - 8} label="✕" title="Delete this consumer" danger onClick={() => consumerAction(c, 'delete')} />}
                          <title>{`${m.id}\nreads ${m.partitions.map((p) => `P${p}`).join(', ') || 'nothing (more members than partitions)'}`}</title>
                        </g>
                      )
                    })}
                  </g>
                )
              })}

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
              <span className="faint">One dot per record, at most {MAX_DOTS_PER_LINK} per link per second. Updated every second from offsets.</span>
            </div>
          </div>
        )}
      </section>
      {cleaning !== null &&
        (() => {
          const parts = ledBy(cleaning)
          const n = parts.reduce((a, p) => a + p.latest - p.earliest, 0)
          return (
            <Confirm title={`Clean broker ${cleaning}?`} action="Clean broker" onClose={() => setCleaning(null)} onConfirm={() => cleanBroker(cleaning)}>
              {parts.length === 0 ? (
                <p>
                  Broker {cleaning} leads no partition of <b>{name}</b>, so there is nothing to clean.
                </p>
              ) : (
                <p>
                  Deletes the <b>{count(n)}</b> record{n === 1 ? '' : 's'} now in{' '}
                  {parts.map((p) => `P${p.partition}`).join(', ')} of <b>{name}</b>, the partition{parts.length === 1 ? '' : 's'} broker {cleaning} leads.
                  Kafka deletes records per partition, so the follower copies on other brokers go too. The topic, its offsets and the
                  groups' committed offsets stay; producers keep writing. This cannot be undone.
                </p>
              )}
            </Confirm>
          )
        })()}
    </div>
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
  for (const [partition, lead] of layout.leader) {
    if (lead == null) continue
    const into = anchor(layout, K('part', partition, lead), 'in')!
    const out = anchor(layout, K('part', partition, lead), 'out')!
    for (const who of layout.producers.map((p) => p.id)) {
      const from = anchor(layout, K('prod', who), 'out')
      if (from && into) paths.push({ key: K('produce', who, partition), d: pathD(from, into, 'produce'), kind: 'produce', on: live.has(K('produce', who, partition)) })
    }
    for (const f of layout.rows.get(partition) ?? []) {
      if (f.leader) continue
      const to = anchor(layout, K('part', partition, f.broker), 'out')
      if (out && to) paths.push({ key: K('replicate', partition, f.broker), d: pathD(out, to, 'replicate'), kind: 'replicate', on: live.has(K('replicate', partition, f.broker)) })
    }
    for (const g of layout.groups) {
      const member = layout.owner.get(`${g.groupId}|${partition}`) ?? ''
      const to = anchor(layout, K('mem', g.groupId, member), 'in')
      const key = K('consume', g.groupId, member, partition)
      if (out && to) paths.push({ key, d: pathD(out, to, 'consume'), kind: 'consume', on: live.has(key) })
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
function AppProducer({ a, y, rate }: { a: TopicProducer; y: number; rate: number }) {
  const total = a.partitions.reduce((n, p) => n + p.records, 0)
  const parts = a.partitions.map((p) => `P${p.partition}`)
  const title = a.name ?? `producer ${a.producerId}`
  const how = a.nameSource === 'transactional-id' ? 'its transactional.id' : a.nameSource?.startsWith('header:') ? `the record header "${a.nameSource.slice(7)}"` : null
  return (
    <g className={`flow-node ${rate > 0 ? 'on' : 'off'}`}>
      <rect x={PROD_X} y={y} width={PROD_W} height={PROD_H} rx={9} className="flow-box producer" />
      <text x={PROD_X + 14} y={y + 24} className="flow-title">
        ↥ {title.length > 17 ? `${title.slice(0, 16)}…` : title}
        <title>
          {`${title}\nproducer id ${a.producerId} · epoch ${a.epoch}${a.transactional ? ' · transactional' : ''}\n${count(total)} records this epoch · writes ${parts.join(', ')}\n${
            how ? `Named from ${how}.` : 'No name: set a "producer" (or app / service) header on its records, or use a transactional.id.'
          }`}
        </title>
      </text>
      <text x={PROD_X + PROD_W - 14} y={y + 24} className="flow-rate produce" textAnchor="end">
        {fmtRate(rate)}/s
      </text>
      <text x={PROD_X + 14} y={y + 46} className="flow-sub">
        {a.name ? `id ${a.producerId}` : `id ${a.producerId} · no name header`} · {parts.length <= 3 ? parts.join(' ') : `${parts.length} partitions`}
      </text>
    </g>
  )
}
