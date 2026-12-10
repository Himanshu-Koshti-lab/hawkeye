import { useEffect, useMemo, useRef, useState } from 'react'
import { api, type Cluster, type DevConsumer, type GroupLag, type Overview, type TopicDetail } from '../api'
import { count, errorText } from '../format'
import { readQuery, usePoll, writeQuery } from '../hooks'
import type { Notify } from './ui'

/*
 * Live flow: one topic drawn as producers → brokers (each partition's leader and followers) → consumer groups and
 * their members, with dots moving along the links as records are written, replicated and read.
 *
 * The motion is driven by real numbers, not a canned animation: every second Hawkeye reads the partitions' latest
 * offsets, the groups' committed offsets and the development consumers' per-partition counts, and turns each change
 * into dots (one dot per record, up to a few per partition per second). Kafka keeps no list of producers, so writes
 * that Hawkeye's own generator did not make are drawn as coming from "other producers".
 */

const POLL_MS = 1000
const W = 1120
const PROD_X = 24
const PROD_W = 210
const BROKER_X = 400
const BROKER_W = 330
const CONS_X = 866
const CONS_W = 244
const ROW = 26
const HEAD = 34
const GAP = 16
const TOP = 16
const MAX_DOTS_PER_LINK = 10
const MAX_DOTS = 700
const RATES = [0, 2, 10, 50] as const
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
  members: { id: string; partitions: number[]; y: number }[]
}
interface Layout {
  height: number
  producers: { id: 'gen' | 'ext'; y: number }[]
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

function buildLayout(detail: TopicDetail, brokerIds: number[], controllerId: number | null, groups: GroupLag[], dev: DevConsumer[]): Layout {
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
    for (const c of dev) {
      if (c.groupId === g.groupId && (c.status === 'RUNNING' || c.status === 'STARTING') && !members.has(c.clientId)) members.set(c.clientId, new Set())
    }
    const list = [...members.entries()].sort(([a], [b]) => a.localeCompare(b))
    const box: GroupBox = { groupId: g.groupId, state: g.state, lag: g.lag, y: gy, h: 0, members: [] }
    let my = gy + HEAD + ROW / 2
    for (const [id, parts] of list) {
      box.members.push({ id, partitions: [...parts].sort((a, b) => a - b), y: my })
      my += ROW
    }
    box.h = HEAD + Math.max(1, list.length) * ROW + 8
    gy += box.h + GAP
    return box
  })
  const groupsBottom = gy - GAP

  const height = Math.max(brokersBottom, groupsBottom, TOP + 2 * PROD_H + GAP) + TOP
  const mid = height / 2
  const producers = [
    { id: 'gen' as const, y: mid - PROD_H - GAP / 2 },
    { id: 'ext' as const, y: mid + GAP / 2 },
  ]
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
  /** msg/s into each partition, split by who wrote them */
  gen: number
  ext: number
  partition: Map<number, number>
  /** msg/s read, by `${group}|${member or ''}` */
  member: Map<string, number>
  /** links that carried something in the last few seconds */
  live: Set<string>
  consumed: number
}

const emptyRates = (): Rates => ({ gen: 0, ext: 0, partition: new Map(), member: new Map(), live: new Set(), consumed: 0 })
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
  const dev = useMemo(
    () => (devState.data?.consumers ?? []).filter((c) => c.clusterId === cluster.id && c.topic === name),
    [devState.data, cluster.id, name],
  )

  // Groups that read this topic; a development consumer's group shows up before its first commit too.
  const groupList = useMemo(() => {
    const out = [...(groups.data ?? [])]
    for (const c of dev) {
      if ((c.status === 'RUNNING' || c.status === 'STARTING') && !out.some((g) => g.groupId === c.groupId)) {
        out.push({ groupId: c.groupId, state: 'STABLE', members: 0, lag: c.lag ?? 0, partitions: [] })
      }
    }
    return out.sort((a, b) => a.groupId.localeCompare(b.groupId))
  }, [groups.data, dev])

  const brokerIds = useMemo(() => overview?.brokers.map((b) => b.id) ?? [], [overview])
  const layout = useMemo(
    () => (detail.data ? buildLayout(detail.data, brokerIds, overview?.controllerId ?? null, groupList, dev) : null),
    [detail.data, brokerIds, overview?.controllerId, groupList, dev],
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
  const pending = useRef(new Map<number, number>()) // records the generator sent, per partition, not yet seen
  const prevLatest = useRef<{ at: number; topic: string; latest: Map<number, number> } | null>(null)
  const prevCommitted = useRef<{ at: number; topic: string; committed: Map<string, number> } | null>(null)
  const prevDev = useRef<{ at: number; topic: string; consumed: Map<string, number> } | null>(null)
  const consumeRate = useRef(new Map<string, number>())

  const markLive = (key: string) => liveUntil.current.set(key, performance.now() + 3000)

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

    let gen = 0
    let ext = 0
    const partition = new Map<number, number>()
    for (const p of d.partitions) {
      const delta = p.latest - (prev.latest.get(p.partition) ?? p.latest)
      if (delta <= 0) {
        partition.set(p.partition, 0)
        continue
      }
      partition.set(p.partition, delta / dt)
      const mine = Math.min(delta, pending.current.get(p.partition) ?? 0)
      pending.current.set(p.partition, (pending.current.get(p.partition) ?? 0) - mine)
      gen += mine
      ext += delta - mine
      const lead = l.leader.get(p.partition)
      if (lead == null) continue
      const to = anchor(l, K('part', p.partition, lead), 'in')
      const followers = (l.rows.get(p.partition) ?? []).filter((r) => !r.leader && r.inSync)
      const replicate = () => {
        const ll = layoutRef.current
        if (!ll) return
        const from = anchor(ll, K('part', p.partition, lead), 'out')
        for (const f of followers) {
          const fto = anchor(ll, K('part', p.partition, f.broker), 'out')
          if (from && fto) engine.current.emit(from, fto, 'replicate', 1, 0, K('part', p.partition, f.broker))
        }
      }
      for (const [who, n] of [['gen', mine], ['ext', delta - mine]] as const) {
        if (n <= 0 || !to) continue
        const from = anchor(l, K('prod', who), 'out')
        if (!from) continue
        markLive(K('produce', who, p.partition))
        for (const f of followers) markLive(K('replicate', p.partition, f.broker))
        const dots = Math.min(n, MAX_DOTS_PER_LINK)
        // Every third dot that lands is copied on to the followers, so replication shows without doubling the noise.
        let landed = 0
        engine.current.emit(from, to, 'produce', dots, POLL_MS, K('part', p.partition, lead), () => {
          if (landed++ % 3 === 0) replicate()
        })
      }
    }
    // Generator records that never showed up (topic recreated, send failed) should not linger.
    for (const [p, n] of pending.current) if (n > 500) pending.current.set(p, 0)

    const live = new Set<string>()
    for (const [k, until] of liveUntil.current) if (until > now) live.add(k)
    setRates((r) => ({ ...r, gen: gen / dt, ext: ext / dt, partition, live, member: new Map(consumeRate.current), consumed: [...consumeRate.current.values()].reduce((a, b) => a + b, 0) }))
  }, [detail.data, name])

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
    const dt = Math.max(0.25, (now - prev.at) / 1000)
    const devGroups = new Set(dev.map((c) => c.groupId))
    for (const grp of g) {
      if (devGroups.has(grp.groupId)) continue
      let total = 0
      for (const p of grp.partitions) {
        const k = K(grp.groupId, p.partition)
        const delta = p.committed - (prev.committed.get(k) ?? p.committed)
        if (delta <= 0) continue
        total += delta
        readDots(grp.groupId, p.member, p.partition, delta)
      }
      consumeRate.current.set(`${grp.groupId}|`, total / dt)
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [groups.data, name])

  // ---- traffic generator: random keys, spread over the partitions, from this browser ----
  const [genRate, setGenRate] = useState<(typeof RATES)[number]>(0)
  const genSeq = useRef(0)
  const parts = chosen?.partitions ?? 0
  useEffect(() => {
    if (!genRate || !name || !parts || cluster.readOnly) return
    const tick = genRate >= 10 ? 250 : 500
    let stopped = false
    const id = setInterval(() => {
      const n = Math.max(1, Math.round((genRate * tick) / 1000))
      const per = new Map<number, number>()
      for (let i = 0; i < n; i++) {
        const p = Math.floor(Math.random() * parts)
        per.set(p, (per.get(p) ?? 0) + 1)
      }
      for (const [p, k] of per) {
        pending.current.set(p, (pending.current.get(p) ?? 0) + k)
        const batch = ++genSeq.current
        api
          .produce(cluster.id, name, {
            key: `order-${batch}-{{n}}`,
            value: JSON.stringify({ order: `${batch}-{{n}}`, amount: Math.round(Math.random() * 50000) / 100, source: 'hawkeye-flow' }),
            partition: p,
            headers: [{ key: 'source', value: 'hawkeye-flow' }],
            count: k,
          })
          .catch((e) => {
            pending.current.set(p, Math.max(0, (pending.current.get(p) ?? 0) - k))
            if (!stopped) {
              stopped = true
              setGenRate(0)
              notify(`Generator stopped: ${errorText(e)}`, 'bad')
            }
          })
      }
    }, tick)
    return () => {
      stopped = true
      clearInterval(id)
    }
  }, [genRate, name, parts, cluster.id, cluster.readOnly, notify])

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
  const stopConsumers = async () => {
    const mine = dev.filter((c) => c.groupId.startsWith('hawkeye-flow') && (c.status === 'RUNNING' || c.status === 'STARTING'))
    await Promise.all(mine.map((c) => api.stopDevConsumer(c.id).catch(() => undefined)))
    notify(`Stopped ${mine.length} consumer${mine.length === 1 ? '' : 's'}`)
    devState.refresh()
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
  const flowConsumers = dev.filter((c) => c.groupId.startsWith('hawkeye-flow') && (c.status === 'RUNNING' || c.status === 'STARTING')).length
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
            <b>in</b> {fmtRate(rates.gen + rates.ext)}/s
          </span>
          <span className="pill" title="Records read per second, all groups">
            <b>out</b> {fmtRate(rates.consumed)}/s
          </span>
          <span className="pill" title="Records not yet read, summed over the groups">
            <b>lag</b> {count(totalLag)}
          </span>
          <div className="spacer" />
          <div className="field-inline" title={cluster.readOnly ? 'Read-only cluster: the generator is off' : 'Write test records from Hawkeye (random keys, spread over the partitions)'}>
            <span className="muted small">generate</span>
            <div className="segmented">
              {RATES.map((r) => (
                <button key={r} type="button" className={genRate === r ? 'active' : ''} disabled={cluster.readOnly || !name} onClick={() => setGenRate(r)}>
                  {r === 0 ? 'off' : `${r}/s`}
                </button>
              ))}
            </div>
          </div>
          <button
            className="tiny"
            disabled={!devEnabled || cluster.readOnly || !name}
            onClick={startConsumer}
            title={devEnabled ? 'Start a test consumer in the hawkeye-flow group: each one added shares out the partitions again' : 'Development consumers are off (HAWKEYE_DEV_CONSUMERS=true)'}
          >
            + consumer
          </button>
          {flowConsumers > 0 && (
            <button className="tiny" onClick={stopConsumers} title="Stop the test consumers started here">
              stop consumers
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
                const gen = p.id === 'gen'
                const r = gen ? rates.gen : rates.ext
                const on = gen ? genRate > 0 : r > 0
                return (
                  <g key={p.id} className={`flow-node ${on ? 'on' : 'off'}`}>
                    <rect x={PROD_X} y={p.y} width={PROD_W} height={PROD_H} rx={9} className="flow-box producer" />
                    <text x={PROD_X + 14} y={p.y + 24} className="flow-title">
                      {gen ? '↥ Hawkeye generator' : '↥ Other producers'}
                    </text>
                    <text x={PROD_X + 14} y={p.y + 44} className="flow-sub">
                      {gen ? (genRate ? `${genRate}/s requested` : 'off: pick a rate above') : 'inferred from offsets'}
                    </text>
                    <text x={PROD_X + PROD_W - 14} y={p.y + 24} className="flow-rate produce" textAnchor="end">
                      {fmtRate(r)}/s
                    </text>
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
                    <text x={BROKER_X + BROKER_W - 14} y={b.y + 22} className="flow-sub" textAnchor="end">
                      controller
                    </text>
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
                        <rect x={BROKER_X + 138} y={r.y - 3} width={90} height={6} rx={3} className="flow-bar-bg" />
                        <rect x={BROKER_X + 138} y={r.y - 3} width={Math.max(msgs > 0 ? 2 : 0, (90 * msgs) / maxMessages)} height={6} rx={3} className="flow-bar" />
                        <text x={BROKER_X + 280} y={r.y + 4} className="flow-offset" textAnchor="end">
                          {count(p.latest)}
                        </text>
                        {r.leader && (
                          <text x={BROKER_X + BROKER_W - 14} y={r.y + 4} className={`flow-rate small ${rate > 0 ? 'produce' : ''}`} textAnchor="end">
                            {fmtRate(rate)}/s
                          </text>
                        )}
                        <title>
                          {`P${r.partition} on broker ${b.id}: ${r.leader ? 'leader, takes the writes and serves the reads' : r.inSync ? 'follower, copies the leader' : 'follower, out of sync'}\nlatest offset ${count(p.latest)}, ${count(msgs)} records kept`}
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
                      return (
                        <g key={m.id} className="flow-row member" data-hit={K('mem', g.groupId, m.id)}>
                          <rect x={CONS_X + 8} y={m.y - ROW / 2 + 2} width={CONS_W - 16} height={ROW - 4} rx={5} className="flow-row-bg" />
                          <text x={CONS_X + 16} y={m.y + 4} className="flow-member">
                            {m.id.replace(/^hawkeye-dev-/, 'dev-').slice(0, 14)}
                          </text>
                          <text x={CONS_X + 116} y={m.y + 4} className="flow-role">
                            {m.partitions.length === 0
                              ? 'idle'
                              : m.partitions.length <= 3
                                ? m.partitions.map((p) => `P${p}`).join(' ')
                                : `${m.partitions.slice(0, 2).map((p) => `P${p}`).join(' ')} +${m.partitions.length - 2}`}
                          </text>
                          <text x={CONS_X + CONS_W - 14} y={m.y + 4} className={`flow-rate small ${r > 0 ? 'consume' : ''}`} textAnchor="end">
                            {fmtRate(r)}/s
                          </text>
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
    for (const who of ['gen', 'ext'] as const) {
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
