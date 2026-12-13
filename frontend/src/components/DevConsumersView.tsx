import { useMemo, useState } from 'react'
import { api, type Cluster, type DevConsumer, type DevStatus } from '../api'
import { ago, bytes, count, errorText } from '../format'
import { usePoll } from '../hooks'
import Sparkline from './Sparkline'
import type { Notify } from './ui'

const STATUS: Record<DevStatus, { tone: string; label: string }> = {
  STARTING: { tone: 'warn', label: 'starting' },
  RUNNING: { tone: 'ok', label: 'running' },
  STOPPED: { tone: 'idle', label: 'stopped' },
  FAILED: { tone: 'bad', label: 'failed' },
}
const active = (c: DevConsumer) => c.status === 'RUNNING' || c.status === 'STARTING'
const rate = (r: number) => (r >= 10 ? Math.round(r).toLocaleString('en-US') : r.toFixed(1))

/**
 * Development consumers: start test consumers in a group on a topic, and watch what they read: throughput, lag,
 * latency, rebalances, the last message. Several in one group share its partitions, like real instances.
 */
export default function DevConsumersView({ cluster, notify }: { cluster: Cluster; notify: Notify }) {
  const state = usePoll(api.devConsumers, [], 1000)
  const mine = useMemo(() => (state.data?.consumers ?? []).filter((c) => c.clusterId === cluster.id), [state.data, cluster.id])

  const groups = useMemo(() => {
    const by = new Map<string, DevConsumer[]>()
    for (const c of mine) by.set(`${c.groupId}\u0000${c.topic}`, [...(by.get(`${c.groupId}\u0000${c.topic}`) ?? []), c])
    return [...by.values()]
  }, [mine])

  const running = mine.filter(active)
  const totals = {
    rate: running.reduce((n, c) => n + c.rate, 0),
    consumed: mine.reduce((n, c) => n + c.consumed, 0),
    lag: running.reduce((n, c) => n + (c.lag ?? 0), 0),
  }

  const act = async (fn: () => Promise<unknown>, ok?: string) => {
    try {
      await fn()
      if (ok) notify(ok)
      await state.refresh()
    } catch (e) {
      notify(errorText(e), 'bad')
    }
  }

  if (state.data && !state.data.enabled) {
    return (
      <div className="main">
        <div className="card welcome">
          <h2>Development consumers are off</h2>
          <p>
            They join real consumer groups and commit offsets, so Hawkeye only runs them when asked. <code>make backend</code> and the docker compose
            stack switch them on; elsewhere start Hawkeye with:
          </p>
          <pre className="code">HAWKEYE_DEV_CONSUMERS=true</pre>
        </div>
      </div>
    )
  }

  return (
    <div className="main">
      <StartForm cluster={cluster} onStart={(body, n) => act(async () => {
        for (let i = 0; i < n; i++) await api.startDevConsumer(body)
      }, `Started ${n} consumer${n === 1 ? '' : 's'} in ${body.groupId}`)} />

      <section className="card list">
        <div className="list-head">
          <span className="list-title">Consumers</span>
          <span className="pill">
            <b>running</b> {running.length}
          </span>
          <span className="pill">
            <b>msg/s</b> {rate(totals.rate)}
          </span>
          <span className="pill">
            <b>consumed</b> {count(totals.consumed)}
          </span>
          <span className="pill">
            <b>lag</b> {count(totals.lag)}
          </span>
          <div className="spacer" />
          {mine.some((c) => !active(c)) && (
            <button className="tiny" onClick={() => act(() => Promise.all(mine.filter((c) => !active(c)).map((c) => api.removeDevConsumer(c.id))))}>
              Clear stopped
            </button>
          )}
        </div>
        {state.error && <div className="banner bad">{state.error}</div>}
        <div className="dc-list">
          {groups.length === 0 && state.data && (
            <div className="empty">No consumers yet. Pick a topic on the left and start one; it shows up here with live stats.</div>
          )}
          {groups.map((members) => {
            const first = members[0]
            const live = members.filter(active)
            return (
              <div key={`${first.groupId}/${first.topic}`} className="dc-group">
                <div className="dc-group-head">
                  <span className="strong">{first.groupId}</span>
                  <span className="muted">reads</span>
                  <span className="strong">{first.topic}</span>
                  <span className="muted small">
                    {live.length} of {members.length} running
                  </span>
                  <div className="spacer" />
                  <button
                    className="tiny"
                    title="Start another member of this group: the partitions are shared out again (a rebalance)"
                    onClick={() =>
                      act(
                        () => api.startDevConsumer({ clusterId: cluster.id, topic: first.topic, groupId: first.groupId, offsetReset: first.offsetReset, delayMs: first.delayMs }),
                        `Another consumer joined ${first.groupId}`,
                      )
                    }
                  >
                    + instance
                  </button>
                  {live.length > 0 && (
                    <button className="tiny" onClick={() => act(() => Promise.all(live.map((c) => api.stopDevConsumer(c.id))), `Stopping ${first.groupId}`)}>
                      Stop all
                    </button>
                  )}
                </div>
                {members.map((c) => (
                  <ConsumerCard
                    key={c.id}
                    c={c}
                    onStop={() => act(() => api.stopDevConsumer(c.id))}
                    onStart={() => act(() => api.restartDevConsumer(c.id), `${c.clientId} rejoined ${c.groupId}`)}
                    onRemove={() => act(() => api.removeDevConsumer(c.id))}
                  />
                ))}
              </div>
            )
          })}
        </div>
      </section>
    </div>
  )
}

function StartForm({
  cluster,
  onStart,
}: {
  cluster: Cluster
  onStart: (body: { clusterId: string; topic: string; groupId: string; offsetReset: 'earliest' | 'latest'; delayMs: number }, instances: number) => Promise<void>
}) {
  const topics = usePoll(() => api.topics(cluster.id, false), [cluster.id], 15000)
  const [topic, setTopic] = useState('')
  const [group, setGroup] = useState('')
  const [reset, setReset] = useState<'earliest' | 'latest'>('earliest')
  const [delay, setDelay] = useState(0)
  const [instances, setInstances] = useState(1)
  const [busy, setBusy] = useState(false)
  const chosen = topic || topics.data?.[0]?.name || ''
  const groupId = group || (chosen ? `hawkeye-dev-${chosen}` : '')

  return (
    <section className="card dc-form">
      <div className="list-head">
        <span className="list-title">Start a consumer</span>
      </div>
      <form
        className="form"
        onSubmit={async (e) => {
          e.preventDefault()
          setBusy(true)
          await onStart({ clusterId: cluster.id, topic: chosen, groupId, offsetReset: reset, delayMs: delay }, instances)
          setBusy(false)
        }}
      >
        <label className="field">
          Topic
          <select value={chosen} onChange={(e) => setTopic(e.target.value)}>
            {(topics.data ?? []).map((t) => (
              <option key={t.name} value={t.name}>
                {t.name} ({count(t.messages)})
              </option>
            ))}
          </select>
        </label>
        <label className="field">
          Consumer group
          <input value={groupId} onChange={(e) => setGroup(e.target.value)} placeholder="hawkeye-dev-orders" />
          <span className="hint">Same group: members share the partitions. New group: reads everything again.</span>
        </label>
        <div className="field">
          Start from (new group)
          <div className="segmented">
            {(['earliest', 'latest'] as const).map((r) => (
              <button type="button" key={r} className={reset === r ? 'active' : ''} onClick={() => setReset(r)}>
                {r}
              </button>
            ))}
          </div>
        </div>
        <div className="field-row">
          <label className="field">
            Delay per message
            <input type="number" min={0} max={10000} step={10} value={delay} onChange={(e) => setDelay(Math.max(0, Math.min(10000, Number(e.target.value))))} />
            <span className="hint">ms: a slow consumer, lag grows</span>
          </label>
          <label className="field">
            Instances
            <input type="number" min={1} max={10} value={instances} onChange={(e) => setInstances(Math.max(1, Math.min(10, Number(e.target.value))))} />
            <span className="hint">in the same group</span>
          </label>
        </div>
        {cluster.readOnly && <div className="banner warn" style={{ margin: 0 }}>{cluster.name} is read-only: consumers commit offsets, so they are off here.</div>}
        <button className="primary" disabled={busy || !chosen || !groupId || cluster.readOnly}>
          {busy ? 'Starting…' : instances > 1 ? `▶ Start ${instances} consumers` : '▶ Start consumer'}
        </button>
      </form>
    </section>
  )
}

function ConsumerCard({ c, onStop, onStart, onRemove }: { c: DevConsumer; onStop: () => void; onStart: () => void; onRemove: () => void }) {
  const s = STATUS[c.status]
  const on = active(c)
  const stats: [string, string, string?, string?][] = [
    ['consumed', count(c.consumed)],
    ['msg/s', on ? rate(c.rate) : '—'],
    ['lag', c.lag === null ? '—' : count(c.lag), c.lag !== null && c.lag > 0 ? 'warn-text' : undefined],
    ['data', bytes(c.bytes)],
    ['latency avg', c.latencyAvgMs === null ? '—' : fmtMs(c.latencyAvgMs), undefined, c.latencyMaxMs === null ? undefined : `max ${fmtMs(c.latencyMaxMs)}`],
    ['rebalances', String(c.rebalances)],
  ]
  return (
    <div className={`dc-card ${on ? '' : 'off'}`}>
      <div className="dc-head">
        <span className={`dot ${s.tone}`} />
        <span className={`badge ${s.tone}`}>{s.label}</span>
        <span className="strong">{c.clientId}</span>
        <span className="chips">
          {c.partitions.map((p) => (
            <span key={p.partition} className="chip" title={`partition ${p.partition}`}>
              p{p.partition}
            </span>
          ))}
          {on && c.partitions.length === 0 && (
            <span className="muted small">
              {c.rebalances === 0 ? 'waiting for the group to assign partitions…' : 'no partitions: the group has more members than the topic has partitions'}
            </span>
          )}
        </span>
        <div className="spacer" />
        <span className="muted small">
          {c.delayMs > 0 ? `${c.delayMs} ms/msg · ` : ''}started {ago(Date.parse(c.startedAt))}
        </span>
        {on ? (
          <button className="tiny" onClick={onStop} title="Leave the group (it commits first); the stats stay">
            ■ Stop
          </button>
        ) : (
          <button className="tiny" onClick={onStart} title="Rejoin the group with the same client id, from its committed offsets">
            ▶ Start
          </button>
        )}
        <button className="tiny" onClick={onRemove} title={on ? 'Stop it and remove it from the list' : 'Remove it from the list'}>
          ✕ Delete
        </button>
      </div>
      {c.lastError && <div className="banner bad" style={{ margin: '0 0 8px' }}>{c.lastError}</div>}
      <div className="dc-body">
        <div className="dc-stats">
          {stats.map(([k, v, tone, sub]) => (
            <div key={k} title={k === 'latency avg' ? 'Time from the message being produced to being read, over the last 200 messages' : undefined}>
              <span className="dc-k">{k}</span>
              <span className={`dc-v ${tone ?? ''}`}>{v}</span>
              {sub && <span className="dc-sub">{sub}</span>}
            </div>
          ))}
        </div>
        <Sparkline values={c.history} end={c.historyEnd} />
      </div>
      {on && c.partitions.length > 0 && (
        <table className="dc-parts">
          <thead>
            <tr>
              <th>Partition</th>
              <th className="num">Read</th>
              <th className="num">Last offset</th>
              <th className="num">Lag</th>
            </tr>
          </thead>
          <tbody>
            {c.partitions.map((p) => (
              <tr key={p.partition}>
                <td>{p.partition}</td>
                <td className="num">{count(p.consumed)}</td>
                <td className="num">{p.lastOffset ?? '—'}</td>
                <td className={`num ${p.lag ? 'warn-text' : ''}`}>{p.lag === null ? '—' : count(p.lag)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {c.last && (
        <div className="dc-last" title={c.last.value ?? ''}>
          <span className="dc-k">last</span>
          <span className="muted">
            p{c.last.partition}@{c.last.offset}
          </span>
          <span className="key">{c.last.key ?? 'null'}</span>
          <span className="val">{c.last.value ?? 'null'}</span>
        </div>
      )}
    </div>
  )
}

function fmtMs(ms: number) {
  if (ms < 1000) return `${ms} ms`
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)} s`
  return `${Math.round(ms / 60_000)} min`
}
