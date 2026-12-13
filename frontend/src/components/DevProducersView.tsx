import { useMemo, useState } from 'react'
import { api, type Cluster, type DevProducer, type DevProducerStart, type DevStatus } from '../api'
import { ago, bytes, count, errorText } from '../format'
import { DEFAULT_KEY, DEFAULT_VALUE, producerActive } from '../dev'
import { usePoll } from '../hooks'
import Sparkline from './Sparkline'
import type { Notify } from './ui'

const STATUS: Record<DevStatus, { tone: string; label: string }> = {
  STARTING: { tone: 'warn', label: 'starting' },
  RUNNING: { tone: 'ok', label: 'running' },
  STOPPED: { tone: 'idle', label: 'stopped' },
  FAILED: { tone: 'bad', label: 'failed' },
}
const rate = (r: number) => (r >= 10 ? Math.round(r).toLocaleString('en-US') : r.toFixed(1))

/**
 * Development producers: a steady stream of records to a topic from inside Hawkeye, from a key and value template,
 * until stopped. Each shows what the brokers acknowledged: records, rate, latency, partitions, errors, the last one.
 */
export default function DevProducersView({ cluster, notify }: { cluster: Cluster; notify: Notify }) {
  const state = usePoll(api.devProducers, [], 1000)
  const mine = useMemo(() => (state.data?.producers ?? []).filter((p) => p.clusterId === cluster.id), [state.data, cluster.id])
  const running = mine.filter(producerActive)
  const totals = {
    rate: running.reduce((n, p) => n + p.rate, 0),
    sent: mine.reduce((n, p) => n + p.sent, 0),
    errors: mine.reduce((n, p) => n + p.errors, 0),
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
          <h2>Development producers are off</h2>
          <p>
            They write real records until stopped, so Hawkeye only runs them when asked. <code>make backend</code> and the docker compose stack switch them
            on; elsewhere start Hawkeye with:
          </p>
          <pre className="code">HAWKEYE_DEV_PRODUCERS=true</pre>
        </div>
      </div>
    )
  }

  return (
    <div className="main">
      <StartForm
        cluster={cluster}
        maxRate={state.data?.maxRate ?? 1000}
        onStart={(body, n) =>
          act(async () => {
            for (let i = 0; i < n; i++) await api.startDevProducer(body)
          }, `Started ${n} producer${n === 1 ? '' : 's'} on ${body.topic}`)
        }
      />

      <section className="card list">
        <div className="list-head">
          <span className="list-title">Producers</span>
          <span className="pill">
            <b>running</b> {running.length}
          </span>
          <span className="pill">
            <b>msg/s</b> {rate(totals.rate)}
          </span>
          <span className="pill">
            <b>sent</b> {count(totals.sent)}
          </span>
          {totals.errors > 0 && (
            <span className="pill">
              <b>errors</b> {count(totals.errors)}
            </span>
          )}
          <div className="spacer" />
          {running.length > 0 && (
            <button className="tiny" onClick={() => act(() => Promise.all(running.map((p) => api.stopDevProducer(p.id))), 'Stopping all producers')}>
              Stop all
            </button>
          )}
          {mine.some((p) => !producerActive(p)) && (
            <button className="tiny" onClick={() => act(() => Promise.all(mine.filter((p) => !producerActive(p)).map((p) => api.removeDevProducer(p.id))))}>
              Clear stopped
            </button>
          )}
        </div>
        {state.error && <div className="banner bad">{state.error}</div>}
        <div className="dc-list">
          {mine.length === 0 && state.data && <div className="empty">No producers yet. Pick a topic and a rate on the left; it shows up here with live stats.</div>}
          {mine.map((p) => (
            <ProducerCard
              key={p.id}
              p={p}
              onStop={() => act(() => api.stopDevProducer(p.id))}
              onStart={() => act(() => api.restartDevProducer(p.id), `${p.clientId} started again`)}
              onRemove={() => act(() => api.removeDevProducer(p.id))}
            />
          ))}
        </div>
      </section>
    </div>
  )
}

function StartForm({ cluster, maxRate, onStart }: { cluster: Cluster; maxRate: number; onStart: (body: DevProducerStart, instances: number) => Promise<void> }) {
  const topics = usePoll(() => api.topics(cluster.id, false), [cluster.id], 15000)
  const [topic, setTopic] = useState('')
  const [perSec, setPerSec] = useState(10)
  const [key, setKey] = useState(DEFAULT_KEY)
  const [value, setValue] = useState(DEFAULT_VALUE)
  const [partition, setPartition] = useState<number | null>(null)
  const [instances, setInstances] = useState(1)
  const [busy, setBusy] = useState(false)
  const chosen = topic || topics.data?.[0]?.name || ''
  const parts = topics.data?.find((t) => t.name === chosen)?.partitions ?? 0

  return (
    <section className="card dc-form">
      <div className="list-head">
        <span className="list-title">Start a producer</span>
      </div>
      <form
        className="form"
        onSubmit={async (e) => {
          e.preventDefault()
          setBusy(true)
          await onStart({ clusterId: cluster.id, topic: chosen, rate: perSec, key, value, partition }, instances)
          setBusy(false)
        }}
      >
        <label className="field">
          Topic
          <select
            value={chosen}
            onChange={(e) => {
              setTopic(e.target.value)
              setPartition(null)
            }}
          >
            {(topics.data ?? []).map((t) => (
              <option key={t.name} value={t.name}>
                {t.name} ({t.partitions} partition{t.partitions === 1 ? '' : 's'})
              </option>
            ))}
          </select>
        </label>
        <div className="field-row">
          <label className="field">
            Records per second
            <input type="number" min={1} max={maxRate} value={perSec} onChange={(e) => setPerSec(Math.max(1, Math.min(maxRate, Number(e.target.value))))} />
            <span className="hint">1 to {maxRate}, each</span>
          </label>
          <label className="field">
            Instances
            <input type="number" min={1} max={10} value={instances} onChange={(e) => setInstances(Math.max(1, Math.min(10, Number(e.target.value))))} />
            <span className="hint">each its own client</span>
          </label>
        </div>
        <label className="field">
          Key
          <input value={key} onChange={(e) => setKey(e.target.value)} placeholder="empty: no key" />
          <span className="hint">
            <code>{'{{n}}'}</code> record number, <code>{'{{ts}}'}</code> time, <code>{'{{uuid}}'}</code>. Empty: no key (the client fills one partition at a time).
          </span>
        </label>
        <label className="field">
          Value
          <textarea rows={3} value={value} onChange={(e) => setValue(e.target.value)} />
        </label>
        <label className="field">
          Partition
          <select value={partition ?? ''} onChange={(e) => setPartition(e.target.value === '' ? null : Number(e.target.value))}>
            <option value="">chosen by the key</option>
            {Array.from({ length: parts }, (_, i) => (
              <option key={i} value={i}>
                {i}
              </option>
            ))}
          </select>
        </label>
        {cluster.readOnly && <div className="banner warn" style={{ margin: 0 }}>{cluster.name} is read-only: producers are off here.</div>}
        <button className="primary" disabled={busy || !chosen || cluster.readOnly}>
          {busy ? 'Starting…' : instances > 1 ? `▶ Start ${instances} producers` : '▶ Start producer'}
        </button>
      </form>
    </section>
  )
}

function ProducerCard({ p, onStop, onStart, onRemove }: { p: DevProducer; onStop: () => void; onStart: () => void; onRemove: () => void }) {
  const s = STATUS[p.status]
  const on = producerActive(p)
  const stats: [string, string, string?, string?][] = [
    ['sent', count(p.sent)],
    ['msg/s', on ? rate(p.rate) : '—', undefined, `target ${p.targetRate}/s`],
    ['errors', count(p.errors), p.errors > 0 ? 'warn-text' : undefined],
    ['data', bytes(p.bytes)],
    ['ack latency', p.latencyAvgMs === null ? '—' : `${p.latencyAvgMs} ms`, undefined, p.latencyMaxMs === null ? undefined : `max ${p.latencyMaxMs} ms`],
    ['in flight', count(p.inFlight)],
  ]
  return (
    <div className={`dc-card ${on ? '' : 'off'}`}>
      <div className="dc-head">
        <span className={`dot ${s.tone}`} />
        <span className={`badge ${s.tone}`}>{s.label}</span>
        <span className="strong">{p.clientId}</span>
        <span className="muted">→</span>
        <span className="strong">{p.topic}</span>
        <span className="muted small">{p.partition === null ? (p.key ? 'by key' : 'no key') : `partition ${p.partition}`}</span>
        <div className="spacer" />
        <span className="muted small">started {ago(Date.parse(p.startedAt))}</span>
        {on ? (
          <button className="tiny" onClick={onStop} title="Stop sending; what was sent is flushed first">
            ■ Stop
          </button>
        ) : (
          <button className="tiny" onClick={onStart} title="Start again with the same settings; record numbers carry on">
            ▶ Start
          </button>
        )}
        <button className="tiny" onClick={onRemove} title={on ? 'Stop it and remove it from the list' : 'Remove it from the list'}>
          ✕ Delete
        </button>
      </div>
      {p.lastError && <div className="banner bad" style={{ margin: '0 0 8px' }}>{p.lastError}</div>}
      <div className="dc-body">
        <div className="dc-stats">
          {stats.map(([k, v, tone, sub]) => (
            <div key={k} title={k === 'ack latency' ? 'Send to acknowledgement by all in-sync replicas (acks=all), over the last 200 records' : undefined}>
              <span className="dc-k">{k}</span>
              <span className={`dc-v ${tone ?? ''}`}>{v}</span>
              {sub && <span className="dc-sub">{sub}</span>}
            </div>
          ))}
        </div>
        <Sparkline values={p.history} end={p.historyEnd} />
      </div>
      {p.partitions.length > 0 && (
        <div className="chips">
          {p.partitions.map((x) => (
            <span key={x.partition} className="chip" title={`partition ${x.partition}: ${count(x.sent)} sent, last offset ${x.lastOffset ?? '—'}`}>
              p{x.partition} · {count(x.sent)}
            </span>
          ))}
        </div>
      )}
      {p.last && (
        <div className="dc-last" title={p.last.value}>
          <span className="dc-k">last</span>
          <span className="muted">
            p{p.last.partition}@{p.last.offset}
          </span>
          <span className="key">{p.last.key ?? 'null'}</span>
          <span className="val">{p.last.value}</span>
        </div>
      )}
    </div>
  )
}
