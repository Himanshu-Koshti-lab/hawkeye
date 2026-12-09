import { useState } from 'react'
import { api, type Cluster, type ProduceResult } from '../api'
import { prettyJson, errorText } from '../format'


const SAMPLE = '{\n  "id": "{{n}}",\n  "status": "CREATED",\n  "amount": 42.5\n}'

/** Sends a message (or many: "{{n}}" becomes 1..count) with optional key, headers and partition. */
export default function ProduceForm({ cluster, topic, partitions, onSent }: { cluster: Cluster; topic: string; partitions: number; onSent: (n: number) => void }) {
  const [key, setKey] = useState('')
  const [nullKey, setNullKey] = useState(false)
  const [value, setValue] = useState(SAMPLE)
  const [partition, setPartition] = useState<number | null>(null)
  const [headers, setHeaders] = useState<{ key: string; value: string }[]>([])
  const [count, setCount] = useState(1)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [result, setResult] = useState<ProduceResult | null>(null)

  const jsonError = (() => {
    const s = value.trim()
    if (!(s.startsWith('{') || s.startsWith('['))) return null
    try {
      JSON.parse(s.replace(/\{\{n\}\}/g, '1'))
      return null
    } catch (e) {
      return errorText(e)
    }
  })()

  const send = async () => {
    setBusy(true)
    setError(null)
    try {
      const r = await api.produce(cluster.id, topic, {
        key: nullKey || key === '' ? null : key,
        value,
        partition,
        headers: headers.filter((h) => h.key.trim()),
        count,
      })
      setResult(r)
      onSent(r.sent)
    } catch (e) {
      setError(errorText(e))
    } finally {
      setBusy(false)
    }
  }

  if (cluster.readOnly) return <div className="empty">{cluster.name} is read-only: producing is off.</div>

  return (
    <form
      className="form"
      onSubmit={(e) => {
        e.preventDefault()
        send()
      }}
      onKeyDown={(e) => {
        if (e.key === 'Enter' && (e.ctrlKey || e.metaKey)) {
          e.preventDefault()
          send()
        }
      }}
    >
      <div className="field-row">
        <label className="field" style={{ flex: 2 }}>
          <span className="field-label">
            Key <span className="hint">same key → same partition</span>
          </span>
          <input value={key} onChange={(e) => setKey(e.target.value)} placeholder={nullKey ? 'null' : 'order-{{n}}'} disabled={nullKey} />
        </label>
        <label className="field">
          Partition
          <select value={partition ?? ''} onChange={(e) => setPartition(e.target.value === '' ? null : Number(e.target.value))}>
            <option value="">auto (by key)</option>
            {Array.from({ length: partitions }, (_, i) => (
              <option key={i} value={i}>
                {i}
              </option>
            ))}
          </select>
        </label>
        <label className="field">
          Count
          <input type="number" min={1} max={10000} value={count} onChange={(e) => setCount(Math.max(1, Math.min(10000, Number(e.target.value))))} />
        </label>
      </div>
      <label className="toggle">
        <input type="checkbox" checked={nullKey} onChange={(e) => setNullKey(e.target.checked)} />
        no key (null): partitions are picked by the producer
      </label>

      <div className="field">
        <span className="field-label">
          Value
          {jsonError ? <span className="hint warn-text">JSON: {jsonError}</span> : <span className="hint">{'{{n}}'} becomes 1, 2, … with Count &gt; 1</span>}
          <span className="spacer" />
          <button
            type="button"
            className="tiny"
            onClick={() => {
              const p = prettyJson(value.replace(/"\{\{n\}\}"/g, '"__N__"'))
              if (p) setValue(p.replace(/"__N__"/g, '"{{n}}"'))
            }}
            disabled={!!jsonError}
          >
            Format JSON
          </button>
          <button type="button" className="tiny" onClick={() => setValue('')}>
            Clear
          </button>
        </span>
        <textarea rows={10} value={value} onChange={(e) => setValue(e.target.value)} spellCheck={false} />
      </div>

      <div className="field">
        <span className="field-label">
          Headers
          <span className="spacer" />
          <button type="button" className="tiny" onClick={() => setHeaders([...headers, { key: '', value: '' }])}>
            + header
          </button>
        </span>
        <div className="headers-edit">
          {headers.map((h, i) => (
            <div key={i} className="header-row">
              <input placeholder="name" value={h.key} onChange={(e) => setHeaders(headers.map((x, j) => (j === i ? { ...x, key: e.target.value } : x)))} />
              <input placeholder="value" value={h.value} onChange={(e) => setHeaders(headers.map((x, j) => (j === i ? { ...x, value: e.target.value } : x)))} />
              <button type="button" className="icon" onClick={() => setHeaders(headers.filter((_, j) => j !== i))} aria-label="Remove header">
                ✕
              </button>
            </div>
          ))}
        </div>
      </div>

      {error && <div className="banner bad" style={{ margin: 0 }}>{error}</div>}
      <div className="form-actions">
        <button className="primary" disabled={busy}>
          {busy ? 'Sending…' : count > 1 ? `Send ${count} messages` : 'Send message'}
        </button>
        <span className="muted small">Ctrl+Enter</span>
      </div>
      {result && (
        <div className="banner ok" style={{ margin: 0 }}>
          Sent {result.sent} → {result.records.slice(0, 12).map((r) => `p${r.partition}@${r.offset}`).join(', ')}
          {result.sent > 12 ? ', …' : ''}
        </div>
      )}
    </form>
  )
}
