import { Fragment, useCallback, useEffect, useRef, useState } from 'react'
import { api, type BrowseMode, type Cluster, type Message } from '../api'
import { bytes, prettyJson, time, errorText } from '../format'
import {Highlight, JsonView } from './ui'

const LIMITS = [20, 50, 100, 200, 500]
const LIVE_MAX = 500

const keyOf = (m: Message) => `${m.partition}:${m.offset}`

/** A datetime-local value (local time) for a Date. */
function localInput(d: Date) {
  const p = (n: number) => String(n).padStart(2, '0')
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}`
}

/**
 * Reads a topic: newest, oldest, from an offset or from a time, optionally searching keys / values / headers.
 * Live mode tails new records over server-sent events.
 */
export default function MessageBrowser({ cluster, topic, partitions }: { cluster: Cluster; topic: string; partitions: number }) {
  const [mode, setMode] = useState<BrowseMode>('latest')
  const [partition, setPartition] = useState<number | null>(null)
  const [offset, setOffset] = useState(0)
  const [from, setFrom] = useState(() => localInput(new Date(Date.now() - 3600_000)))
  const [limit, setLimit] = useState(50)
  const [qInput, setQInput] = useState('')
  const [q, setQ] = useState('')
  const [live, setLive] = useState(false)

  const [messages, setMessages] = useState<Message[]>([])
  const [info, setInfo] = useState<string>('')
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(false)
  const [open, setOpen] = useState<Set<string>>(new Set())
  const [fresh, setFresh] = useState<Set<string>>(new Set())
  const gen = useRef(0)

  const load = useCallback(async () => {
    const my = ++gen.current
    setLoading(true)
    setError(null)
    try {
      const page = await api.browse(cluster.id, topic, {
        mode,
        partition,
        limit,
        offset: mode === 'offset' ? offset : undefined,
        timestamp: mode === 'timestamp' ? new Date(from).getTime() : undefined,
        q: q || undefined,
      })
      if (my !== gen.current) return
      setMessages(page.messages)
      setInfo(
        `${page.messages.length} message${page.messages.length === 1 ? '' : 's'}` +
          (q ? ` matching “${q}” · ${page.scanned.toLocaleString()} scanned` : '') +
          (page.capped ? ' · search limit reached, narrow it with a partition, offset or time' : ''),
      )
    } catch (e) {
      if (my === gen.current) setError(errorText(e))
    } finally {
      if (my === gen.current) setLoading(false)
    }
  }, [cluster.id, topic, mode, partition, limit, offset, from, q])

  // Reload when the query changes (offset and time apply on Enter / Load, not on every keystroke).
  useEffect(() => {
    if (!live) load()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [cluster.id, topic, mode, partition, limit, q, live])

  // Live tail: new records arrive over SSE and go on top.
  useEffect(() => {
    if (!live) return
    setMessages([])
    setInfo('Waiting for new messages…')
    setError(null)
    const es = new EventSource(api.tailUrl(cluster.id, topic, partition))
    let n = 0
    es.addEventListener('message', (ev) => {
      const m = JSON.parse((ev as MessageEvent).data) as Message
      n++
      setInfo(`${n} new message${n === 1 ? '' : 's'} since live started`)
      setMessages((prev) => [m, ...prev].slice(0, LIVE_MAX))
      setFresh((prev) => new Set(prev).add(keyOf(m)))
    })
    es.addEventListener('failure', (ev) => {
      setError(JSON.parse((ev as MessageEvent).data).message)
      es.close()
      setLive(false)
    })
    es.onerror = () => {
      if (es.readyState === EventSource.CLOSED) {
        setError('Live tail closed by the server')
        setLive(false)
      }
    }
    return () => es.close()
  }, [live, cluster.id, topic, partition])

  const toggle = (k: string) =>
    setOpen((prev) => {
      const next = new Set(prev)
      if (next.has(k)) next.delete(k)
      else next.add(k)
      return next
    })

  return (
    <>
      <div className="toolbar">
        <div className="segmented" role="radiogroup" aria-label="Read from">
          {(['latest', 'earliest', 'offset', 'timestamp'] as BrowseMode[]).map((m) => (
            <button key={m} className={mode === m && !live ? 'active' : ''} disabled={live} onClick={() => setMode(m)}>
              {m === 'timestamp' ? 'time' : m}
            </button>
          ))}
        </div>
        <label>
          partition
          <select value={partition ?? ''} onChange={(e) => setPartition(e.target.value === '' ? null : Number(e.target.value))}>
            <option value="">all</option>
            {Array.from({ length: partitions }, (_, i) => (
              <option key={i} value={i}>
                {i}
              </option>
            ))}
          </select>
        </label>
        {mode === 'offset' && !live && (
          <label>
            from offset
            <input type="number" min={0} value={offset} onChange={(e) => setOffset(Number(e.target.value))} onKeyDown={(e) => e.key === 'Enter' && load()} />
          </label>
        )}
        {mode === 'timestamp' && !live && (
          <label>
            from
            <input type="datetime-local" value={from} onChange={(e) => setFrom(e.target.value)} onKeyDown={(e) => e.key === 'Enter' && load()} />
          </label>
        )}
        {!live && (
          <label>
            limit
            <select value={limit} onChange={(e) => setLimit(Number(e.target.value))}>
              {LIMITS.map((l) => (
                <option key={l}>{l}</option>
              ))}
            </select>
          </label>
        )}
        <form
          className="search-box"
          onSubmit={(e) => {
            e.preventDefault()
            setQ(qInput.trim())
          }}
        >
          <span className="search-icon">⌕</span>
          <input value={qInput} onChange={(e) => setQInput(e.target.value)} placeholder="Search key, value, headers… ↵" disabled={live} />
          {q && (
            <button
              type="button"
              className="icon"
              onClick={() => {
                setQInput('')
                setQ('')
              }}
            >
              ✕
            </button>
          )}
        </form>
        <div className="spacer" />
        {!live && (
          <button onClick={load} disabled={loading}>
            {loading ? 'Loading…' : '↻ Load'}
          </button>
        )}
        <button className={live ? 'active' : ''} onClick={() => setLive(!live)} title="Show new messages as they arrive">
          {live ? (
            <>
              <span className="live-dot" /> Live
            </>
          ) : (
            '▶ Live'
          )}
        </button>
      </div>
      <div className="status-line">
        {live && <span className="live-dot" />}
        <span>{info}</span>
        <div className="spacer" />
        {messages.length > 0 && (
          <button className="tiny" onClick={() => setOpen(open.size ? new Set() : new Set(messages.map(keyOf)))}>
            {open.size ? 'Collapse all' : 'Expand all'}
          </button>
        )}
      </div>
      {error && <div className="banner bad">{error}</div>}
      <div className="table-wrap">
        <table className="msg-table">
          <thead>
            <tr>
              <th className="num">P</th>
              <th className="num">Offset</th>
              <th>Time</th>
              <th>Key</th>
              <th>Value</th>
              <th className="num">Size</th>
            </tr>
          </thead>
          <tbody>
            {messages.map((m) => {
              const k = keyOf(m)
              const isOpen = open.has(k)
              return (
                <Fragment key={k}>
                  <tr className={`row ${isOpen ? 'msg-open' : ''} ${fresh.has(k) ? 'fresh' : ''}`} onClick={() => toggle(k)}>
                    <td className="meta num">{m.partition}</td>
                    <td className="meta num">{m.offset}</td>
                    <td className="meta">{time(m.timestamp)}</td>
                    <td className="key">{m.key === null ? <span className="faint">null</span> : <Highlight text={m.key} q={q} />}</td>
                    <td className="val">
                      {m.value === null ? <span className="faint">null (tombstone)</span> : <Highlight text={m.value.slice(0, 400)} q={q} />}
                      {m.valueEncoding === 'base64' && <span className="enc">base64</span>}
                    </td>
                    <td className="meta num">{bytes(m.size)}</td>
                  </tr>
                  {isOpen && (
                    <tr className="msg-detail">
                      <td colSpan={6}>
                        <MessageDetail m={m} />
                      </td>
                    </tr>
                  )}
                </Fragment>
              )
            })}
            {!loading && messages.length === 0 && !live && (
              <tr>
                <td colSpan={6} className="empty">
                  {q ? 'No message matches.' : 'No messages here. Send one from the Produce tab.'}
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </>
  )
}

function MessageDetail({ m }: { m: Message }) {
  const pretty = prettyJson(m.value)
  const [copied, setCopied] = useState(false)
  const copy = async () => {
    await navigator.clipboard?.writeText(m.value ?? '')
    setCopied(true)
    setTimeout(() => setCopied(false), 1200)
  }
  return (
    <div className="msg-detail-inner">
      <div>
        {pretty ? <JsonView json={pretty} /> : <pre className="code">{m.value ?? 'null'}</pre>}
        {m.truncated && <div className="warn-text small" style={{ marginTop: 6 }}>Value cut at 256 KB of {bytes(m.size)}.</div>}
      </div>
      <div className="kv">
        <span className="k">partition</span>
        <span className="v">{m.partition}</span>
        <span className="k">offset</span>
        <span className="v">{m.offset}</span>
        <span className="k">timestamp</span>
        <span className="v">
          {time(m.timestamp)} <span className="faint">({m.timestampType})</span>
        </span>
        <span className="k">key</span>
        <span className="v">
          {m.key ?? <span className="faint">null</span>}
          {m.keyEncoding === 'base64' && <span className="enc">base64</span>}
        </span>
        <span className="k">size</span>
        <span className="v">{bytes(m.size)}</span>
        <span className="k">headers</span>
        <span className="v">{m.headers.length === 0 ? <span className="faint">none</span> : ''}</span>
        {m.headers.map((h, i) => (
          <Fragment key={i}>
            <span className="k" style={{ paddingLeft: 10 }}>
              {h.key}
            </span>
            <span className="v">
              {h.value ?? <span className="faint">null</span>}
              {h.encoding === 'base64' && <span className="enc">base64</span>}
            </span>
          </Fragment>
        ))}
        <span />
        <span>
          <button className="tiny" onClick={copy} disabled={m.value === null}>
            {copied ? 'Copied ✓' : 'Copy value'}
          </button>
        </span>
      </div>
    </div>
  )
}
