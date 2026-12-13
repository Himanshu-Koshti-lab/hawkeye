import { useEffect, useMemo, useRef, useState } from 'react'
import { api, type Cluster, type ProducerSummary } from '../api'
import { ago, count, time } from '../format'
import { readQuery, usePoll, writeQuery } from '../hooks'
import { Highlight, SearchBox } from './ui'

/** Wrote within this long: shown as active. */
const ACTIVE_MS = 60_000
const rate = (r: number) => (r >= 10 ? Math.round(r).toLocaleString('en-US') : r.toFixed(1))

/**
 * Every producer writing to the cluster, as the partition leaders report them: idempotent and transactional
 * producers (the client default since Kafka 3.0), by producer id, until a day after their last write. Click one for
 * the partitions it writes to.
 */
export default function ProducersView({ cluster }: { cluster: Cluster }) {
  const producers = usePoll(() => api.producers(cluster.id), [cluster.id], 3000)
  const [search, setSearch] = useState('')
  const [selected, setSelected] = useState(() => readQuery('p'))
  useEffect(() => writeQuery({ p: selected }), [selected])
  const { rates, at } = useRates(producers.data)

  const list = useMemo(() => {
    const q = search.trim().toLowerCase()
    return (producers.data ?? []).filter((p) => !q || String(p.producerId).includes(q) || p.topics.some((t) => t.toLowerCase().includes(q)))
  }, [producers.data, search])
  const chosen = (producers.data ?? []).find((p) => String(p.producerId) === selected)

  return (
    <div className={`main ${chosen ? 'split' : ''}`}>
      <section className="card list">
        <div className="list-head">
          <span className="list-title">Producers</span>
          <SearchBox value={search} onChange={setSearch} placeholder="Find producer id or topic…" />
        </div>
        {producers.error && <div className="banner bad">{producers.error}</div>}
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Producer id</th>
                <th className="hide-split">Kind</th>
                <th>Topics</th>
                <th className="num hide-split">Partitions</th>
                <th className="num">msg/s</th>
                <th className="num hide-split">Records</th>
                <th className="num">Last write</th>
              </tr>
            </thead>
            <tbody>
              {list.map((p) => {
                const on = at - p.lastTimestamp < ACTIVE_MS
                const id = String(p.producerId)
                return (
                  <tr key={id} className={`row ${selected === id ? 'selected' : ''}`} onClick={() => setSelected(selected === id ? '' : id)}>
                    <td className="name">
                      <span className={`dot ${on ? 'ok' : 'idle'}`} title={on ? 'Wrote in the last minute' : 'Idle'} /> <Highlight text={id} q={search.trim()} />
                    </td>
                    <td className="hide-split">
                      <Kind p={p} />
                    </td>
                    <td className="muted">{p.topics.join(', ')}</td>
                    <td className="num hide-split">{p.partitions.length}</td>
                    <td className="num">{on && rates[id] !== undefined ? rate(rates[id]) : '—'}</td>
                    <td className="num hide-split">{count(p.records)}</td>
                    <td className="num muted" title={time(p.lastTimestamp)}>
                      {ago(p.lastTimestamp)}
                    </td>
                  </tr>
                )
              })}
              {!producers.loading && list.length === 0 && (
                <tr>
                  <td colSpan={7} className="empty">
                    {search ? 'No producer matches.' : 'No producer has written to this cluster in the last day.'}
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
        <div className="status-line">
          Brokers keep idempotent and transactional producers (the client default since Kafka 3.0) by producer id, for a day after their last write
          (producer.id.expiration.ms). They keep no client id, and producers with enable.idempotence=false are not listed.
        </div>
      </section>
      {chosen && <ProducerPanel key={selected} p={chosen} rate={at - chosen.lastTimestamp < ACTIVE_MS ? rates[selected] : undefined} onClose={() => setSelected('')} />}
    </div>
  )
}

function Kind({ p }: { p: ProducerSummary }) {
  if (p.openTransaction) return <span className="badge warn">in transaction</span>
  return <span className="badge idle">{p.transactional ? 'transactional' : 'idempotent'}</span>
}

function ProducerPanel({ p, rate: r, onClose }: { p: ProducerSummary; rate: number | undefined; onClose: () => void }) {
  return (
    <section className="card panel">
      <div className="panel-head">
        <div className="panel-title">
          <div className="panel-name">
            <span className="n">Producer {p.producerId}</span>
            <Kind p={p} />
          </div>
          <div className="panel-sub">
            <span>
              <b>epoch</b> {p.epoch}
            </span>
            <span>
              <b>partitions</b> {p.partitions.length}
            </span>
            <span>
              <b>records</b> {count(p.records)}
            </span>
            {r !== undefined && (
              <span>
                <b>msg/s</b> {rate(r)}
              </span>
            )}
          </div>
        </div>
        <button className="icon" onClick={onClose} aria-label="Close panel">
          ✕
        </button>
      </div>
      <div className="status-line">
        Records = last sequence + 1 on each partition: what this producer epoch has sent there. Sequences restart when the epoch is bumped (a new
        session of a transactional producer, or after some errors).
      </div>
      <div className="panel-body">
        <table>
          <thead>
            <tr>
              <th>Topic</th>
              <th className="num">Partition</th>
              <th className="num">Records</th>
              <th className="num">Last write</th>
              <th className="num">Open transaction</th>
            </tr>
          </thead>
          <tbody>
            {p.partitions.map((x) => (
              <tr key={`${x.topic}-${x.partition}`}>
                <td className="strong">{x.topic}</td>
                <td className="num">{x.partition}</td>
                <td className="num">{count(x.records)}</td>
                <td className="num muted" title={time(x.lastTimestamp)}>
                  {ago(x.lastTimestamp)}
                </td>
                <td className="num muted">{x.txnStartOffset === null ? '—' : `from offset ${count(x.txnStartOffset)}`}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  )
}

/** Records per second per producer, from the change in records between two polls; at = when the last poll landed. */
function useRates(data: ProducerSummary[] | null | undefined) {
  const prev = useRef<{ at: number; records: Map<string, number> } | null>(null)
  const [state, setState] = useState<{ rates: Record<string, number>; at: number }>({ rates: {}, at: 0 })
  useEffect(() => {
    if (!data) return
    const now = Date.now()
    const records = new Map(data.map((p) => [String(p.producerId), p.records]))
    const last = prev.current
    const next: Record<string, number> = {}
    if (last && now > last.at) {
      const secs = (now - last.at) / 1000
      for (const [id, n] of records) {
        const before = last.records.get(id)
        // A bumped epoch restarts the sequence: no rate for that poll.
        if (before !== undefined && n >= before) next[id] = (n - before) / secs
      }
    }
    setState({ rates: next, at: now })
    prev.current = { at: now, records }
  }, [data])
  return state
}
