import { useEffect, useMemo, useState } from 'react'
import { api, type Cluster } from '../api'
import { ago, count, errorText } from '../format'
import { readQuery, usePoll, writeQuery } from '../hooks'
import { JsonView, type Notify } from './ui'

/**
 * Generate Events: test events written to a topic by Hawkeye's server, from a preset (card swipes for EDS, …).
 * A stream (N/s, a share built to be rejected) runs per topic until stopped, also with the page closed; "Send one
 * kind" writes N events of one scenario now. Every record carries the header producer: hawkeye-generator.
 */
export default function GenerateView({ cluster, notify }: { cluster: Cluster; notify: Notify }) {
  const gen = usePoll(() => api.generator(cluster.id), [cluster.id], 1000)
  const topics = usePoll(() => api.topics(cluster.id, false), [cluster.id], 15000)
  const g = gen.data
  const [presetId, setPresetId] = useState(() => readQuery('gp'))
  const preset = g?.presets.find((p) => p.id === presetId) ?? g?.presets[0]
  const [topic, setTopic] = useState(() => readQuery('gt'))
  const shownTopic = topic || preset?.defaultTopic || ''
  const stream = g?.streams.find((s) => s.topic === shownTopic)
  const [rate, setRate] = useState(20)
  const [invalid, setInvalid] = useState(20)
  const [n, setN] = useState(1)
  const [busy, setBusy] = useState(false)
  const canWrite = !cluster.readOnly

  useEffect(() => writeQuery({ gp: presetId, gt: topic }), [presetId, topic])

  // Show a running stream's settings (once per stream), not the form's defaults.
  const streamKey = stream ? `${stream.topic}|${stream.startedAt}` : ''
  const [synced, setSynced] = useState('')
  if (streamKey && streamKey !== synced) {
    setSynced(streamKey)
    setRate(stream!.rate)
    setInvalid(stream!.invalidPercent)
  }

  const known = useMemo(() => new Set((topics.data ?? []).map((t) => t.name)), [topics.data])
  const missing = !!topics.data && !!shownTopic && !known.has(shownTopic)

  const act = async (f: () => Promise<unknown>, done: string) => {
    setBusy(true)
    try {
      await f()
      await gen.refresh()
      notify(done)
    } catch (e) {
      notify(errorText(e), 'bad')
    } finally {
      setBusy(false)
    }
  }

  if (gen.error && !g) return <div className="main"><div className="banner bad">{gen.error}</div></div>
  if (!g || !preset) return <div className="main"><div className="muted gen-loading">Loading…</div></div>

  const off = !g.enabled
  const disabled = off || !canWrite || busy || missing || !shownTopic

  return (
    <div className="main gen">
      <div className="gen-page">
        {off && (
          <div className="banner warn">
            Generate Events is off on this server. Start Hawkeye with <code>HAWKEYE_GENERATOR=true</code> (<code>make backend</code> and the kind dev overlay do) to use it.
          </div>
        )}
        {!off && !canWrite && <div className="banner info">Read-only: you can watch the streams, but only an admin can start, stop or send events on a writable cluster.</div>}

        <section className="card">
          <div className="list-head">
            <span className="list-title">Generate Events</span>
            <span className="muted small">{preset.description}</span>
          </div>
          <div className="form gen-setup">
            <div className="field-row">
              <label className="field">
                <span className="field-label">Preset</span>
                <select value={preset.id} onChange={(e) => setPresetId(e.target.value)}>
                  {g.presets.map((p) => (
                    <option key={p.id} value={p.id}>
                      {p.name}
                    </option>
                  ))}
                </select>
              </label>
              <label className="field">
                <span className="field-label">
                  Topic <span className="spacer" /> {topic && topic !== preset.defaultTopic && (
                    <button className="tiny" onClick={() => setTopic('')} title="Back to the preset's topic">
                      {preset.defaultTopic}
                    </button>
                  )}
                </span>
                <input list="gen-topics" value={shownTopic} onChange={(e) => setTopic(e.target.value.trim())} placeholder={preset.defaultTopic} />
                <datalist id="gen-topics">
                  {(topics.data ?? []).map((t) => (
                    <option key={t.name} value={t.name} />
                  ))}
                </datalist>
                {missing && <span className="hint warn-text">No topic {shownTopic} on this cluster: create it under Topics first.</span>}
              </label>
            </div>
          </div>
        </section>

        <div className="gen-grid">
          <section className="card">
            <div className="list-head">
              <span className="list-title">Stream</span>
              <span className="muted small">to {shownTopic || '…'}</span>
              <div className="spacer" />
              {stream ? (
                <span className="badge ok">
                  <span className="live-dot" /> running
                </span>
              ) : (
                <span className="badge idle">stopped</span>
              )}
            </div>
            <div className="form">
              <label className="field">
                <span className="field-label">
                  Events per second <span className="spacer" /> <span className="hint">max {g.maxRate}</span>
                </span>
                <input type="number" min={1} max={g.maxRate} value={rate} onChange={(e) => setRate(Number(e.target.value))} />
                <div className="presets">
                  {[1, 5, 20, 100, 250].map((r) => (
                    <button key={r} className={`tiny ${rate === r ? 'active' : ''}`} onClick={() => setRate(r)}>
                      {r}/s
                    </button>
                  ))}
                </div>
              </label>
              <label className="field">
                <span className="field-label">
                  Built to be rejected <span className="spacer" /> <b className="gen-pct">{invalid}%</b>
                </span>
                <input type="range" min={0} max={100} value={invalid} onChange={(e) => setInvalid(Number(e.target.value))} />
                <span className="hint">A random kind of invalid event each time; the rest are valid (the consumer may still reject them, e.g. a card blocked in EDS).</span>
              </label>
              <div className="form-actions">
                <button
                  className="primary"
                  disabled={disabled || !(rate >= 1)}
                  onClick={() =>
                    act(() => api.startGenerator(cluster.id, { topic: shownTopic, preset: preset.id, rate, invalidPercent: invalid }), stream ? 'Stream restarted' : 'Stream started')
                  }
                >
                  {stream ? '↻ Restart' : '▶ Start'}
                </button>
                <button className="danger" disabled={off || !canWrite || busy || !stream} onClick={() => act(() => api.stopGenerator(cluster.id, shownTopic), 'Stream stopped')}>
                  ■ Stop
                </button>
              </div>
              <div className="kv">
                <span className="k">Sent</span>
                <span className="v">{count(stream?.sent)}</span>
                <span className="k">Failed</span>
                <span className={`v ${stream?.failed ? 'bad-text' : ''}`}>{count(stream?.failed)}</span>
                <span className="k">Started</span>
                <span className="v">{stream ? ago(Date.parse(stream.startedAt)) : '—'}</span>
                {stream?.lastError && (
                  <>
                    <span className="k">Last error</span>
                    <span className="v bad-text">{stream.lastError}</span>
                  </>
                )}
              </div>
            </div>
          </section>

          <section className="card">
            <div className="list-head">
              <span className="list-title">Send one kind</span>
              <span className="muted small">each button writes events of that kind now</span>
              <div className="spacer" />
              <label className="gen-count">
                <span className="muted small">count</span>
                <input type="number" min={1} max={1000} value={n} onChange={(e) => setN(Number(e.target.value))} />
              </label>
            </div>
            <div className="gen-scenarios">
              {preset.scenarios.map((s) => (
                <button
                  key={s.id}
                  className={s.valid ? 'valid' : ''}
                  disabled={disabled || !(n >= 1)}
                  onClick={() => act(() => api.sendEvents(cluster.id, { topic: shownTopic, preset: preset.id, scenario: s.id, count: n }), `Sent ${n} × ${s.label}`)}
                >
                  <span>{s.label}</span>
                  <span className="s">{s.hint}</span>
                </button>
              ))}
            </div>
          </section>
        </div>

        {g.streams.length > 0 && (
          <section className="card">
            <div className="list-head">
              <span className="list-title">Running on this cluster</span>
              <span className="muted small">{g.streams.length} stream{g.streams.length === 1 ? '' : 's'}</span>
            </div>
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Topic</th>
                    <th>Preset</th>
                    <th className="num">Rate</th>
                    <th className="num">Invalid</th>
                    <th className="num">Sent</th>
                    <th className="num">Failed</th>
                    <th className="num">Started</th>
                    <th />
                  </tr>
                </thead>
                <tbody>
                  {g.streams.map((s) => (
                    <tr key={s.topic} className={`row ${s.topic === shownTopic ? 'selected' : ''}`} onClick={() => setTopic(s.topic)}>
                      <td className="name">
                        <span className="live-dot" /> {s.topic}
                      </td>
                      <td>{g.presets.find((p) => p.id === s.preset)?.name ?? s.preset}</td>
                      <td className="num">{s.rate}/s</td>
                      <td className="num">{s.invalidPercent}%</td>
                      <td className="num">{count(s.sent)}</td>
                      <td className={`num ${s.failed ? 'bad-text' : ''}`}>{count(s.failed)}</td>
                      <td className="num">{ago(Date.parse(s.startedAt))}</td>
                      <td className="num">
                        <button
                          className="tiny danger"
                          disabled={!canWrite || busy}
                          onClick={(e) => {
                            e.stopPropagation()
                            act(() => api.stopGenerator(cluster.id, s.topic), `Stopped ${s.topic}`)
                          }}
                        >
                          ■ Stop
                        </button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
        )}

        <section className="card">
          <div className="list-head">
            <span className="list-title">Event format</span>
            <span className="muted small">one {preset.name} event per record (key: a hash of the card number); header producer: hawkeye-generator</span>
          </div>
          <div className="gen-example">
            <JsonView json={preset.example} />
          </div>
        </section>
      </div>
    </div>
  )
}
