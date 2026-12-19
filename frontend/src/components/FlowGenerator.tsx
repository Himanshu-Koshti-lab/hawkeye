import { useState } from 'react'
import { api, type Cluster } from '../api'
import { count, errorText } from '../format'
import { usePoll } from '../hooks'
import type { Notify } from './ui'

/**
 * Generate Events, floating on Live flow next to the zoom buttons: start or stop a stream of test events to the topic
 * on screen (N/s, a share built to be rejected), or send N events of one kind. The stream runs on Hawkeye's server
 * until stopped, also with the page closed; every record carries the header producer: hawkeye-generator, so the flow
 * draws it as a producer. Shown only when the server runs with HAWKEYE_GENERATOR=true.
 */
export default function FlowGenerator({ cluster, topic, notify }: { cluster: Cluster; topic: string; notify: Notify }) {
  const gen = usePoll(() => api.generator(cluster.id), [cluster.id], 2000)
  const g = gen.data
  const preset = g?.presets.find((p) => p.defaultTopic === topic) ?? g?.presets[0]
  const stream = g?.streams.find((s) => s.topic === topic)
  const [open, setOpen] = useState(false)
  const [rate, setRate] = useState(20)
  const [invalid, setInvalid] = useState(20)
  const [n, setN] = useState(1)
  const [busy, setBusy] = useState(false)

  // Show a running stream's settings (once per stream), not the form's defaults.
  const streamKey = stream ? `${stream.topic}|${stream.startedAt}` : ''
  const [synced, setSynced] = useState('')
  if (streamKey && streamKey !== synced) {
    setSynced(streamKey)
    setRate(stream!.rate)
    setInvalid(stream!.invalidPercent)
  }

  if (!g || !g.enabled || !preset || !topic) return null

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

  const canWrite = !cluster.readOnly
  const disabled = !canWrite || busy
  const start = () =>
    act(() => api.startGenerator(cluster.id, { topic, preset: preset.id, rate, invalidPercent: invalid }), stream ? `Stream to ${topic} restarted` : `Stream to ${topic} started`)
  const stop = () => act(() => api.stopGenerator(cluster.id, topic), `Stream to ${topic} stopped`)
  const others = g.streams.filter((s) => s.topic !== topic)

  return (
    <div className={`flow-gen ${open ? 'open' : ''}`} onPointerDown={(e) => e.stopPropagation()} onDoubleClick={(e) => e.stopPropagation()}>
      {open && (
        <div className="flow-gen-panel">
          <div className="flow-gen-head">
            <b>Generate Events</b>
            <span className="muted small">
              {preset.name} → {topic}
            </span>
          </div>
          {!canWrite && <div className="muted small">Read-only cluster: you can watch, not start or send.</div>}
          <label className="flow-gen-row">
            <span className="muted small">Built to be rejected</span>
            <input type="range" min={0} max={100} value={invalid} onChange={(e) => setInvalid(Number(e.target.value))} />
            <b className="flow-gen-pct">{invalid}%</b>
          </label>
          <div className="flow-gen-row">
            <span className="muted small">Send one kind</span>
            <span className="spacer" />
            <span className="muted small">count</span>
            <input className="flow-gen-n" type="number" min={1} max={1000} value={n} onChange={(e) => setN(Number(e.target.value))} />
          </div>
          <div className="flow-gen-kinds">
            {preset.scenarios.map((s) => (
              <button
                key={s.id}
                className={`tiny ${s.valid ? 'valid' : ''}`}
                title={s.hint}
                disabled={disabled || !(n >= 1)}
                onClick={() => act(() => api.sendEvents(cluster.id, { topic, preset: preset.id, scenario: s.id, count: n }), `Sent ${n} × ${s.label}`)}
              >
                {s.label}
              </button>
            ))}
          </div>
          <div className="flow-gen-stats muted small">
            <span>sent {count(stream?.sent)}</span>
            <span className={stream?.failed ? 'bad-text' : ''}>failed {count(stream?.failed)}</span>
            {stream?.lastError && <span className="bad-text" title={stream.lastError}>last error</span>}
          </div>
          {others.length > 0 && (
            <div className="flow-gen-others">
              <span className="muted small">Also running</span>
              {others.map((s) => (
                <span key={s.topic} className="flow-gen-other">
                  <span className="live-dot" /> {s.topic} · {s.rate}/s
                  <button className="tiny danger" disabled={disabled} onClick={() => act(() => api.stopGenerator(cluster.id, s.topic), `Stopped ${s.topic}`)}>
                    ■
                  </button>
                </span>
              ))}
            </div>
          )}
        </div>
      )}

      <div className="flow-gen-bar">
        <button className="icon" onClick={() => setOpen((o) => !o)} title={open ? 'Hide the generator options' : 'Generator options: rejected share, send one kind'} aria-expanded={open}>
          {open ? '▾' : '✦'}
        </button>
        <span className="flow-gen-label" title={`Generate ${preset.name} events to ${topic}`}>
          {stream ? <span className="live-dot" /> : null}
          {stream ? `${count(stream.sent)} sent` : 'Generate'}
        </span>
        <input
          className="flow-gen-rate"
          type="number"
          min={1}
          max={g.maxRate}
          value={rate}
          onChange={(e) => setRate(Number(e.target.value))}
          title={`Events per second (max ${g.maxRate})`}
          aria-label="Events per second"
        />
        <span className="muted small">/s</span>
        {stream && (rate !== stream.rate || invalid !== stream.invalidPercent) ? (
          <button className="tiny primary" disabled={disabled || !(rate >= 1)} onClick={start} title="Restart the stream with the new settings">
            ↻
          </button>
        ) : null}
        {stream ? (
          <button className="tiny danger" disabled={disabled} onClick={stop} title={`Stop the stream to ${topic}`}>
            ■ Stop
          </button>
        ) : (
          <button className="tiny primary" disabled={disabled || !(rate >= 1)} onClick={start} title={`Start a stream of ${preset.name} events to ${topic}`}>
            ▶ Start
          </button>
        )}
      </div>
    </div>
  )
}
