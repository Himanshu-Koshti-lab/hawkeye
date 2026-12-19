import { useCallback, useEffect, useRef, useState, type PointerEvent as RPointerEvent } from 'react'
import { api, type Cluster } from '../api'
import { count, errorText } from '../format'
import { usePoll } from '../hooks'
import type { Notify } from './ui'

/**
 * Generate Events, floating on Live flow next to the zoom buttons: start or stop a stream of test events to the topic
 * on screen (N/s, a share built to be rejected), or send N events of one kind. The stream runs on Hawkeye's server
 * until stopped, also with the page closed; every record carries the header producer: hawkeye-generator, so the flow
 * draws it as a producer. Shown only when the server runs with HAWKEYE_GENERATOR=true.
 *
 * It floats over the diagram: drag it by ⠿, resize it from its top-left corner (it is anchored bottom-right, so it
 * grows up and to the left), double-click ⠿ to put it back beside the zoom buttons. Place and size are remembered.
 */
const KEY = 'hawkeye.flowgen'
const GAP = 10
const MIN_W = 300
const MIN_H = 200

/** Distance from the stage's right and bottom edges, and the size set by the user (null = natural). */
interface Place {
  right: number
  bottom: number
  w: number | null
  h: number | null
}

function savedPlace(): Place | null {
  try {
    const p = JSON.parse(localStorage.getItem(KEY) ?? 'null')
    return p && typeof p.right === 'number' && typeof p.bottom === 'number' ? p : null
  } catch {
    return null
  }
}

/** Beside the zoom buttons, as it first appears. */
function dockedPlace(el: HTMLElement | null): Place {
  const zoom = el?.parentElement?.querySelector<HTMLElement>('.flow-zoom')
  return { right: GAP + (zoom?.offsetWidth ?? 110) + 8, bottom: GAP, w: null, h: null }
}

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
  const box = useRef<HTMLDivElement | null>(null)
  const [mounted, setMounted] = useState<HTMLDivElement | null>(null)
  const setBox = useCallback((n: HTMLDivElement | null) => {
    box.current = n
    setMounted(n)
  }, [])
  const [place, setPlace] = useState<Place | null>(savedPlace)
  const [moving, setMoving] = useState(false)
  const shown = place ?? dockedPlace(box.current)

  useEffect(() => {
    try {
      if (place) localStorage.setItem(KEY, JSON.stringify(place))
      else localStorage.removeItem(KEY)
    } catch {
      /* private mode */
    }
  }, [place])

  // Keep it inside the stage when the window (or the stage) gets smaller.
  useEffect(() => {
    const stage = mounted?.parentElement
    if (!mounted || !stage) return
    const ro = new ResizeObserver(() => setPlace((p) => (p ? fit(p, stage, mounted) : p)))
    ro.observe(stage)
    return () => ro.disconnect()
  }, [mounted])

  /** Follow the pointer from a grip: move (drag ⠿) or size (top-left corner). */
  const follow = (e: RPointerEvent<HTMLElement>, kind: 'move' | 'size') => {
    if (e.button !== 0 || !box.current) return
    e.preventDefault()
    e.stopPropagation()
    const el = box.current
    const stage = el.parentElement!
    const start = { x: e.clientX, y: e.clientY, ...shown, w: el.offsetWidth, h: el.offsetHeight }
    const target = e.currentTarget
    target.setPointerCapture(e.pointerId)
    setMoving(true)
    const onMove = (ev: PointerEvent) => {
      const dx = ev.clientX - start.x
      const dy = ev.clientY - start.y
      const next: Place =
        kind === 'move'
          ? { right: start.right - dx, bottom: start.bottom - dy, w: place?.w ?? null, h: place?.h ?? null }
          : { right: start.right, bottom: start.bottom, w: Math.max(MIN_W, start.w - dx), h: open ? Math.max(MIN_H, start.h - dy) : (place?.h ?? null) }
      setPlace(fit(next, stage, el))
    }
    const onUp = () => {
      target.removeEventListener('pointermove', onMove)
      target.removeEventListener('pointerup', onUp)
      target.removeEventListener('pointercancel', onUp)
      setMoving(false)
    }
    target.addEventListener('pointermove', onMove)
    target.addEventListener('pointerup', onUp)
    target.addEventListener('pointercancel', onUp)
  }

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
    <div
      ref={setBox}
      className={`flow-gen ${open ? 'open' : ''} ${moving ? 'moving' : ''} ${open && place?.h ? 'sized' : ''}`}
      style={{ right: shown.right, bottom: shown.bottom, width: shown.w ?? undefined, height: open && shown.h ? shown.h : undefined }}
      onPointerDown={(e) => e.stopPropagation()}
      onDoubleClick={(e) => e.stopPropagation()}
      onWheel={(e) => e.stopPropagation()}
    >
      <span className="flow-gen-size" onPointerDown={(e) => follow(e, 'size')} title="Resize" aria-label="Resize the generator" />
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
        <span
          className="flow-gen-grip"
          onPointerDown={(e) => follow(e, 'move')}
          onDoubleClick={() => setPlace(null)}
          title="Drag to move; double-click to put it back beside zoom"
          aria-label="Move the generator"
        >
          ⠿
        </span>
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
        <span className="spacer" />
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

/** Keep the whole box inside the stage. */
function fit(p: Place, stage: HTMLElement, el: HTMLElement): Place {
  const w = Math.min(p.w ?? el.offsetWidth, stage.clientWidth)
  const h = p.h == null ? el.offsetHeight : Math.min(p.h, stage.clientHeight)
  return {
    right: Math.round(Math.min(Math.max(0, p.right), Math.max(0, stage.clientWidth - w))),
    bottom: Math.round(Math.min(Math.max(0, p.bottom), Math.max(0, stage.clientHeight - h))),
    w: p.w == null ? null : Math.round(w),
    h: p.h == null ? null : Math.round(h),
  }
}
