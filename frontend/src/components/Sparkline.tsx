import { useState } from 'react'

const W = 600
const H = 64
const PAD = 3

/**
 * Messages per second over the last 60 seconds: one series, 2px line over a soft area, a baseline, the peak named.
 * Hover shows the second and its count. `end` is the epoch second just after the last value.
 */
export default function Sparkline({ values, end }: { values: number[]; end: number }) {
  const [hover, setHover] = useState<number | null>(null)
  const max = Math.max(1, ...values)
  const step = (W - PAD * 2) / Math.max(1, values.length - 1)
  const x = (i: number) => PAD + i * step
  const y = (v: number) => H - PAD - (v / max) * (H - PAD * 2)
  const line = values.map((v, i) => `${i ? 'L' : 'M'}${x(i).toFixed(1)},${y(v).toFixed(1)}`).join('')
  const area = `${line}L${x(values.length - 1)},${H - PAD}L${x(0)},${H - PAD}Z`
  const at = (sec: number) => new Date(sec * 1000).toLocaleTimeString([], { hour12: false })

  return (
    <div className="spark">
      <div className="spark-head">
        <span>Messages / second, last 60 s</span>
        <span>
          {hover === null ? (
            <>peak {Math.max(0, ...values)}/s</>
          ) : (
            <b>
              {values[hover]} msg · {at(end - values.length + hover)}
            </b>
          )}
        </span>
      </div>
      <svg
        viewBox={`0 0 ${W} ${H}`}
        preserveAspectRatio="none"
        role="img"
        aria-label={`Messages per second over the last minute, peak ${Math.max(0, ...values)}`}
        onMouseMove={(e) => {
          const r = e.currentTarget.getBoundingClientRect()
          const i = Math.round((((e.clientX - r.left) / r.width) * W - PAD) / step)
          setHover(Math.max(0, Math.min(values.length - 1, i)))
        }}
        onMouseLeave={() => setHover(null)}
      >
        <line x1={0} x2={W} y1={H - PAD} y2={H - PAD} className="spark-base" vectorEffect="non-scaling-stroke" />
        <path d={area} className="spark-area" />
        <path d={line} className="spark-line" vectorEffect="non-scaling-stroke" />
        {hover !== null && (
          <>
            <line x1={x(hover)} x2={x(hover)} y1={0} y2={H} className="spark-cross" vectorEffect="non-scaling-stroke" />
            <circle cx={x(hover)} cy={y(values[hover])} r={3.5} className="spark-dot" vectorEffect="non-scaling-stroke" />
          </>
        )}
      </svg>
    </div>
  )
}
