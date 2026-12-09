import type { Cluster } from '../api'
import { ThemeSwitch } from '../theme'

export type View = 'topics' | 'brokers' | 'groups' | 'consumers'

interface Props {
  clusters: Cluster[]
  current: string
  /** The current cluster's health from its overview; others are not polled. */
  health: 'ok' | 'warn' | 'bad' | 'none'
  onPick: (id: string) => void
  onAdd: () => void
  view: View
  onView: (v: View) => void
  counts: { topics?: number; brokers?: number }
}

const NAV: { id: View; label: string; glyph: string }[] = [
  { id: 'topics', label: 'Topics', glyph: '≡' },
  { id: 'brokers', label: 'Brokers', glyph: '◫' },
  { id: 'groups', label: 'Consumer groups', glyph: '⧉' },
  { id: 'consumers', label: 'Consumers', glyph: '▷' },
]

/** Left rail: brand, clusters, views, theme. */
export default function Sidebar({ clusters, current, health, onPick, onAdd, view, onView, counts }: Props) {
  return (
    <aside className="sidebar">
      <div className="sb-brand">
        <img src="/favicon.svg" alt="" width={26} height={26} />
        <div>
          <div className="sb-title">Hawkeye</div>
          <div className="sb-sub">Kafka console</div>
        </div>
      </div>

      <div className="sb-section">
        <span>View</span>
      </div>
      <nav className="sb-nav" aria-label="View">
        {NAV.map((n) => (
          <button key={n.id} className={`nav-item ${view === n.id ? 'active' : ''}`} onClick={() => onView(n.id)} disabled={!current}>
            <span className="nav-glyph">{n.glyph}</span>
            <span className="nav-label">{n.label}</span>
            {(n.id === 'topics' || n.id === 'brokers') && <span className="nav-num">{counts[n.id] ?? ''}</span>}
            {n.id === 'consumers' && (
              <span className="tag accent" title="Test consumers for development">
                dev
              </span>
            )}
          </button>
        ))}
      </nav>

      <div className="sb-section">
        <span>Clusters</span>
        <button className="tiny" onClick={onAdd} title="Add a Kafka cluster by its bootstrap servers">
          + Add
        </button>
      </div>
      <nav className="sb-nav grow" aria-label="Clusters">
        {clusters.length === 0 && <div className="muted small" style={{ padding: '6px 10px' }}>None yet</div>}
        {clusters.map((c) => (
          <button key={c.id} className={`nav-item ${c.id === current ? 'active' : ''}`} onClick={() => onPick(c.id)} title={c.bootstrapServers}>
            <span className="nav-glyph">
              <span className={`dot ${c.id === current ? health : 'none'}`} />
            </span>
            <span className="nav-label">
              {c.name}
              <span className="nav-sub">{c.bootstrapServers}</span>
            </span>
            {c.readOnly && <span className="tag">ro</span>}
          </button>
        ))}
      </nav>

      <div className="sb-foot">
        <ThemeSwitch />
      </div>
    </aside>
  )
}
