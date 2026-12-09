import type { Cluster } from '../api'
import { useEffect, useState } from 'react'
import { ThemeSwitch, ThemeToggle } from '../theme'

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

const KEY = 'hawkeye.sidebar'

function initiallyCollapsed() {
  try {
    return localStorage.getItem(KEY) === 'collapsed'
  } catch {
    return false
  }
}

/** Two letters for a cluster in the collapsed rail: "local" → "LO", "prod-eu" → "PE". */
function initials(name: string) {
  const words = name.split(/[^a-zA-Z0-9]+/).filter(Boolean)
  return (words.length > 1 ? words[0][0] + words[1][0] : name.slice(0, 2)).toUpperCase()
}

/**
 * Left rail: brand, views, clusters, theme. Collapses to an icon rail (button or the [ key); the choice is kept in
 * this browser. Collapsed, every item keeps its name as a tooltip.
 */
export default function Sidebar({ clusters, current, health, onPick, onAdd, view, onView, counts }: Props) {
  const [collapsed, setCollapsed] = useState(initiallyCollapsed)
  const toggle = () =>
    setCollapsed((c) => {
      try {
        localStorage.setItem(KEY, c ? 'expanded' : 'collapsed')
      } catch {
        // storage blocked: the choice lasts for this page only
      }
      return !c
    })

  // "[" toggles, as in many editors; not while typing.
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const t = e.target as HTMLElement
      if (e.key !== '[' || e.ctrlKey || e.metaKey || e.altKey || t.closest('input, textarea, select, [contenteditable]')) return
      toggle()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])

  const tip = (text: string) => (collapsed ? text : undefined)

  return (
    <aside className={`sidebar ${collapsed ? 'collapsed' : ''}`} aria-label="Sidebar">
      <div className="sb-brand">
        <img src="/favicon.svg" alt="Hawkeye" className="sb-logo" width={32} height={32} title={tip('Hawkeye · Kafka console')} />
        <div className="sb-brand-text">
          <div className="sb-title">Hawkeye</div>
          <div className="sb-sub">Kafka console</div>
        </div>
        <button
          className="icon sb-toggle"
          onClick={toggle}
          aria-expanded={!collapsed}
          aria-label={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
          title={`${collapsed ? 'Expand' : 'Collapse'} sidebar  [`}
        >
          <Chevron left={!collapsed} />
        </button>
      </div>

      <div className="sb-section">
        <span>View</span>
      </div>
      <nav className="sb-nav" aria-label="View">
        {NAV.map((n) => (
          <button
            key={n.id}
            className={`nav-item ${view === n.id ? 'active' : ''}`}
            onClick={() => onView(n.id)}
            disabled={!current}
            title={tip(n.id === 'consumers' ? `${n.label} (dev)` : n.label)}
            aria-label={n.label}
          >
            <span className="nav-glyph">{n.glyph}</span>
            <span className="nav-label">{n.label}</span>
            {(n.id === 'topics' || n.id === 'brokers') && <span className="nav-num">{counts[n.id] ?? ''}</span>}
            {n.id === 'consumers' && (
              <span className="tag accent nav-extra" title="Test consumers for development">
                dev
              </span>
            )}
          </button>
        ))}
      </nav>

      <div className="sb-section">
        <span>Clusters</span>
        <button className="tiny" onClick={onAdd} title="Add a Kafka cluster by its bootstrap servers" aria-label="Add cluster">
          {collapsed ? '+' : '+ Add'}
        </button>
      </div>
      <nav className="sb-nav grow" aria-label="Clusters">
        {clusters.length === 0 && <div className="muted small sb-none">None yet</div>}
        {clusters.map((c) => (
          <button
            key={c.id}
            className={`nav-item cluster ${c.id === current ? 'active' : ''}`}
            onClick={() => onPick(c.id)}
            title={collapsed ? `${c.name} · ${c.bootstrapServers}${c.readOnly ? ' · read-only' : ''}` : c.bootstrapServers}
            aria-label={c.name}
          >
            <span className="nav-glyph">
              <span className={`dot ${c.id === current ? health : 'none'}`} />
            </span>
            <span className="cluster-initials" aria-hidden="true">
              {initials(c.name)}
            </span>
            <span className="nav-label">
              {c.name}
              <span className="nav-sub">{c.bootstrapServers}</span>
            </span>
            {c.readOnly && <span className="tag nav-extra">ro</span>}
          </button>
        ))}
      </nav>

      <div className="sb-foot">{collapsed ? <ThemeToggle /> : <ThemeSwitch />}</div>
    </aside>
  )
}

function Chevron({ left }: { left: boolean }) {
  return (
    <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <rect x="3" y="4" width="18" height="16" rx="2.5" />
      <path d="M9 4v16" />
      <path d={left ? 'M16 10l-2 2 2 2' : 'M13 10l2 2-2 2'} />
    </svg>
  )
}
