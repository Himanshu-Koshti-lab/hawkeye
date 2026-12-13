import type { Cluster } from '../api'
import { useEffect, useRef, useState } from 'react'
import { ThemeSwitch, ThemeToggle } from '../theme'
import type { Me } from '../api'
import SettingsDialog from './SettingsDialog'

export type View = 'flow' | 'messages' | 'topics' | 'brokers' | 'producers' | 'consumers'

interface Props {
  clusters: Cluster[]
  current: string
  /** The current cluster's health from its overview; others are not polled. */
  health: 'ok' | 'warn' | 'bad' | 'none'
  onPick: (id: string) => void
  /** null for viewers: only an ADMIN adds clusters. */
  onAdd: (() => void) | null
  view: View
  onView: (v: View) => void
  /** The signed-in user, shown at the foot with Settings and Sign out. */
  me: Me
  onSignOut: () => void
}

interface NavItem {
  id: View
  label: string
  glyph: string
  hint: string
}

/** Grouped by what a developer is doing: watching Kafka, running it, who writes to it, who reads it. */
const GROUPS: { label: string; items: NavItem[] }[] = [
  {
    label: 'Overview',
    items: [
      { id: 'flow', label: 'Live flow', glyph: '⇶', hint: 'Watch records move: producers → partitions → consumers' },
      { id: 'messages', label: 'Browse messages', glyph: '↧', hint: 'Read or live-tail a topic' },
    ],
  },
  {
    label: 'Kafka management',
    items: [
      { id: 'topics', label: 'Topics', glyph: '≡', hint: 'Create, configure, purge and delete topics' },
      { id: 'brokers', label: 'Brokers', glyph: '◫', hint: 'Brokers, controller and broker configs' },
    ],
  },
  {
    label: 'Producer',
    items: [{ id: 'producers', label: 'Producers', glyph: '↥', hint: 'Every producer writing to the cluster; click one for its partitions' }],
  },
  {
    label: 'Consumer',
    items: [{ id: 'consumers', label: 'Consumers', glyph: '⧉', hint: 'Consumer groups with their consumers and lag; reset or delete a group' }],
  },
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
 * Left rail: brand, cluster switcher, views grouped as Overview / Kafka management / Producer / Consumer, theme. Collapses to an icon rail (button or the [ key); the choice is kept in
 * this browser. Collapsed, every item keeps its name as a tooltip.
 */
export default function Sidebar({ clusters, current, health, onPick, onAdd, view, onView, me, onSignOut }: Props) {
  const [settingsOpen, setSettingsOpen] = useState(false)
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

      <ClusterSwitcher clusters={clusters} current={current} health={health} onPick={onPick} onAdd={onAdd} />

      <div className="sb-groups">
        {GROUPS.map((g) => (
          <div key={g.label} className="sb-group">
            <div className="sb-section">
              <span>{g.label}</span>
            </div>
            <nav className="sb-nav" aria-label={g.label}>
              {g.items.map((n) => (
                <button
                  key={n.id}
                  className={`nav-item ${view === n.id ? 'active' : ''}`}
                  onClick={() => onView(n.id)}
                  disabled={!current}
                  title={collapsed ? `${g.label} · ${n.label}` : n.hint}
                  aria-label={n.label}
                >
                  <span className="nav-glyph">{n.glyph}</span>
                  <span className="nav-label">{n.label}</span>
                  {n.id === 'flow' && <span className="tag accent nav-extra">live</span>}
                </button>
              ))}
            </nav>
          </div>
        ))}
      </div>

      <div className="sb-foot">
        {collapsed ? (
          <>
            <button className="avatar avatar-btn" onClick={() => setSettingsOpen(true)} title={`${me.username} (${me.roles.join(', ')}): Settings`} aria-label="Settings">
              {me.username.slice(0, 1).toUpperCase()}
            </button>
            <ThemeToggle />
            <button className="icon" onClick={onSignOut} title="Sign out" aria-label="Sign out">
              ⏻
            </button>
          </>
        ) : (
          <>
            {me.failedAttemptsSincePrevious > 0 && (
              <button className="sb-alert" onClick={() => setSettingsOpen(true)} title="See the sign-in details">
                ⚠ {me.failedAttemptsSincePrevious} failed sign-in attempt{me.failedAttemptsSincePrevious > 1 ? 's' : ''} before this login
              </button>
            )}
            <div className="sb-user">
              <span className="avatar">{me.username.slice(0, 1).toUpperCase()}</span>
              <div className="sb-user-main">
                <div className="sb-user-name">
                  {me.username}
                  {me.roles.map((r) => (
                    <span key={r} className={`tag ${r === 'ADMIN' ? 'accent' : ''}`}>
                      {r}
                    </span>
                  ))}
                </div>
                <div className="sb-user-cap">{me.admin ? 'Create, delete, produce and change configs' : 'Read-only'}</div>
              </div>
            </div>
            <ThemeSwitch />
            <div className="sb-actions">
              <button onClick={() => setSettingsOpen(true)}>Settings</button>
              <button className="sb-signout" onClick={onSignOut}>
                Sign out
              </button>
            </div>
          </>
        )}
      </div>
      {settingsOpen && <SettingsDialog me={me} onClose={() => setSettingsOpen(false)} onPasswordChanged={() => setSettingsOpen(false)} />}
    </aside>
  )
}

/**
 * The current cluster under the logo; click to switch to another or add one. The list opens in place (the sidebar
 * clips overflow) and closes on a pick, Escape or a click elsewhere.
 */
function ClusterSwitcher({
  clusters,
  current,
  health,
  onPick,
  onAdd,
}: Pick<Props, 'clusters' | 'current' | 'health' | 'onPick' | 'onAdd'>) {
  const [open, setOpen] = useState(false)
  const ref = useRef<HTMLDivElement>(null)
  const active = clusters.find((c) => c.id === current)

  useEffect(() => {
    if (!open) return
    const away = (e: MouseEvent) => !ref.current?.contains(e.target as Node) && setOpen(false)
    const esc = (e: KeyboardEvent) => e.key === 'Escape' && setOpen(false)
    document.addEventListener('mousedown', away)
    document.addEventListener('keydown', esc)
    return () => {
      document.removeEventListener('mousedown', away)
      document.removeEventListener('keydown', esc)
    }
  }, [open])

  return (
    <div className={`sb-cluster ${open ? 'open' : ''}`} ref={ref}>
      <div className="sb-section">
        <span>Cluster</span>
      </div>
      <button
        className="nav-item cluster switcher"
        onClick={() => (clusters.length ? setOpen((o) => !o) : onAdd?.())}
        aria-expanded={open}
        aria-haspopup="listbox"
        title={active ? `${active.name} · ${active.bootstrapServers}${active.readOnly ? ' · read-only' : ''} (click to switch)` : 'Add a cluster'}
      >
        <span className="nav-glyph">
          <span className={`dot ${active ? health : 'none'}`} />
        </span>
        <span className="cluster-initials" aria-hidden="true">
          {active ? initials(active.name) : '+'}
        </span>
        <span className="nav-label">
          {active?.name ?? 'Add a cluster'}
          {active && <span className="nav-sub">{active.bootstrapServers}</span>}
        </span>
        {active?.readOnly && <span className="tag nav-extra">ro</span>}
        {active && <span className="nav-extra caret">{open ? '▴' : '▾'}</span>}
      </button>
      {open && (
        <div className="sb-cluster-list" role="listbox" aria-label="Clusters">
          {clusters.map((c) => (
            <button
              key={c.id}
              role="option"
              aria-selected={c.id === current}
              className={`nav-item cluster ${c.id === current ? 'active' : ''}`}
              onClick={() => {
                onPick(c.id)
                setOpen(false)
              }}
              title={`${c.name} · ${c.bootstrapServers}${c.readOnly ? ' · read-only' : ''}`}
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
          {onAdd && (
            <button
              className="nav-item add-cluster-item"
              onClick={() => {
                setOpen(false)
                onAdd()
              }}
              title="Add a Kafka cluster by its bootstrap servers"
            >
              <span className="nav-glyph">+</span>
              <span className="nav-label">Add cluster</span>
            </button>
          )}
        </div>
      )}
    </div>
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
