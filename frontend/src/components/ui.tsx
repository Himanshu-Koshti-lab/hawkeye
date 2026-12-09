import { useEffect, useState, type ReactNode } from 'react'

export type Notify = (message: string, tone?: 'ok' | 'bad') => void

export function Modal({ title, sub, onClose, wide, children }: { title: string; sub?: ReactNode; onClose: () => void; wide?: boolean; children: ReactNode }) {
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => e.key === 'Escape' && onClose()
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onClose])
  return (
    <div className="modal-backdrop" onMouseDown={(e) => e.target === e.currentTarget && onClose()}>
      <div className={`card modal ${wide ? 'wide' : ''}`} role="dialog" aria-modal="true" aria-label={title}>
        <div className="modal-head">
          <div>
            <div className="modal-title">{title}</div>
            {sub && <div className="muted small">{sub}</div>}
          </div>
          <button className="icon" onClick={onClose} aria-label="Close">
            ✕
          </button>
        </div>
        {children}
      </div>
    </div>
  )
}

/**
 * A confirm dialog for destructive actions. With `typeToConfirm`, the button stays off until that text is typed,
 * the same as Red Skull's delete.
 */
export function Confirm({
  title,
  children,
  action,
  typeToConfirm,
  onConfirm,
  onClose,
}: {
  title: string
  children: ReactNode
  action: string
  typeToConfirm?: string
  onConfirm: () => Promise<unknown>
  onClose: () => void
}) {
  const [typed, setTyped] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const ready = !typeToConfirm || typed === typeToConfirm
  const go = async () => {
    setBusy(true)
    setError(null)
    try {
      await onConfirm()
      onClose()
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e))
      setBusy(false)
    }
  }
  return (
    <Modal title={title} onClose={onClose}>
      <div className="modal-body">{children}</div>
      {typeToConfirm && (
        <label className="field">
          <span>
            Type <code>{typeToConfirm}</code> to confirm
          </span>
          <input autoFocus value={typed} onChange={(e) => setTyped(e.target.value)} onKeyDown={(e) => e.key === 'Enter' && ready && go()} />
        </label>
      )}
      {error && <div className="banner bad">{error}</div>}
      <div className="modal-actions">
        <button onClick={onClose}>Cancel</button>
        <button className="danger-solid" disabled={!ready || busy} onClick={go}>
          {busy ? 'Working…' : action}
        </button>
      </div>
    </Modal>
  )
}

export function Toast({ message, tone, onClose }: { message: string; tone: 'ok' | 'bad'; onClose: () => void }) {
  useEffect(() => {
    const id = setTimeout(onClose, tone === 'bad' ? 9000 : 4000)
    return () => clearTimeout(id)
  }, [message, tone, onClose])
  return (
    <div className={`toast ${tone}`} role="status">
      <span className={`dot ${tone}`} />
      <span>{message}</span>
      <button className="icon" onClick={onClose} aria-label="Dismiss">
        ✕
      </button>
    </div>
  )
}

export function SearchBox({ value, onChange, placeholder }: { value: string; onChange: (v: string) => void; placeholder: string }) {
  return (
    <div className="search-box">
      <span className="search-icon">⌕</span>
      <input value={value} onChange={(e) => onChange(e.target.value)} placeholder={placeholder} />
      {value && (
        <button className="icon" onClick={() => onChange('')} aria-label="Clear search">
          ✕
        </button>
      )}
    </div>
  )
}

export function Stat({ label, value, sub, tone = '' }: { label: string; value: ReactNode; sub?: ReactNode; tone?: string }) {
  return (
    <div className={`stat ${tone}`}>
      <span className="stat-label">{label}</span>
      <span className="stat-value">{value}</span>
      {sub !== undefined && <span className="stat-sub">{sub}</span>}
    </div>
  )
}

/** Wraps each case-insensitive match of `q` in <mark>. */
export function Highlight({ text, q }: { text: string; q: string }) {
  if (!q) return <>{text}</>
  const lower = text.toLowerCase()
  const needle = q.toLowerCase()
  const out: ReactNode[] = []
  let i = 0
  let at = lower.indexOf(needle)
  while (at >= 0 && out.length < 200) {
    if (at > i) out.push(text.slice(i, at))
    out.push(<mark key={at}>{text.slice(at, at + needle.length)}</mark>)
    i = at + needle.length
    at = lower.indexOf(needle, i)
  }
  out.push(text.slice(i))
  return <>{out}</>
}

/** Pretty JSON with keys, strings, numbers and literals coloured. Input must already be pretty-printed. */
export function JsonView({ json }: { json: string }) {
  const parts: ReactNode[] = []
  const re = /("(?:\\.|[^"\\])*")(\s*:)?|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)|\b(true|false|null)\b/g
  let last = 0
  let m: RegExpExecArray | null
  let k = 0
  while ((m = re.exec(json))) {
    if (m.index > last) parts.push(json.slice(last, m.index))
    if (m[1]) {
      parts.push(
        <span key={k++} className={m[2] ? 'j-key' : 'j-str'}>
          {m[1]}
        </span>,
      )
      if (m[2]) parts.push(m[2])
    } else if (m[3]) {
      parts.push(
        <span key={k++} className="j-num">
          {m[3]}
        </span>,
      )
    } else {
      parts.push(
        <span key={k++} className="j-lit">
          {m[4]}
        </span>,
      )
    }
    last = re.lastIndex
  }
  parts.push(json.slice(last))
  return <pre className="code">{parts}</pre>
}
