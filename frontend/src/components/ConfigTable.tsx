import { useMemo, useState } from 'react'
import type { ConfigItem } from '../api'
import { duration, errorText } from '../format'
import { usePoll } from '../hooks'
import {Highlight, SearchBox, type Notify } from './ui'

interface Props {
  load: () => Promise<ConfigItem[]>
  /** value null: remove the override (back to the default). */
  save: (name: string, value: string | null) => Promise<unknown>
  editable: (c: ConfigItem) => boolean
  notify: Notify
  /** The source of a value set on this resource itself (DYNAMIC_TOPIC_CONFIG, DYNAMIC_BROKER_CONFIG). */
  overrideSource: string
}

/** Topic or broker configs: search, "overrides only", inline edit and reset. */
export default function ConfigTable({ load, save, editable, notify, overrideSource }: Props) {
  const configs = usePoll(load, [])
  const [q, setQ] = useState('')
  const [onlyOverrides, setOnlyOverrides] = useState(false)
  const [editing, setEditing] = useState<{ name: string; value: string } | null>(null)
  const [busy, setBusy] = useState(false)

  const list = useMemo(() => {
    const needle = q.trim().toLowerCase()
    return (configs.data ?? []).filter(
      (c) => (!onlyOverrides || !c.isDefault) && (!needle || c.name.includes(needle) || (c.value ?? '').toLowerCase().includes(needle)),
    )
  }, [configs.data, q, onlyOverrides])

  const apply = async (name: string, value: string | null) => {
    setBusy(true)
    try {
      await save(name, value)
      notify(value === null ? `${name} reset to default` : `${name} = ${value}`)
      setEditing(null)
      await configs.refresh()
    } catch (e) {
      notify(errorText(e), 'bad')
    } finally {
      setBusy(false)
    }
  }

  return (
    <>
      <div className="toolbar">
        <SearchBox value={q} onChange={setQ} placeholder="Find config…" />
        <label className="toggle">
          <input type="checkbox" checked={onlyOverrides} onChange={(e) => setOnlyOverrides(e.target.checked)} />
          not default only
        </label>
        <div className="spacer" />
        <span className="muted small">{list.length} configs</span>
      </div>
      {configs.error && <div className="banner bad">{configs.error}</div>}
      <div className="table-wrap">
        <table className="cfg-table">
          <thead>
            <tr>
              <th className="c-name">Name</th>
              <th>Value</th>
              <th className="c-src">Source</th>
              <th className="c-act" />
            </tr>
          </thead>
          <tbody>
            {list.map((c) => {
              const isEditing = editing?.name === c.name
              const human = duration(c.name.endsWith('.ms') ? c.value : null)
              return (
                <tr key={c.name}>
                  <td>
                    <div className="cfg-name">
                      <Highlight text={c.name} q={q.trim()} />
                    </div>
                    {c.documentation && <div className="cfg-doc">{c.documentation}</div>}
                  </td>
                  <td>
                    {isEditing ? (
                      <form
                        className="cfg-edit"
                        onSubmit={(e) => {
                          e.preventDefault()
                          apply(c.name, editing.value)
                        }}
                      >
                        <input autoFocus value={editing.value} onChange={(e) => setEditing({ name: c.name, value: e.target.value })} />
                        <button className="primary" disabled={busy}>
                          Save
                        </button>
                        <button type="button" onClick={() => setEditing(null)}>
                          Cancel
                        </button>
                      </form>
                    ) : (
                      <span className={`cfg-value ${c.isDefault ? '' : 'override'}`}>
                        {c.sensitive ? '••••••' : c.value === null ? <span className="faint">null</span> : c.value}
                        {human && <span className="cfg-human">{human}</span>}
                      </span>
                    )}
                  </td>
                  <td>
                    <span className={`src ${c.source === overrideSource ? 'dynamic' : ''}`}>{c.source.replace(/_CONFIG$/, '').toLowerCase()}</span>
                    {c.readOnly && (
                      <>
                        {' '}
                        <span className="tag" title="Static: set in server.properties, needs a broker restart">
                          static
                        </span>
                      </>
                    )}
                  </td>
                  <td className="c-act">
                    {!isEditing && editable(c) && !c.sensitive && (
                      <button className="tiny" onClick={() => setEditing({ name: c.name, value: c.value ?? '' })}>
                        Edit
                      </button>
                    )}{' '}
                    {!isEditing && editable(c) && c.source === overrideSource && (
                      <button className="tiny" disabled={busy} onClick={() => apply(c.name, null)} title="Remove the override">
                        Reset
                      </button>
                    )}
                  </td>
                </tr>
              )
            })}
            {configs.loading && !configs.data && (
              <tr>
                <td colSpan={4} className="empty">
                  Loading…
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </>
  )
}
