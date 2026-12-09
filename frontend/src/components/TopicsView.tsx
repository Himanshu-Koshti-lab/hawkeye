import { useEffect, useMemo, useState } from 'react'
import { api, type Cluster, type TopicSummary } from '../api'
import { count } from '../format'
import { readQuery, usePoll, writeQuery } from '../hooks'
import CreateTopicDialog from './CreateTopicDialog'
import TopicPanel from './TopicPanel'
import { Highlight, SearchBox, type Notify } from './ui'

function health(t: TopicSummary) {
  if (t.offline > 0) return <span className="badge bad">{t.offline} offline</span>
  if (t.underReplicated > 0) return <span className="badge warn">{t.underReplicated} under-replicated</span>
  return <span className="badge ok">healthy</span>
}

export default function TopicsView({ cluster, notify, onChange }: { cluster: Cluster; notify: Notify; onChange: () => void }) {
  const [internal, setInternal] = useState(false)
  const [search, setSearch] = useState(() => readQuery('q'))
  const [selected, setSelected] = useState(() => readQuery('t'))
  const [creating, setCreating] = useState(false)
  const topics = usePoll(() => api.topics(cluster.id, internal), [cluster.id, internal], 15000)

  useEffect(() => writeQuery({ t: selected, q: search }), [selected, search])

  const list = useMemo(() => {
    const q = search.trim().toLowerCase()
    return (topics.data ?? []).filter((t) => !q || t.name.toLowerCase().includes(q))
  }, [topics.data, search])
  const max = Math.max(1, ...list.map((t) => t.messages))

  const changed = () => {
    topics.refresh()
    onChange()
  }

  return (
    <div className={`main ${selected ? 'split' : ''}`}>
      <section className="card list">
        <div className="list-head">
          <span className="list-title">Topics</span>
          <SearchBox value={search} onChange={setSearch} placeholder="Find topic…" />
          <label className="toggle hide-split">
            <input type="checkbox" checked={internal} onChange={(e) => setInternal(e.target.checked)} />
            internal
          </label>
          <div className="spacer" />
          <button className="primary" onClick={() => setCreating(true)} disabled={cluster.readOnly} title={cluster.readOnly ? 'Read-only cluster' : 'Create a topic'}>
            + New topic
          </button>
        </div>
        {topics.error && <div className="banner bad">{topics.error}</div>}
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Name</th>
                <th className="num">Partitions</th>
                <th className="num hide-split">RF</th>
                <th className="num">Messages</th>
                <th className="hide-split">Health</th>
              </tr>
            </thead>
            <tbody>
              {list.map((t) => (
                <tr key={t.name} className={`row ${selected === t.name ? 'selected' : ''}`} onClick={() => setSelected(selected === t.name ? '' : t.name)}>
                  <td className="name">
                    <Highlight text={t.name} q={search.trim()} />
                    {t.internal && (
                      <>
                        {' '}
                        <span className="tag">internal</span>
                      </>
                    )}
                  </td>
                  <td className="num">{t.partitions}</td>
                  <td className="num hide-split">{t.replicationFactor}</td>
                  <td className="num">
                    {count(t.messages)}
                    <span className="bar hide-split" style={{ width: Math.round((t.messages / max) * 60) }} />
                  </td>
                  <td className="hide-split">{health(t)}</td>
                </tr>
              ))}
              {!topics.loading && list.length === 0 && (
                <tr>
                  <td colSpan={5} className="empty">
                    {search ? 'No topic matches.' : 'No topics yet: create one with “New topic”.'}
                  </td>
                </tr>
              )}
              {topics.loading && !topics.data && (
                <tr>
                  <td colSpan={5} className="empty">
                    Loading…
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </section>

      {selected && (
        <TopicPanel
          key={selected}
          cluster={cluster}
          name={selected}
          notify={notify}
          onClose={() => setSelected('')}
          onChanged={changed}
          onDeleted={() => {
            setSelected('')
            changed()
          }}
        />
      )}

      {creating && (
        <CreateTopicDialog
          cluster={cluster}
          onClose={() => setCreating(false)}
          onCreated={(name) => {
            notify(`Topic ${name} created`)
            setSelected(name)
            changed()
          }}
        />
      )}
    </div>
  )
}
