import { useEffect, useState } from 'react'
import { api, type Cluster } from '../api'
import { readQuery, usePoll, writeQuery } from '../hooks'
import MessageBrowser from './MessageBrowser'
import ProduceForm from './ProduceForm'
import type { Notify } from './ui'

/**
 * The Producer and Consumer screens of the sidebar: pick a topic, then send to it or read it. The same forms as the
 * topic panel's Produce and Messages tabs, without going through Topics first. The topic is kept in the URL (?tp=).
 */
export default function TopicWorkbench({ cluster, mode, notify }: { cluster: Cluster; mode: 'produce' | 'messages'; notify: Notify }) {
  const topics = usePoll(() => api.topics(cluster.id, false), [cluster.id], 15000)
  const [topic, setTopic] = useState(() => readQuery('tp'))
  const list = topics.data ?? []
  const chosen = list.find((t) => t.name === topic) ?? list[0] ?? null

  useEffect(() => {
    writeQuery({ tp: chosen?.name ?? '' })
  }, [chosen?.name])

  const ro = cluster.readOnly && mode === 'produce'

  return (
    <div className="main">
      <section className="card workbench">
      <div className="toolbar">
        <span className="strong">{mode === 'produce' ? 'Produce messages' : 'Browse messages'}</span>
        <label>
          topic
          <select value={chosen?.name ?? ''} onChange={(e) => setTopic(e.target.value)} disabled={!list.length}>
            {list.map((t) => (
              <option key={t.name} value={t.name}>
                {t.name} · {t.partitions} partition{t.partitions === 1 ? '' : 's'}
              </option>
            ))}
          </select>
        </label>
        {chosen && <span className="faint small">{chosen.messages.toLocaleString()} messages</span>}
      </div>
      {topics.error && <div className="banner bad">{topics.error}</div>}
      {!topics.error && topics.data && !list.length && <div className="empty">No topics yet: create one under Topics.</div>}
      {ro && <div className="banner warn">This cluster is read-only: producing is turned off.</div>}
      {chosen && !ro && (
        <div className="panel-body">
          {mode === 'produce' ? (
            <ProduceForm
              key={chosen.name}
              cluster={cluster}
              topic={chosen.name}
              partitions={chosen.partitions}
              onSent={(n) => {
                notify(`Sent ${n} message${n === 1 ? '' : 's'} to ${chosen.name}`)
                topics.refresh()
              }}
            />
          ) : (
            <MessageBrowser key={chosen.name} cluster={cluster} topic={chosen.name} partitions={chosen.partitions} />
          )}
        </div>
      )}
    </section>
    </div>
  )
}
