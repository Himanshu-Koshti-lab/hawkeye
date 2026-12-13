import { useEffect, useState } from 'react'
import { api, type Cluster } from '../api'
import { readQuery, usePoll, writeQuery } from '../hooks'
import MessageBrowser from './MessageBrowser'

/**
 * Browse messages: pick a topic and read it, without going through Topics first. The same browser as the topic
 * panel's Messages tab. The topic is kept in the URL (?tp=).
 */
export default function TopicWorkbench({ cluster }: { cluster: Cluster }) {
  const topics = usePoll(() => api.topics(cluster.id, false), [cluster.id], 15000)
  const [topic, setTopic] = useState(() => readQuery('tp'))
  const list = topics.data ?? []
  const chosen = list.find((t) => t.name === topic) ?? list[0] ?? null

  useEffect(() => {
    writeQuery({ tp: chosen?.name ?? '' })
  }, [chosen?.name])

  return (
    <div className="main">
      <section className="card workbench">
        <div className="toolbar">
          <span className="strong">Browse messages</span>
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
        {chosen && (
          <div className="panel-body">
            <MessageBrowser key={chosen.name} cluster={cluster} topic={chosen.name} partitions={chosen.partitions} />
          </div>
        )}
      </section>
    </div>
  )
}
