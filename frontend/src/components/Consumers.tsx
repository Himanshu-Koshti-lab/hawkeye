import { Fragment, useState } from 'react'
import { api, type Cluster } from '../api'
import { count } from '../format'
import { usePoll } from '../hooks'
import { StateBadge } from './StateBadge'


/** Consumer groups with committed offsets on this topic, and their lag per partition. */
export default function Consumers({ cluster, topic }: { cluster: Cluster; topic: string }) {
  const groups = usePoll(() => api.topicConsumers(cluster.id, topic), [cluster.id, topic], 10000)
  const [open, setOpen] = useState<string | null>(null)
  return (
    <div className="table-wrap">
      {groups.error && <div className="banner bad">{groups.error}</div>}
      <table>
        <thead>
          <tr>
            <th>Group</th>
            <th>State</th>
            <th className="num">Members</th>
            <th className="num">Lag</th>
          </tr>
        </thead>
        <tbody>
          {(groups.data ?? []).map((g) => (
            <Fragment key={g.groupId}>
              <tr className="row" onClick={() => setOpen(open === g.groupId ? null : g.groupId)}>
                <td className="name">
                  {open === g.groupId ? '▾' : '▸'} {g.groupId}
                </td>
                <td><StateBadge state={g.state} /></td>
                <td className="num">{g.members}</td>
                <td className={`num ${g.lag > 0 ? 'warn-text' : 'ok-text'}`}>{count(g.lag)}</td>
              </tr>
              {open === g.groupId &&
                g.partitions.map((p) => (
                  <tr key={`${g.groupId}-${p.partition}`}>
                    <td className="muted" style={{ paddingLeft: 30 }}>
                      partition {p.partition}
                    </td>
                    <td className="muted small">
                      committed {count(p.committed)} / latest {count(p.latest)}
                    </td>
                    <td />
                    <td className="num">{count(p.lag)}</td>
                  </tr>
                ))}
            </Fragment>
          ))}
          {!groups.loading && (groups.data ?? []).length === 0 && (
            <tr>
              <td colSpan={4} className="empty">
                No consumer group has committed offsets on this topic.
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  )
}
