import { Fragment, useEffect, useMemo, useState } from 'react'
import { api, type Cluster } from '../api'
import { count } from '../format'
import { readQuery, usePoll, writeQuery } from '../hooks'
import { StateBadge } from './StateBadge'
import { Confirm, Highlight, SearchBox, type Notify } from './ui'

/** Consumer groups and their consumers in one list; click a group for its offsets and lag per partition. */
export default function ConsumersView({ cluster, notify }: { cluster: Cluster; notify: Notify }) {
  const groups = usePoll(() => api.groups(cluster.id), [cluster.id], 10000)
  const [search, setSearch] = useState('')
  const [selected, setSelected] = useState(() => readQuery('g'))
  useEffect(() => writeQuery({ g: selected }), [selected])

  const list = useMemo(() => {
    const q = search.trim().toLowerCase()
    return (groups.data ?? []).filter(
      (g) =>
        !q ||
        g.groupId.toLowerCase().includes(q) ||
        g.topics.some((t) => t.toLowerCase().includes(q)) ||
        g.consumers.some((c) => c.clientId.toLowerCase().includes(q) || c.host.toLowerCase().includes(q)),
    )
  }, [groups.data, search])

  return (
    <div className={`main ${selected ? 'split' : ''}`}>
      <section className="card list">
        <div className="list-head">
          <span className="list-title">Consumers</span>
          <SearchBox value={search} onChange={setSearch} placeholder="Find group, consumer or topic…" />
        </div>
        {groups.error && <div className="banner bad">{groups.error}</div>}
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Group / consumer</th>
                <th>State</th>
                <th className="hide-split">Topics / partitions</th>
                <th className="hide-split">Host</th>
                <th className="num">Lag</th>
              </tr>
            </thead>
            <tbody>
              {list.map((g) => (
                <Fragment key={g.groupId}>
                  <tr className={`row ${selected === g.groupId ? 'selected' : ''}`} onClick={() => setSelected(selected === g.groupId ? '' : g.groupId)}>
                    <td className="name">
                      <Highlight text={g.groupId} q={search.trim()} />
                    </td>
                    <td>
                      <StateBadge state={g.state} />
                    </td>
                    <td className="hide-split muted">{g.topics.join(', ') || '—'}</td>
                    <td className="hide-split" />
                    <td className={`num ${g.lag > 0 ? 'warn-text' : 'ok-text'}`}>{count(g.lag)}</td>
                  </tr>
                  {g.consumers.map((c) => (
                    <tr
                      key={c.memberId}
                      className={`row member ${selected === g.groupId ? 'selected' : ''}`}
                      onClick={() => setSelected(selected === g.groupId ? '' : g.groupId)}
                      title={c.memberId}
                    >
                      <td className="name member-name">
                        <span className="faint">└</span> <Highlight text={c.clientId} q={search.trim()} />
                      </td>
                      <td />
                      <td className="hide-split small muted">{c.partitions.join(', ') || 'no partitions'}</td>
                      <td className="hide-split small muted">{c.host}</td>
                      <td />
                    </tr>
                  ))}
                </Fragment>
              ))}
              {!groups.loading && list.length === 0 && (
                <tr>
                  <td colSpan={5} className="empty">
                    {search ? 'Nothing matches.' : 'No consumer groups on this cluster.'}
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </section>
      {selected && (
        <GroupPanel
          key={selected}
          cluster={cluster}
          groupId={selected}
          notify={notify}
          onClose={() => setSelected('')}
          onChanged={groups.refresh}
        />
      )}
    </div>
  )
}

function GroupPanel({ cluster, groupId, notify, onClose, onChanged }: { cluster: Cluster; groupId: string; notify: Notify; onClose: () => void; onChanged: () => void }) {
  const detail = usePoll(() => api.group(cluster.id, groupId), [cluster.id, groupId], 5000)
  const [dialog, setDialog] = useState<{ kind: 'delete' } | { kind: 'reset'; topic: string; to: 'earliest' | 'latest' } | null>(null)
  const d = detail.data
  const topics = [...new Set((d?.partitions ?? []).map((p) => p.topic))]
  const active = (d?.members.length ?? 0) > 0
  const ro = cluster.readOnly

  return (
    <section className="card panel">
      <div className="panel-head">
        <div className="panel-title">
          <div className="panel-name">
            <span className="n">{groupId}</span>
            {d && <StateBadge state={d.state} />}
          </div>
          {d && (
            <div className="panel-sub">
              <span>
                <b>type</b> {d.type.toLowerCase()}
              </span>
              {d.assignor && (
                <span>
                  <b>assignor</b> {d.assignor}
                </span>
              )}
              <span>
                <b>coordinator</b> {d.coordinator ?? '—'}
              </span>
            </div>
          )}
        </div>
        <div className="actions">
          <button className="danger" disabled={ro || active || !d} title={active ? 'Stop its consumers first' : 'Delete the group and its offsets'} onClick={() => setDialog({ kind: 'delete' })}>
            Delete
          </button>
          <button className="icon" onClick={onClose} aria-label="Close panel">
            ✕
          </button>
        </div>
      </div>
      {detail.error && <div className="banner bad">{detail.error}</div>}
      <div className="panel-body">
        <div className="section">
          <h3>Offsets and lag</h3>
          {topics.map((t) => (
            <div key={t} style={{ marginBottom: 16 }}>
              <div className="toolbar" style={{ padding: '6px 0', border: 'none' }}>
                <span className="strong">{t}</span>
                <div className="spacer" />
                <span className="muted small">reset offsets to</span>
                {(['earliest', 'latest'] as const).map((to) => (
                  <button
                    key={to}
                    className="tiny"
                    disabled={ro || active}
                    title={active ? 'Stop the group’s consumers before resetting' : `Move committed offsets to the ${to} record`}
                    onClick={() => setDialog({ kind: 'reset', topic: t, to })}
                  >
                    {to}
                  </button>
                ))}
              </div>
              <table>
                <thead>
                  <tr>
                    <th className="num">Partition</th>
                    <th className="num">Committed</th>
                    <th className="num">Latest</th>
                    <th className="num">Lag</th>
                    <th>Consumer</th>
                  </tr>
                </thead>
                <tbody>
                  {d!.partitions
                    .filter((p) => p.topic === t)
                    .map((p) => (
                      <tr key={p.partition}>
                        <td className="num">{p.partition}</td>
                        <td className="num">{count(p.committed)}</td>
                        <td className="num">{count(p.latest)}</td>
                        <td className={`num ${p.lag ? 'warn-text' : 'ok-text'}`}>{count(p.lag)}</td>
                        <td className="muted">{p.member ?? '—'}</td>
                      </tr>
                    ))}
                </tbody>
              </table>
            </div>
          ))}
          {d && topics.length === 0 && <div className="muted">No committed offsets.</div>}
        </div>
      </div>

      {dialog?.kind === 'delete' && (
        <Confirm
          title={`Delete group ${groupId}?`}
          action="Delete group"
          typeToConfirm={groupId}
          onClose={() => setDialog(null)}
          onConfirm={async () => {
            await api.deleteGroup(cluster.id, groupId)
            notify(`Group ${groupId} deleted`)
            onChanged()
            onClose()
          }}
        >
          <p>Its committed offsets are deleted. A consumer that joins with this group id later starts by its auto.offset.reset setting.</p>
        </Confirm>
      )}
      {dialog?.kind === 'reset' && (
        <Confirm
          title={`Reset ${groupId} on ${dialog.topic}?`}
          action={`Reset to ${dialog.to}`}
          onClose={() => setDialog(null)}
          onConfirm={async () => {
            await api.resetGroup(cluster.id, groupId, dialog.topic, dialog.to)
            notify(`${groupId} now at the ${dialog.to} offsets of ${dialog.topic}`)
            detail.refresh()
            onChanged()
          }}
        >
          <p>
            {dialog.to === 'earliest'
              ? 'The group will re-read every message still in the topic when its consumers start again.'
              : 'The group skips every message now in the topic and continues with new ones.'}
          </p>
        </Confirm>
      )}
    </section>
  )
}
