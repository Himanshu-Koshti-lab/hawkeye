import type { ReactNode } from 'react'
import type { Cluster, Overview } from '../api'
import { bytes, count } from '../format'

/** 16px line icons, drawn like the rest of the UI (1.4 stroke). */
const ICONS = {
  // Three linked nodes: the Kafka cluster.
  cluster: (
    <>
      <circle cx="8" cy="3.6" r="1.8" />
      <circle cx="3.6" cy="11.6" r="1.8" />
      <circle cx="12.4" cy="11.6" r="1.8" />
      <path d="M7.1 5.2L4.5 10M8.9 5.2l2.6 4.8M5.4 11.6h5.2" />
    </>
  ),
  brokers: (
    <>
      <rect x="2.5" y="2.5" width="11" height="4.5" rx="1.2" />
      <rect x="2.5" y="9" width="11" height="4.5" rx="1.2" />
      <path d="M5 4.75h.01M5 11.25h.01" />
    </>
  ),
  topics: <path d="M2.5 4h11M2.5 8h11M2.5 12h7" />,
  partitions: (
    <>
      <rect x="2" y="3" width="12" height="10" rx="1.5" />
      <path d="M6 3v10M10 3v10" />
    </>
  ),
  disk: (
    <>
      <ellipse cx="8" cy="4" rx="5.5" ry="2" />
      <path d="M2.5 4v8c0 1.1 2.5 2 5.5 2s5.5-.9 5.5-2V4M2.5 8c0 1.1 2.5 2 5.5 2s5.5-.9 5.5-2" />
    </>
  ),
}

function Icon({ name }: { name: keyof typeof ICONS }) {
  return (
    <svg className="cl-icon" viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" strokeLinejoin="round" aria-hidden>
      {ICONS[name]}
    </svg>
  )
}

/** One item of the strip: icon, number, what it counts, and a short note. */
function Item({ icon, value, label, note, tone, title }: { icon: keyof typeof ICONS; value: ReactNode; label: string; note?: ReactNode; tone?: string; title?: string }) {
  return (
    <div className={`cl-item ${tone ?? ''}`} title={title}>
      <Icon name={icon} />
      <b className="cl-num">{value}</b>
      <span className="cl-label">{label}</span>
      {note && <span className="cl-note">{note}</span>}
    </div>
  )
}

/**
 * The cluster, said once, inside the top bar (as in Red Skull): where it is, then how it is doing, an icon and a
 * number each; the details are in the tooltips.
 */
export default function ClusterStrip({ cluster, o, error }: { cluster: Cluster; o: Overview | null; error: string | null }) {
  const healthy = o ? Math.max(0, o.partitions - o.underReplicated - o.offline) : 0
  const share = (n: number) => (o && o.partitions ? `${(n / o.partitions) * 100}%` : '0')
  const where = `${cluster.name} · ${cluster.bootstrapServers}${o ? `\ncluster id ${o.clusterId}` : ''}${cluster.readOnly ? '\nread-only' : ''}`
  return (
    <div className={`cl-strip ${error ? 'down' : ''}`}>
      <div className="cl-item cl-where" title={error ? `cluster unreachable: ${error}` : where}>
        <span className={`dot small ${error ? 'bad' : o ? (o.offline ? 'bad' : o.underReplicated ? 'warn' : 'ok') : 'idle'}`} />
        <Icon name="cluster" />
        {error ? (
          <span className="bad-text cl-err">unreachable</span>
        ) : o ? (
          <span className="cl-meta">
            <b>KRaft</b>
            {o.controllerId != null && <span>controller {o.controllerId}</span>}
            <span className="cl-id">{o.clusterId}</span>
          </span>
        ) : (
          <span className="muted">…</span>
        )}
      </div>
      {o && (
        <>
          <Item icon="brokers" value={o.brokers.length} label={o.brokers.length === 1 ? 'broker' : 'brokers'} title={o.brokers.map((b) => `${b.id} · ${b.host}:${b.port}`).join('\n')} />
          <Item
            icon="topics"
            value={count(o.topics)}
            label={o.topics === 1 ? 'topic' : 'topics'}
            note={o.internalTopics ? `+${o.internalTopics} internal` : undefined}
            title={`${o.topics} topics, ${o.internalTopics} internal`}
          />
          <Item
            icon="partitions"
            value={count(o.partitions)}
            label="partitions"
            tone={o.offline ? 'bad' : o.underReplicated ? 'warn' : ''}
            title={`${healthy} in sync · ${o.underReplicated} under-replicated (ISR < replicas) · ${o.offline} offline (no leader)`}
            note={
              <>
                <span className="health-bar">
                  <i className="ok" style={{ width: share(healthy) }} />
                  <i className="warn" style={{ width: share(o.underReplicated) }} />
                  <i className="bad" style={{ width: share(o.offline) }} />
                </span>
                {o.offline > 0 && <span className="bad-text">{o.offline} offline</span>}
                {o.underReplicated > 0 && <span className="warn-text">{o.underReplicated} under-replicated</span>}
              </>
            }
          />
          <Item icon="disk" value={bytes(o.sizeBytes)} label="on disk" title="Size on disk, all replicas" />
        </>
      )}
    </div>
  )
}
