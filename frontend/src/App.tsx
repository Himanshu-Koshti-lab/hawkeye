import { useCallback, useEffect, useState } from 'react'
import { api, type Cluster } from './api'
import { bytes, count } from './format'
import { readQuery, usePoll, writeQuery } from './hooks'
import AddClusterDialog from './components/AddClusterDialog'
import BrokersView from './components/BrokersView'
import ConsumersView from './components/ConsumersView'
import DevConsumersView from './components/DevConsumersView'
import DevProducersView from './components/DevProducersView'
import FlowView from './components/FlowView'
import ProducersView from './components/ProducersView'
import Sidebar, { type View } from './components/Sidebar'
import TopicWorkbench from './components/TopicWorkbench'
import TopicsView from './components/TopicsView'
import { Confirm, Stat, Toast, type Notify } from './components/ui'

const VIEWS: View[] = ['flow', 'messages', 'topics', 'brokers', 'producers', 'consumers', 'dev-producers', 'dev-consumers']
/** Links from before the Development group still open the right screen. */
const OLD: Record<string, View> = { groups: 'consumers', produce: 'producers' }

function initialView(): View {
  const v = readQuery('v')
  return VIEWS.find((x) => x === v) ?? OLD[v] ?? 'topics'
}

export default function App() {
  const clusters = usePoll(api.clusters, [])
  const [clusterId, setClusterId] = useState(() => readQuery('c'))
  const [view, setView] = useState<View>(initialView)
  const [adding, setAdding] = useState(false)
  const [removing, setRemoving] = useState<Cluster | null>(null)
  const [toast, setToast] = useState<{ message: string; tone: 'ok' | 'bad' } | null>(null)
  const notify: Notify = useCallback((message, tone = 'ok') => setToast({ message, tone }), [])

  const list = clusters.data ?? []
  const cluster = list.find((c) => c.id === clusterId) ?? list[0] ?? null
  const id = cluster?.id ?? ''

  const overview = usePoll(() => (id ? api.overview(id) : Promise.resolve(null)), [id], 10000)

  useEffect(() => {
    writeQuery({ c: id, v: view === 'topics' ? '' : view })
  }, [id, view])

  const pick = (next: string) => {
    if (next === id) return
    // The selected topic / group / broker belong to the old cluster.
    writeQuery({ t: '', g: '', b: '', tp: '' })
    setClusterId(next)
  }

  const o = overview.data
  const unreachable = !!overview.error && !o

  return (
    <div className="shell">
      <Sidebar
        clusters={list}
        current={id}
        health={overview.error ? 'bad' : o ? (o.offline > 0 ? 'bad' : o.underReplicated > 0 ? 'warn' : 'ok') : 'none'}
        onPick={pick}
        onAdd={() => setAdding(true)}
        view={view}
        onView={setView}
      />
      <main className="workspace">
        <header className="topbar">
          <div className="crumbs">
            <h1>{cluster?.name ?? 'No cluster'}</h1>
          </div>
          {cluster && (
            <>
              {o && (
                <span className="pill hide-narrow" title={`Kafka cluster id · bootstrap ${cluster.bootstrapServers}`}>
                  <b>id</b> {o.clusterId}
                </span>
              )}
              {cluster.readOnly && <span className="tag warn">read-only</span>}
            </>
          )}
          <div className="spacer" />
          {cluster?.source === 'user' && (
            <button className="icon" onClick={() => setRemoving(cluster)} title="Remove this cluster from Hawkeye (Kafka is not touched)">
              Remove cluster
            </button>
          )}
          <button onClick={() => overview.refresh()} title="Refresh the cluster overview">
            ↻ Refresh
          </button>
        </header>

        {clusters.error && <div className="banner bad">Cannot reach Hawkeye's server: {clusters.error}</div>}

        {cluster && (
          <section className="stats">
            <Stat label="Brokers" value={o ? o.brokers.length : '—'} sub={o?.controllerId != null ? `controller ${o.controllerId}` : ' '} tone="accent" />
            <Stat label="Topics" value={o ? count(o.topics) : '—'} sub={o ? `+ ${o.internalTopics} internal` : ' '} />
            <Stat label="Partitions" value={o ? count(o.partitions) : '—'} sub=" " />
            <Stat label="Under-replicated" value={o ? o.underReplicated : '—'} sub="ISR < replicas" tone={o && o.underReplicated > 0 ? 'bad' : o ? 'ok' : ''} />
            <Stat label="Offline" value={o ? o.offline : '—'} sub="no leader" tone={o && o.offline > 0 ? 'bad' : o ? 'ok' : ''} />
            <Stat label="Size on disk" value={o ? bytes(o.sizeBytes) : '—'} sub="all replicas" />
          </section>
        )}

        {unreachable && (
          <div className="banner bad">
            Cannot reach <b>{cluster?.name}</b> at {cluster?.bootstrapServers}: {overview.error}
          </div>
        )}

        {!cluster && !clusters.loading && (
          <div className="welcome">
            <h2>No clusters yet</h2>
            <p>Add one with its bootstrap servers, or start the local 3-broker cluster:</p>
            <pre className="code">docker compose up -d kafka-1 kafka-2 kafka-3</pre>
            <div>
              <button className="primary" onClick={() => setAdding(true)}>
                + Add cluster
              </button>
            </div>
          </div>
        )}

        {cluster && !unreachable && view === 'flow' && <FlowView key={id} cluster={cluster} overview={o} notify={notify} />}
        {cluster && !unreachable && view === 'topics' && <TopicsView key={id} cluster={cluster} notify={notify} onChange={overview.refresh} />}
        {cluster && !unreachable && view === 'brokers' && <BrokersView key={id} cluster={cluster} overview={o} notify={notify} />}
        {cluster && !unreachable && view === 'messages' && <TopicWorkbench key={id} cluster={cluster} />}
        {cluster && !unreachable && view === 'producers' && <ProducersView key={id} cluster={cluster} />}
        {cluster && !unreachable && view === 'consumers' && <ConsumersView key={id} cluster={cluster} notify={notify} />}
        {cluster && !unreachable && view === 'dev-producers' && <DevProducersView key={id} cluster={cluster} notify={notify} />}
        {cluster && !unreachable && view === 'dev-consumers' && <DevConsumersView key={id} cluster={cluster} notify={notify} />}
      </main>

      {adding && (
        <AddClusterDialog
          onClose={() => setAdding(false)}
          onAdded={async (c) => {
            await clusters.refresh()
            pick(c.id)
            notify(`Cluster ${c.name} added`)
          }}
        />
      )}
      {removing && (
        <Confirm
          title={`Remove ${removing.name}?`}
          action="Remove"
          onClose={() => setRemoving(null)}
          onConfirm={async () => {
            await api.removeCluster(removing.id)
            await clusters.refresh()
            setClusterId('')
            notify(`Cluster ${removing.name} removed from Hawkeye`)
          }}
        >
          <p>
            Hawkeye forgets <code>{removing.bootstrapServers}</code>. The Kafka cluster, its topics and data are not touched.
          </p>
        </Confirm>
      )}
      {toast && <Toast message={toast.message} tone={toast.tone} onClose={() => setToast(null)} />}
    </div>
  )
}
