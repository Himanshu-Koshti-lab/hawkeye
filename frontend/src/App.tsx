import { useCallback, useEffect, useState } from 'react'
import { api, AUTH_EXPIRED, auth, type Cluster, type Me } from './api'
import { readQuery, usePoll, writeQuery } from './hooks'
import AddClusterDialog from './components/AddClusterDialog'
import BrokersView from './components/BrokersView'
import ClusterStrip from './components/ClusterStrip'
import ConsumersView from './components/ConsumersView'
import FlowView from './components/FlowView'
import LoginPage from './components/LoginPage'
import GenerateView from './components/GenerateView'
import ProducersView from './components/ProducersView'
import Sidebar, { type View } from './components/Sidebar'
import UserMenu from './components/UserMenu'
import TopicWorkbench from './components/TopicWorkbench'
import TopicsView from './components/TopicsView'
import { Confirm, Toast, type Notify } from './components/ui'

const VIEWS: View[] = ['flow', 'messages', 'topics', 'brokers', 'producers', 'generate', 'consumers']
/** Links to screens that moved or were removed still open something sensible. */
const OLD: Record<string, View> = { groups: 'consumers', produce: 'producers', 'dev-producers': 'producers', 'dev-consumers': 'consumers' }

function initialView(): View {
  const v = readQuery('v')
  return VIEWS.find((x) => x === v) ?? OLD[v] ?? 'topics'
}

/** The console for a signed-in user. */
function Console({ me, onSignOut }: { me: Me; onSignOut: () => void }) {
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
  // Viewers see every cluster as read-only: the screens already disable writes there (the server refuses them too).
  const shown = cluster && !me.admin ? { ...cluster, readOnly: true } : cluster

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
        onAdd={me.admin ? () => setAdding(true) : null}
        view={view}
        onView={setView}
      />
      <main className="workspace">
        {/* One top bar, as in Red Skull: where you are, how the cluster is doing, the actions. */}
        <header className="topbar">
          <div className="crumbs">
            <h1>{cluster?.name ?? 'No cluster'}</h1>
            {cluster?.readOnly && <span className="tag warn">read-only</span>}
          </div>
          {cluster && <ClusterStrip cluster={cluster} o={o} error={overview.error && !o ? overview.error : null} />}
          <div className="spacer" />
          {cluster?.source === 'user' && me.admin && (
            <button className="icon" onClick={() => setRemoving(cluster)} title="Remove this cluster from Hawkeye (Kafka is not touched)">
              Remove cluster
            </button>
          )}
          <button onClick={() => overview.refresh()} title="Refresh the cluster overview">
            ↻ Refresh
          </button>
          <UserMenu me={me} onSignOut={onSignOut} />
        </header>

        {clusters.error && <div className="banner bad">Cannot reach Hawkeye's server: {clusters.error}</div>}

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
              {me.admin ? (
                <button className="primary" onClick={() => setAdding(true)}>
                  + Add cluster
                </button>
              ) : (
                <span className="muted">Ask an ADMIN to add one.</span>
              )}
            </div>
          </div>
        )}

        {cluster && !unreachable && view === 'flow' && <FlowView key={id} cluster={shown!} overview={o} notify={notify} />}
        {cluster && !unreachable && view === 'topics' && <TopicsView key={id} cluster={shown!} notify={notify} onChange={overview.refresh} />}
        {cluster && !unreachable && view === 'brokers' && <BrokersView key={id} cluster={shown!} overview={o} notify={notify} />}
        {cluster && !unreachable && view === 'messages' && <TopicWorkbench key={id} cluster={shown!} />}
        {cluster && !unreachable && view === 'producers' && <ProducersView key={id} cluster={shown!} />}
        {cluster && !unreachable && view === 'generate' && <GenerateView key={id} cluster={shown!} notify={notify} />}
        {cluster && !unreachable && view === 'consumers' && <ConsumersView key={id} cluster={shown!} notify={notify} />}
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

/** Shows the login page until /api/auth/me succeeds, and returns to it whenever the session expires. */
export default function App() {
  const [me, setMe] = useState<Me | null | undefined>(undefined) // undefined = still checking
  const [notice, setNotice] = useState<string | null>(null)

  const loadMe = useCallback(async () => {
    try {
      setMe(await auth.me())
    } catch (e) {
      setMe(null)
      setNotice(`Cannot reach the server: ${e instanceof Error ? e.message : e}`)
    }
  }, [])

  useEffect(() => {
    loadMe()
  }, [loadMe])

  useEffect(() => {
    const onExpired = () => {
      setMe((cur) => {
        if (cur) setNotice('Your session has expired. Please sign in again.')
        return null
      })
    }
    window.addEventListener(AUTH_EXPIRED, onExpired)
    return () => window.removeEventListener(AUTH_EXPIRED, onExpired)
  }, [])

  const signOut = async () => {
    await auth.logout().catch(() => undefined)
    setNotice('You have been signed out.')
    setMe(null)
  }

  if (me === undefined) return <div className="empty">Loading…</div>
  if (me === null)
    return (
      <LoginPage
        notice={notice}
        onSignedIn={() => {
          setNotice(null)
          loadMe()
        }}
      />
    )
  return <Console key={me.username} me={me} onSignOut={signOut} />
}
