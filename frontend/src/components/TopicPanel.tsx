import { useState } from 'react'
import { api, type Cluster } from '../api'
import { count, errorText } from '../format'
import { readQuery, usePoll, writeQuery } from '../hooks'
import ConfigTable from './ConfigTable'
import Consumers from './Consumers'
import MessageBrowser from './MessageBrowser'
import Partitions from './Partitions'
import ProduceForm from './ProduceForm'
import {Confirm, Modal, type Notify } from './ui'

type Tab = 'messages' | 'produce' | 'partitions' | 'configs' | 'consumers'
const TABS: Tab[] = ['messages', 'produce', 'partitions', 'configs', 'consumers']

interface Props {
  cluster: Cluster
  name: string
  notify: Notify
  onClose: () => void
  onChanged: () => void
  onDeleted: () => void
}

export default function TopicPanel({ cluster, name, notify, onClose, onChanged, onDeleted }: Props) {
  const [tab, setTabState] = useState<Tab>(() => TABS.find((t) => t === readQuery('tab')) ?? 'messages')
  const setTab = (t: Tab) => {
    setTabState(t)
    writeQuery({ tab: t === 'messages' ? '' : t })
  }
  const detail = usePoll(() => api.topic(cluster.id, name), [cluster.id, name], 10000)
  const [dialog, setDialog] = useState<'delete' | 'purge' | 'partitions' | null>(null)
  const d = detail.data
  const ro = cluster.readOnly

  return (
    <section className="card panel">
      <div className="panel-head">
        <div className="panel-title">
          <div className="panel-name">
            <span className="n">{name}</span>
            {d?.internal && <span className="tag">internal</span>}
          </div>
          {d && (
            <div className="panel-sub">
              <span>
                <b>partitions</b> {d.partitions.length}
              </span>
              <span>
                <b>replication</b> {d.replicationFactor}
              </span>
              <span>
                <b>messages</b> {count(d.messages)}
              </span>
              {d.topicId && (
                <span className="hide-narrow">
                  <b>id</b> {d.topicId}
                </span>
              )}
            </div>
          )}
        </div>
        <div className="actions">
          <button onClick={() => setDialog('partitions')} disabled={ro || !d} title="Add partitions">
            + Partitions
          </button>
          <button className="danger" onClick={() => setDialog('purge')} disabled={ro || !d} title="Delete every message, keep the topic">
            Purge
          </button>
          <button className="danger" onClick={() => setDialog('delete')} disabled={ro || !d}>
            Delete
          </button>
          <button className="icon" onClick={onClose} aria-label="Close panel">
            ✕
          </button>
        </div>
      </div>
      <nav className="tabs">
        {TABS.map((t) => (
          <button key={t} className={tab === t ? 'active' : ''} onClick={() => setTab(t)}>
            {t[0].toUpperCase() + t.slice(1)}
          </button>
        ))}
      </nav>
      {detail.error && <div className="banner bad">{detail.error}</div>}
      <div className="panel-body">
        {tab === 'messages' && d && <MessageBrowser cluster={cluster} topic={name} partitions={d.partitions.length} />}
        {tab === 'produce' && d && (
          <ProduceForm
            cluster={cluster}
            topic={name}
            partitions={d.partitions.length}
            onSent={(n) => {
              notify(`Sent ${n} message${n === 1 ? '' : 's'} to ${name}`)
              detail.refresh()
              onChanged()
            }}
          />
        )}
        {tab === 'partitions' && d && <Partitions detail={d} />}
        {tab === 'configs' && (
          <ConfigTable
            key={name}
            load={() => api.topicConfigs(cluster.id, name)}
            save={(k, v) => api.setTopicConfig(cluster.id, name, k, v)}
            editable={(c) => !ro && !c.readOnly}
            notify={notify}
            overrideSource="DYNAMIC_TOPIC_CONFIG"
          />
        )}
        {tab === 'consumers' && <Consumers cluster={cluster} topic={name} />}
      </div>

      {dialog === 'delete' && (
        <Confirm
          title={`Delete topic ${name}?`}
          action="Delete topic"
          typeToConfirm={name}
          onClose={() => setDialog(null)}
          onConfirm={async () => {
            await api.deleteTopic(cluster.id, name)
            notify(`Topic ${name} deleted`)
            onDeleted()
          }}
        >
          <p>
            The topic and all its <b>{count(d?.messages ?? 0)}</b> messages are deleted on every broker. Consumer groups keep their offsets for it
            until they are removed. This cannot be undone.
          </p>
        </Confirm>
      )}
      {dialog === 'purge' && (
        <Confirm
          title={`Purge ${name}?`}
          action="Purge messages"
          typeToConfirm={name}
          onClose={() => setDialog(null)}
          onConfirm={async () => {
            await api.purge(cluster.id, name)
            notify(`All messages in ${name} deleted`)
            detail.refresh()
            onChanged()
          }}
        >
          <p>
            Every message now in the topic is deleted (records before each partition's latest offset). The topic, its partitions and configs stay;
            offsets keep counting from where they are.
          </p>
        </Confirm>
      )}
      {dialog === 'partitions' && d && (
        <AddPartitions
          current={d.partitions.length}
          onClose={() => setDialog(null)}
          onSave={async (n) => {
            await api.addPartitions(cluster.id, name, n)
            notify(`${name} now has ${n} partitions`)
            detail.refresh()
            onChanged()
          }}
        />
      )}
    </section>
  )
}

function AddPartitions({ current, onClose, onSave }: { current: number; onClose: () => void; onSave: (n: number) => Promise<void> }) {
  const [n, setN] = useState(current + 1)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)
  return (
    <Modal title="Add partitions" sub={`now ${current}`} onClose={onClose}>
      <div className="modal-body">
        <p>Kafka can only add partitions. Records with a key may go to a different partition afterwards, so per-key order breaks across the change.</p>
        <label className="field">
          New partition count
          <input type="number" min={current + 1} max={10000} value={n} onChange={(e) => setN(Number(e.target.value))} autoFocus />
        </label>
      </div>
      {error && <div className="banner bad">{error}</div>}
      <div className="modal-actions">
        <button onClick={onClose}>Cancel</button>
        <button
          className="primary"
          disabled={busy || n <= current}
          onClick={async () => {
            setBusy(true)
            try {
              await onSave(n)
              onClose()
            } catch (e) {
              setError(errorText(e))
              setBusy(false)
            }
          }}
        >
          Increase to {n}
        </button>
      </div>
    </Modal>
  )
}
