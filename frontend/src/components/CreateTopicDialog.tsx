import { useState } from 'react'
import { api, type Cluster } from '../api'
import { errorText } from '../format'
import {Modal } from './ui'

const RETENTION: [string, string][] = [
  ['1 hour', '3600000'],
  ['1 day', '86400000'],
  ['7 days', '604800000'],
  ['30 days', '2592000000'],
  ['forever', '-1'],
]

export default function CreateTopicDialog({ cluster, onClose, onCreated }: { cluster: Cluster; onClose: () => void; onCreated: (name: string) => void }) {
  const [name, setName] = useState('')
  const [partitions, setPartitions] = useState(3)
  const [rf, setRf] = useState('') // empty: the cluster's default.replication.factor
  const [retention, setRetention] = useState('')
  const [cleanup, setCleanup] = useState('delete')
  const [extra, setExtra] = useState<{ key: string; value: string }[]>([])
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const valid = /^[a-zA-Z0-9._-]+$/.test(name) && name.length <= 249 && partitions >= 1

  const submit = async (e: React.FormEvent) => {
    e.preventDefault()
    setBusy(true)
    setError(null)
    const configs: Record<string, string> = {}
    if (retention) configs['retention.ms'] = retention
    if (cleanup !== 'delete') configs['cleanup.policy'] = cleanup
    for (const x of extra) if (x.key.trim()) configs[x.key.trim()] = x.value
    try {
      await api.createTopic(cluster.id, { name, partitions, replicationFactor: rf ? Number(rf) : null, configs })
      onCreated(name)
      onClose()
    } catch (err) {
      setError(errorText(err))
      setBusy(false)
    }
  }

  return (
    <Modal title="New topic" sub={`on ${cluster.name}`} onClose={onClose} wide>
      <form className="modal-body" onSubmit={submit} style={{ gap: 12 }}>
        <label className="field">
          Name
          <input autoFocus value={name} onChange={(e) => setName(e.target.value)} placeholder="orders.created" />
          {name && !valid && <span className="hint bad-text">Letters, digits, “.”, “_” and “-” only (max 249)</span>}
        </label>
        <div className="field-row">
          <label className="field">
            Partitions
            <input type="number" min={1} max={10000} value={partitions} onChange={(e) => setPartitions(Number(e.target.value))} />
            <span className="hint">Can grow later, never shrink</span>
          </label>
          <label className="field">
            Replication factor
            <input type="number" min={1} max={32} value={rf} onChange={(e) => setRf(e.target.value)} placeholder="cluster default" />
            <span className="hint">At most the number of brokers</span>
          </label>
          <label className="field">
            Cleanup policy
            <select value={cleanup} onChange={(e) => setCleanup(e.target.value)}>
              <option value="delete">delete (by time / size)</option>
              <option value="compact">compact (latest per key)</option>
              <option value="compact,delete">compact,delete</option>
            </select>
          </label>
        </div>
        <div className="field">
          Retention
          <div className="presets">
            <button type="button" className={retention === '' ? 'active' : ''} onClick={() => setRetention('')}>
              cluster default
            </button>
            {RETENTION.map(([label, ms]) => (
              <button type="button" key={ms} className={retention === ms ? 'active' : ''} onClick={() => setRetention(ms)}>
                {label}
              </button>
            ))}
          </div>
        </div>
        <div className="field">
          <span className="field-label">
            Other configs
            <span className="spacer" />
            <button type="button" className="tiny" onClick={() => setExtra([...extra, { key: '', value: '' }])}>
              + config
            </button>
          </span>
          {extra.length === 0 && <span className="hint">e.g. min.insync.replicas, max.message.bytes, compression.type</span>}
          <div className="headers-edit">
            {extra.map((x, i) => (
              <div key={i} className="header-row">
                <input placeholder="name" value={x.key} onChange={(e) => setExtra(extra.map((y, j) => (j === i ? { ...y, key: e.target.value } : y)))} />
                <input placeholder="value" value={x.value} onChange={(e) => setExtra(extra.map((y, j) => (j === i ? { ...y, value: e.target.value } : y)))} />
                <button type="button" className="icon" onClick={() => setExtra(extra.filter((_, j) => j !== i))} aria-label="Remove config">
                  ✕
                </button>
              </div>
            ))}
          </div>
        </div>
        {error && <div className="banner bad">{error}</div>}
        <div className="modal-actions">
          <button type="button" onClick={onClose}>
            Cancel
          </button>
          <button className="primary" disabled={!valid || busy}>
            {busy ? 'Creating…' : 'Create topic'}
          </button>
        </div>
      </form>
    </Modal>
  )
}
