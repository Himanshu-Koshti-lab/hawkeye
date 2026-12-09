import { useState } from 'react'
import { api, type Cluster } from '../api'
import { errorText } from '../format'
import {Modal } from './ui'

/** Adds a cluster; the server checks it answers before saving it. */
export default function AddClusterDialog({ onClose, onAdded }: { onClose: () => void; onAdded: (c: Cluster) => Promise<void> }) {
  const [name, setName] = useState('')
  const [servers, setServers] = useState('')
  const [readOnly, setReadOnly] = useState(false)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const submit = async (e: React.FormEvent) => {
    e.preventDefault()
    setBusy(true)
    setError(null)
    try {
      const c = await api.addCluster(name.trim(), servers.trim(), readOnly)
      await onAdded(c)
      onClose()
    } catch (err) {
      setError(errorText(err))
      setBusy(false)
    }
  }

  return (
    <Modal title="Add cluster" sub="Hawkeye connects with the plain Kafka protocol (no SASL/SSL from the UI)" onClose={onClose}>
      <form className="modal-body" onSubmit={submit} style={{ gap: 12 }}>
        <label className="field">
          Name
          <input autoFocus value={name} onChange={(e) => setName(e.target.value)} placeholder="staging" maxLength={60} required />
        </label>
        <label className="field">
          Bootstrap servers
          <input value={servers} onChange={(e) => setServers(e.target.value)} placeholder="broker-1:9092,broker-2:9092" required />
          <span className="hint">Comma-separated host:port. Clusters with SASL or TLS go in application.yml (hawkeye.clusters[].properties).</span>
        </label>
        <label className="toggle">
          <input type="checkbox" checked={readOnly} onChange={(e) => setReadOnly(e.target.checked)} />
          Read-only: browse only, no create, delete, produce or config changes
        </label>
        {error && <div className="banner bad">{error}</div>}
        <div className="modal-actions">
          <button type="button" onClick={onClose}>
            Cancel
          </button>
          <button className="primary" disabled={busy || !name.trim() || !servers.trim()}>
            {busy ? 'Connecting…' : 'Connect & add'}
          </button>
        </div>
      </form>
    </Modal>
  )
}
