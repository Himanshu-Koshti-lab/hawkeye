import { useState } from 'react'
import { api, type Cluster, type ClusterTest } from '../api'
import { errorText } from '../format'
import { Modal } from './ui'

const HOST_PORT = /^(\[[0-9a-fA-F:]+\]|[a-zA-Z0-9._-]+):(\d{1,5})$/

/** The first entry that is not host:port, or null when all are fine. */
function badEntry(servers: string): string | null {
  for (const s of servers.trim().split(/[,\s]+/).filter(Boolean)) {
    const m = HOST_PORT.exec(s)
    if (!m) return `“${s}” is not host:port`
    const port = Number(m[2])
    if (port < 1 || port > 65535) return `“${s}”: the port must be 1–65535`
  }
  return null
}

type Check = { state: 'idle' } | { state: 'busy'; what: 'test' | 'add' } | { state: 'ok'; result: ClusterTest } | { state: 'error'; message: string }

/**
 * Adds a cluster. "Test connection" checks the address first and shows what answered; adding checks it again on the
 * server (format, a broker answers, its advertised addresses are reachable, not added already).
 */
export default function AddClusterDialog({ onClose, onAdded }: { onClose: () => void; onAdded: (c: Cluster) => Promise<void> }) {
  const [name, setName] = useState('')
  const [servers, setServers] = useState('')
  const [readOnly, setReadOnly] = useState(false)
  const [check, setCheck] = useState<Check>({ state: 'idle' })
  const [touched, setTouched] = useState(false)

  const formatError = servers.trim() ? badEntry(servers) : null
  const busy = check.state === 'busy'
  const canTest = !!servers.trim() && !formatError && !busy
  const canAdd = canTest && !!name.trim()

  // A test result is about the address it tested: editing the address makes it stale.
  const editServers = (v: string) => {
    setServers(v)
    if (check.state !== 'busy') setCheck({ state: 'idle' })
  }

  const test = async () => {
    setCheck({ state: 'busy', what: 'test' })
    try {
      const result = await api.testCluster(servers)
      setCheck({ state: 'ok', result })
      // A name to start from, when none is given: the first broker's host ("kafka-1" → "kafka").
      if (!name.trim()) setName(result.brokers[0]?.split(':')[0].replace(/[-_.]?\d+$/, '') || '')
    } catch (e) {
      setCheck({ state: 'error', message: errorText(e) })
    }
  }

  const add = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!canAdd) return
    setCheck({ state: 'busy', what: 'add' })
    try {
      const c = await api.addCluster(name.trim(), servers, readOnly)
      await onAdded(c)
      onClose()
    } catch (err) {
      setCheck({ state: 'error', message: errorText(err) })
    }
  }

  return (
    <Modal title="Add cluster" sub="Connect Hawkeye to a Kafka cluster" onClose={onClose} wide>
      <form className="modal-body add-cluster" onSubmit={add}>
        <label className="field">
          Bootstrap servers
          <input
            autoFocus
            value={servers}
            onChange={(e) => editServers(e.target.value)}
            onBlur={() => setTouched(true)}
            placeholder="kafka-1:9092,kafka-2:9092"
            aria-invalid={!!formatError}
            spellCheck={false}
          />
          {formatError && touched ? (
            <span className="hint bad-text">{formatError}</span>
          ) : (
            <span className="hint">One or more host:port, separated by commas. One reachable broker is enough to find the rest.</span>
          )}
        </label>

        <label className="field">
          Name
          <input value={name} onChange={(e) => setName(e.target.value)} placeholder="staging" maxLength={60} />
          <span className="hint">Shown in the sidebar. Filled in from the broker's host after a test, if empty.</span>
        </label>

        <label className="toggle wrap">
          <input type="checkbox" checked={readOnly} onChange={(e) => setReadOnly(e.target.checked)} />
          <span>
            <b>Read-only</b>
            <span className="hint-line">Browse only: no create, delete, produce, config changes or test consumers. Use it for shared clusters.</span>
          </span>
        </label>

        {check.state === 'busy' && <div className="banner info">{check.what === 'test' ? 'Testing' : 'Checking and adding'}… this can take up to 8 s if nothing answers.</div>}
        {check.state === 'ok' && (
          <div className="banner ok test-result">
            <div className="strong">✓ Connected</div>
            <div className="kv">
              <span className="k">cluster id</span>
              <span className="v">{check.result.clusterId}</span>
              <span className="k">brokers</span>
              <span className="v">
                {check.result.brokers.length}: {check.result.brokers.join(', ')}
              </span>
              <span className="k">topics</span>
              <span className="v">{check.result.topics}</span>
            </div>
          </div>
        )}
        {check.state === 'error' && (
          <div className="banner bad" role="alert">
            {check.message}
          </div>
        )}

        <p className="faint small" style={{ margin: 0 }}>
          The plain Kafka protocol only. Clusters that need SASL or TLS go in <code>application.yml</code> (<code>hawkeye.clusters[].properties</code>).
        </p>

        <div className="modal-actions">
          <button type="button" onClick={onClose}>
            Cancel
          </button>
          <div className="spacer" />
          <button type="button" onClick={test} disabled={!canTest}>
            {check.state === 'busy' && check.what === 'test' ? 'Testing…' : 'Test connection'}
          </button>
          <button className="primary" disabled={!canAdd} title={!name.trim() ? 'Give it a name' : undefined}>
            {check.state === 'busy' && check.what === 'add' ? 'Adding…' : 'Add cluster'}
          </button>
        </div>
      </form>
    </Modal>
  )
}
