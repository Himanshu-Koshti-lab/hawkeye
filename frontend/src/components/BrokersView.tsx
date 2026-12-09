import { useEffect, useState } from 'react'
import { api, type Cluster, type Overview } from '../api'
import { bytes } from '../format'
import { readQuery, writeQuery } from '../hooks'
import ConfigTable from './ConfigTable'
import type { Notify } from './ui'

/** Brokers with their partition load and disk use; a broker's configs (dynamic ones editable) in the panel. */
export default function BrokersView({ cluster, overview, notify }: { cluster: Cluster; overview: Overview | null; notify: Notify }) {
  const [selected, setSelected] = useState<number | null>(() => (readQuery('b') === '' ? null : Number(readQuery('b'))))
  useEffect(() => writeQuery({ b: selected === null ? '' : String(selected) }), [selected])
  const brokers = overview?.brokers ?? []
  const maxLeaders = Math.max(1, ...brokers.map((b) => b.leaderPartitions))
  const broker = brokers.find((b) => b.id === selected)

  return (
    <div className={`main ${broker ? 'split' : ''}`}>
      <section className="card list">
        <div className="list-head">
          <span className="list-title">Brokers</span>
          <span className="muted small">{brokers.length} online</span>
        </div>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th className="num">ID</th>
                <th>Address</th>
                <th className="hide-split">Rack</th>
                <th className="num">Leaders</th>
                <th className="num hide-split">Replicas</th>
                <th className="num">Disk</th>
              </tr>
            </thead>
            <tbody>
              {brokers.map((b) => (
                <tr key={b.id} className={`row ${selected === b.id ? 'selected' : ''}`} onClick={() => setSelected(selected === b.id ? null : b.id)}>
                  <td className="num strong">{b.id}</td>
                  <td className="name">
                    {b.host}:{b.port}{' '}
                    {b.controller && (
                      <span className="tag accent" title="The active controller of the KRaft quorum">
                        controller
                      </span>
                    )}
                  </td>
                  <td className="hide-split muted">{b.rack ?? '—'}</td>
                  <td className="num">
                    {b.leaderPartitions}
                    <span className="bar hide-split" style={{ width: Math.round((b.leaderPartitions / maxLeaders) * 50) }} />
                  </td>
                  <td className="num hide-split">{b.replicas}</td>
                  <td className="num">{bytes(b.sizeBytes)}</td>
                </tr>
              ))}
              {brokers.length === 0 && (
                <tr>
                  <td colSpan={6} className="empty">
                    {overview ? 'No brokers.' : 'Loading…'}
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </section>

      {broker && (
        <section className="card panel" key={broker.id}>
          <div className="panel-head">
            <div className="panel-title">
              <div className="panel-name">
                <span className="n">Broker {broker.id}</span>
                {broker.controller && <span className="tag accent">controller</span>}
              </div>
              <div className="panel-sub">
                <span>
                  <b>address</b> {broker.host}:{broker.port}
                </span>
                <span>
                  <b>leaders</b> {broker.leaderPartitions}
                </span>
                <span>
                  <b>replicas</b> {broker.replicas}
                </span>
                <span>
                  <b>disk</b> {bytes(broker.sizeBytes)}
                </span>
              </div>
            </div>
            <button className="icon" onClick={() => setSelected(null)} aria-label="Close panel">
              ✕
            </button>
          </div>
          <div className="status-line">
            Dynamic configs apply at once without a restart; static ones (set in server.properties) are shown but not editable.
          </div>
          <div className="panel-body">
            <ConfigTable
              load={() => api.brokerConfigs(cluster.id, broker.id)}
              save={(k, v) => api.setBrokerConfig(cluster.id, broker.id, k, v)}
              editable={(c) => !cluster.readOnly && !c.readOnly}
              notify={notify}
              overrideSource="DYNAMIC_BROKER_CONFIG"
            />
          </div>
        </section>
      )}
    </div>
  )
}
