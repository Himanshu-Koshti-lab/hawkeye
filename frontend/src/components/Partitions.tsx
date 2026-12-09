import type { TopicDetail } from '../api'
import { count } from '../format'

/** Leader, replicas (leader highlighted, out-of-sync dashed) and offsets per partition. */
export default function Partitions({ detail }: { detail: TopicDetail }) {
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            <th className="num">#</th>
            <th>Leader</th>
            <th>Replicas</th>
            <th className="num">Earliest</th>
            <th className="num">Latest</th>
            <th className="num">Messages</th>
          </tr>
        </thead>
        <tbody>
          {detail.partitions.map((p) => (
            <tr key={p.partition}>
              <td className="num strong">{p.partition}</td>
              <td>{p.leader === null ? <span className="badge bad">offline</span> : `broker ${p.leader}`}</td>
              <td>
                <span className="chips">
                  {p.replicas.map((r) => (
                    <span
                      key={r}
                      className={`chip ${r === p.leader ? 'leader' : ''} ${p.isr.includes(r) ? '' : 'out'}`}
                      title={r === p.leader ? 'leader' : p.isr.includes(r) ? 'in sync' : 'out of sync'}
                    >
                      {r}
                    </span>
                  ))}
                </span>
                {p.isr.length < p.replicas.length && <span className="badge warn" style={{ marginLeft: 8 }}>under-replicated</span>}
              </td>
              <td className="num offsets">{count(p.earliest)}</td>
              <td className="num offsets">{count(p.latest)}</td>
              <td className="num">{count(p.latest - p.earliest)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
