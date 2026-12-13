export interface Cluster {
  id: string
  name: string
  bootstrapServers: string
  readOnly: boolean
  /** "config": from application.yml / env (fixed); "user": added in the UI (removable). */
  source: 'config' | 'user'
}

/** What "Test connection" found: the brokers as they advertise themselves. */
export interface ClusterTest {
  bootstrapServers: string
  clusterId: string
  brokers: string[]
  controllerId: number | null
  topics: number
}

export interface Broker {
  id: number
  host: string
  port: number
  rack: string | null
  controller: boolean
  leaderPartitions: number
  replicas: number
  sizeBytes: number | null
}

export interface Overview {
  clusterId: string
  controllerId: number | null
  brokers: Broker[]
  topics: number
  internalTopics: number
  partitions: number
  underReplicated: number
  offline: number
  sizeBytes: number
}

export interface TopicSummary {
  name: string
  internal: boolean
  partitions: number
  replicationFactor: number
  messages: number
  underReplicated: number
  offline: number
}

export interface PartitionInfo {
  partition: number
  leader: number | null
  replicas: number[]
  isr: number[]
  earliest: number
  latest: number
}

export interface TopicDetail {
  name: string
  topicId: string | null
  internal: boolean
  replicationFactor: number
  partitions: PartitionInfo[]
  messages: number
}

export interface ConfigItem {
  name: string
  value: string | null
  source: string
  isDefault: boolean
  readOnly: boolean
  sensitive: boolean
  type: string | null
  documentation: string | null
}

export interface Header {
  key: string
  value: string | null
  encoding?: 'utf8' | 'base64' | null
}

export interface Message {
  partition: number
  offset: number
  timestamp: number
  timestampType: string
  key: string | null
  keyEncoding: 'utf8' | 'base64' | null
  value: string | null
  valueEncoding: 'utf8' | 'base64' | null
  size: number
  truncated: boolean
  headers: Header[]
}

export type BrowseMode = 'latest' | 'earliest' | 'offset' | 'timestamp'

export interface Page {
  messages: Message[]
  scanned: number
  /** The search stopped at the server's scan limit: not every record was searched. */
  capped: boolean
}

export interface ProduceResult {
  sent: number
  records: { partition: number; offset: number; timestamp: number }[]
}

export interface PartitionLag {
  topic: string
  partition: number
  committed: number
  latest: number | null
  lag: number | null
  member: string | null
}

export interface GroupMember {
  memberId: string
  clientId: string
  host: string
  partitions: string[]
}

export interface GroupSummary {
  groupId: string
  state: string
  type: string | null
  members: number
  topics: string[]
  lag: number
  /** The active members, listed under the group. */
  consumers: GroupMember[]
}

export interface GroupDetail {
  groupId: string
  state: string
  type: string
  assignor: string
  coordinator: number | null
  members: GroupMember[]
  partitions: PartitionLag[]
  lag: number
}

export interface GroupLag {
  groupId: string
  state: string
  members: number
  lag: number
  partitions: PartitionLag[]
}

/** A producer the partition leaders know (idempotent or transactional), by producer id: brokers keep no client id. */
export interface ProducerPartition {
  topic: string
  partition: number
  lastSequence: number
  /** last sequence + 1: records this producer epoch sent to the partition */
  records: number
  lastTimestamp: number
  txnStartOffset: number | null
}

/**
 * A producer writing to one topic (Live flow), by producer id. name: from its transactional id or a record header
 * (nameSource "transactional-id" / "header:<key>"); null when nothing says who it is.
 */
export interface TopicProducer {
  producerId: number
  epoch: number
  transactional: boolean
  name: string | null
  nameSource: string | null
  lastTimestamp: number
  partitions: { partition: number; records: number; lastTimestamp: number }[]
}

export interface ProducerSummary {
  producerId: number
  epoch: number
  transactional: boolean
  openTransaction: boolean
  topics: string[]
  records: number
  lastTimestamp: number
  partitions: ProducerPartition[]
}

export type DevStatus = 'STARTING' | 'RUNNING' | 'STOPPED' | 'FAILED'

/** A test consumer running inside Hawkeye (development only). */
export interface DevConsumer {
  id: string
  clusterId: string
  topic: string
  groupId: string
  clientId: string
  offsetReset: 'earliest' | 'latest'
  delayMs: number
  status: DevStatus
  startedAt: string
  stoppedAt: string | null
  consumed: number
  bytes: number
  /** Messages per second over the last 5 seconds. */
  rate: number
  /** Messages read in each of the last 60 full seconds, oldest first. */
  history: number[]
  /** Epoch second just after the last history entry. */
  historyEnd: number
  lag: number | null
  partitions: { partition: number; consumed: number; lastOffset: number | null; lag: number | null }[]
  latencyAvgMs: number | null
  latencyMaxMs: number | null
  rebalances: number
  errors: number
  lastError: string | null
  last: Message | null
}

/** A test producer running inside Hawkeye (development only). */
export interface DevProducer {
  id: string
  clusterId: string
  topic: string
  clientId: string
  /** Records per second asked for. */
  targetRate: number
  key: string
  value: string
  partition: number | null
  status: DevStatus
  startedAt: string
  stoppedAt: string | null
  /** Records the brokers acknowledged. */
  sent: number
  inFlight: number
  bytes: number
  /** Acknowledged per second over the last 5 seconds. */
  rate: number
  history: number[]
  historyEnd: number
  partitions: { partition: number; sent: number; lastOffset: number | null }[]
  latencyAvgMs: number | null
  latencyMaxMs: number | null
  errors: number
  lastError: string | null
  last: { partition: number; offset: number; timestamp: number; key: string | null; value: string } | null
}

export interface DevProducerStart {
  clusterId: string
  topic: string
  rate: number
  key?: string
  value?: string
  partition?: number | null
}

async function request<T>(method: string, path: string, json?: unknown): Promise<T> {
  const res = await fetch(path, {
    method,
    headers: json === undefined ? {} : { 'Content-Type': 'application/json' },
    body: json === undefined ? undefined : JSON.stringify(json),
  })
  if (!res.ok) {
    let msg = `${res.status} ${res.statusText}`
    try {
      const body = await res.json()
      if (body?.message) msg = body.message
    } catch {
      /* not JSON */
    }
    throw new Error(msg)
  }
  return (res.status === 204 ? null : await res.json()) as T
}

const get = <T>(path: string) => request<T>('GET', path)
const e = encodeURIComponent
const c = (id: string) => `/api/clusters/${e(id)}`
const t = (id: string, topic: string) => `${c(id)}/topics/${e(topic)}`

export interface BrowseQuery {
  mode: BrowseMode
  partition: number | null
  offset?: number
  timestamp?: number
  limit: number
  q?: string
}

export const api = {
  clusters: () => get<Cluster[]>('/api/clusters'),
  addCluster: (name: string, bootstrapServers: string, readOnly: boolean) =>
    request<Cluster>('POST', '/api/clusters', { name, bootstrapServers, readOnly }),
  testCluster: (bootstrapServers: string) => request<ClusterTest>('POST', '/api/clusters/test', { bootstrapServers }),
  removeCluster: (id: string) => request<void>('DELETE', c(id)),
  overview: (id: string) => get<Overview>(`${c(id)}/overview`),

  brokerConfigs: (id: string, broker: number) => get<ConfigItem[]>(`${c(id)}/brokers/${broker}/configs`),
  setBrokerConfig: (id: string, broker: number, name: string, value: string | null) =>
    request<void>('PUT', `${c(id)}/brokers/${broker}/configs`, { name, value }),

  topics: (id: string, internal: boolean) => get<TopicSummary[]>(`${c(id)}/topics?internal=${internal}`),
  topic: (id: string, topic: string) => get<TopicDetail>(t(id, topic)),
  createTopic: (id: string, body: { name: string; partitions: number; replicationFactor: number | null; configs: Record<string, string> }) =>
    request<TopicDetail>('POST', `${c(id)}/topics`, body),
  deleteTopic: (id: string, topic: string) => request<void>('DELETE', t(id, topic)),
  addPartitions: (id: string, topic: string, count: number) => request<TopicDetail>('POST', `${t(id, topic)}/partitions`, { count }),
  /** With `broker`, only the partitions that broker leads. */
  purge: (id: string, topic: string, broker?: number) =>
    request<TopicDetail>('POST', `${t(id, topic)}/purge${broker === undefined ? '' : `?broker=${broker}`}`),
  topicConfigs: (id: string, topic: string) => get<ConfigItem[]>(`${t(id, topic)}/configs`),
  setTopicConfig: (id: string, topic: string, name: string, value: string | null) =>
    request<void>('PUT', `${t(id, topic)}/configs`, { name, value }),
  topicConsumers: (id: string, topic: string) => get<GroupLag[]>(`${t(id, topic)}/consumers`),
  topicProducers: (id: string, topic: string) => get<TopicProducer[]>(`${t(id, topic)}/producers`),

  browse: (id: string, topic: string, q: BrowseQuery) => {
    const p = new URLSearchParams({ mode: q.mode, limit: String(q.limit) })
    if (q.partition !== null) p.set('partition', String(q.partition))
    if (q.offset !== undefined) p.set('offset', String(q.offset))
    if (q.timestamp !== undefined) p.set('timestamp', String(q.timestamp))
    if (q.q) p.set('q', q.q)
    return get<Page>(`${t(id, topic)}/messages?${p}`)
  },
  produce: (id: string, topic: string, body: { key: string | null; value: string | null; partition: number | null; headers: Header[]; count: number }) =>
    request<ProduceResult>('POST', `${t(id, topic)}/messages`, body),
  tailUrl: (id: string, topic: string, partition: number | null) =>
    `${t(id, topic)}/messages/stream${partition === null ? '' : `?partition=${partition}`}`,

  devConsumers: () => get<{ enabled: boolean; consumers: DevConsumer[] }>('/api/dev/consumers'),
  startDevConsumer: (body: { clusterId: string; topic: string; groupId: string; offsetReset: 'earliest' | 'latest'; delayMs: number }) =>
    request<DevConsumer>('POST', '/api/dev/consumers', body),
  stopDevConsumer: (id: string) => request<void>('POST', `/api/dev/consumers/${e(id)}/stop`),
  removeDevConsumer: (id: string) => request<void>('DELETE', `/api/dev/consumers/${e(id)}`),
  restartDevConsumer: (id: string) => request<DevConsumer>('POST', `/api/dev/consumers/${e(id)}/start`),

  devProducers: () => get<{ enabled: boolean; maxRate: number; producers: DevProducer[] }>('/api/dev/producers'),
  startDevProducer: (body: DevProducerStart) => request<DevProducer>('POST', '/api/dev/producers', body),
  stopDevProducer: (id: string) => request<void>('POST', `/api/dev/producers/${e(id)}/stop`),
  restartDevProducer: (id: string) => request<DevProducer>('POST', `/api/dev/producers/${e(id)}/start`),
  removeDevProducer: (id: string) => request<void>('DELETE', `/api/dev/producers/${e(id)}`),

  producers: (id: string) => get<ProducerSummary[]>(`${c(id)}/producers`),
  groups: (id: string) => get<GroupSummary[]>(`${c(id)}/groups`),
  group: (id: string, group: string) => get<GroupDetail>(`${c(id)}/groups/${e(group)}`),
  resetGroup: (id: string, group: string, topic: string, to: 'earliest' | 'latest') =>
    request<GroupDetail>('POST', `${c(id)}/groups/${e(group)}/reset`, { topic, to }),
  deleteGroup: (id: string, group: string) => request<void>('DELETE', `${c(id)}/groups/${e(group)}`),
}
