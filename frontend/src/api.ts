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

/** One step of Live flow's chain: an app that reads `from` in `group` and writes `to` as `producerName`. */
export interface FlowLink {
  from: string
  group: string
  to: string
  producerId: number
  producerName: string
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

/** Fired on any 401 so the app can drop back to the login screen. */
export const AUTH_EXPIRED = 'hawkeye:auth-expired'

export class AuthError extends Error {}

/** The CSRF token Spring Security wants on writes; fetched fresh, since it changes at sign-in. */
async function csrfHeader(): Promise<Record<string, string>> {
  const csrf = (await fetch('/api/auth/csrf', { credentials: 'same-origin' }).then((r) => r.json())) as { headerName: string; token: string }
  return { [csrf.headerName]: csrf.token }
}

async function request<T>(method: string, path: string, json?: unknown): Promise<T> {
  const res = await fetch(path, {
    method,
    credentials: 'same-origin',
    headers: {
      ...(method === 'GET' ? {} : await csrfHeader()),
      ...(json === undefined ? {} : { 'Content-Type': 'application/json' }),
    },
    body: json === undefined ? undefined : JSON.stringify(json),
  })
  if (res.status === 401) {
    window.dispatchEvent(new Event(AUTH_EXPIRED))
    throw new AuthError('Not signed in')
  }
  if (res.status === 403) throw new Error('Only an ADMIN can change the cluster: viewers are read-only.')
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

async function post(path: string, body?: URLSearchParams): Promise<Response> {
  return fetch(path, { method: 'POST', credentials: 'same-origin', headers: await csrfHeader(), body })
}

export interface Me {
  username: string
  roles: string[]
  admin: boolean
  loginAt: string
  ip: string | null
  userAgent: string | null
  previousLoginAt: string | null
  previousLoginIp: string | null
  failedAttemptsSincePrevious: number
  lastFailedAt: string | null
  sessionTimeoutSeconds: number
  sessionLastAccessed: string
  passwordChangedAt: string | null
  /** How this session signed in: a Hawkeye password, or "Sign in with Heimdall" (no password to change here). */
  provider: 'password' | 'heimdall'
  policy: {
    maxFailedAttempts: number
    lockMinutes: number
    minPasswordLength: number
    rateLimitAttempts: number
    rateLimitWindowSeconds: number
  }
}

export type LoginOutcome =
  | 'SUCCESS'
  | 'BAD_PASSWORD'
  | 'UNKNOWN_USER'
  | 'LOCKED_OUT'
  | 'LOCKED'
  | 'RATE_LIMITED'
  | 'PASSWORD_CHANGED'
  | 'PASSWORD_CHANGE_FAILED'

export interface LoginHistoryEntry {
  at: string
  outcome: LoginOutcome
  ip: string | null
  userAgent: string | null
}

export interface DevAccount {
  username: string
  roles: string[]
  password: string
}

/**
 * Fetches a fresh single-use nonce + the server's RSA public key from /api/auth/challenge and returns an
 * encrypter for `nonce + "\n" + password` (RSA-OAEP, SHA-256). Passwords never leave the browser in plain text.
 */
async function challenge(): Promise<(password: string) => Promise<string>> {
  if (!window.crypto?.subtle) {
    throw new Error('Secure sign-in needs HTTPS (or localhost): the browser disables Web Crypto on plain HTTP.')
  }
  const res = await fetch('/api/auth/challenge', { credentials: 'same-origin' })
  if (!res.ok) throw new Error(`Cannot start sign-in (${res.status})`)
  const { publicKey, nonce } = (await res.json()) as { publicKey: string; nonce: string }
  const key = await crypto.subtle.importKey(
    'spki',
    Uint8Array.from(atob(publicKey), (ch) => ch.charCodeAt(0)),
    { name: 'RSA-OAEP', hash: 'SHA-256' },
    false,
    ['encrypt'],
  )
  return async (password: string) => {
    const cipher = await crypto.subtle.encrypt({ name: 'RSA-OAEP' }, key, new TextEncoder().encode(`${nonce}\n${password}`))
    let bin = ''
    for (const b of new Uint8Array(cipher)) bin += String.fromCharCode(b)
    return btoa(bin)
  }
}

/** Turns an auth error response into a readable message (rate limit, lockout, policy…). */
async function authError(res: Response, fallback: string): Promise<Error> {
  const body = await res.json().catch(() => null)
  if (res.status === 429) {
    const wait = res.headers.get('Retry-After')
    return new Error(body?.message ?? `Too many attempts. Try again in ${wait ?? 'a few'} seconds.`)
  }
  return new Error(body?.message ?? `${fallback} (${res.status})`)
}

/** Starts "Sign in with Heimdall" (a full-page redirect, handled by the server). */
export const HEIMDALL_SIGN_IN_URL = '/oauth2/authorization/heimdall'

export const auth = {
  /** What the login page offers besides passwords. */
  options: async (): Promise<{ heimdall: boolean }> => {
    const res = await fetch('/api/auth/options', { credentials: 'same-origin' }).catch(() => null)
    return res?.ok ? res.json() : { heimdall: false }
  },
  /** Quick-login accounts, only offered when the server runs with the `dev` profile (404 otherwise). */
  devAccounts: async (): Promise<DevAccount[]> => {
    const res = await fetch('/api/auth/dev-accounts', { credentials: 'same-origin' }).catch(() => null)
    return res?.ok ? res.json() : []
  },
  /** Returns null when not signed in (no event fired: this is the normal startup check). */
  me: async (): Promise<Me | null> => {
    const res = await fetch('/api/auth/me', { credentials: 'same-origin' })
    if (res.status === 401) return null
    if (!res.ok) throw new Error(`${res.status} ${res.statusText}`)
    return res.json()
  },
  login: async (username: string, password: string) => {
    const encrypt = await challenge()
    const credential = await encrypt(password)
    const res = await post('/api/auth/login', new URLSearchParams({ username, credential }))
    if (!res.ok) throw await authError(res, 'Sign-in failed')
  },
  /** Both passwords are encrypted with the same single-use nonce; the request holds only ciphertext. */
  changePassword: async (current: string, next: string) => {
    const encrypt = await challenge()
    const body = new URLSearchParams({ current: await encrypt(current), next: await encrypt(next) })
    const res = await post('/api/auth/password', body)
    if (res.status === 401) {
      const err = await authError(res, 'Password change failed')
      window.dispatchEvent(new Event(AUTH_EXPIRED)) // locked out: the session is gone
      throw err
    }
    if (!res.ok) throw await authError(res, 'Password change failed')
  },
  history: (limit = 15) => request<LoginHistoryEntry[]>('GET', `/api/auth/history?limit=${limit}`),
  logout: () => post('/api/auth/logout'),
}

export function age(iso: string | null | undefined): string {
  if (!iso) return '—'
  const s = Math.max(0, Math.floor((Date.now() - new Date(iso).getTime()) / 1000))
  if (s < 60) return `${s}s`
  const m = Math.floor(s / 60)
  if (m < 60) return `${m}m`
  const h = Math.floor(m / 60)
  if (h < 48) return `${h}h${m % 60 ? `${m % 60}m` : ''}`
  return `${Math.floor(h / 24)}d`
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

/** Generate Events (GET /api/clusters/{id}/generator). */
export interface GenScenario {
  id: string
  label: string
  hint: string
  /** The consuming app should accept it. */
  valid: boolean
}

export interface GenPreset {
  id: string
  name: string
  description: string
  defaultTopic: string
  scenarios: GenScenario[]
  example: string
}

export interface GenStream {
  topic: string
  preset: string
  rate: number
  invalidPercent: number
  startedAt: string
  sent: number
  failed: number
  lastError: string | null
}

export interface GeneratorStatus {
  enabled: boolean
  maxRate: number
  presets: GenPreset[]
  streams: GenStream[]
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
  downstream: (id: string, topic: string) => get<FlowLink[]>(`${t(id, topic)}/downstream`),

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


  producers: (id: string) => get<ProducerSummary[]>(`${c(id)}/producers`),
  generator: (id: string) => get<GeneratorStatus>(`${c(id)}/generator`),
  startGenerator: (id: string, body: { topic: string; preset: string; rate: number; invalidPercent: number }) =>
    request<GeneratorStatus>('POST', `${c(id)}/generator/start`, body),
  stopGenerator: (id: string, topic: string) => request<GeneratorStatus>('POST', `${c(id)}/generator/stop`, { topic }),
  sendEvents: (id: string, body: { topic: string; preset: string; scenario: string; count: number }) =>
    request<{ sent: number }>('POST', `${c(id)}/generator/send`, body),
  groups: (id: string) => get<GroupSummary[]>(`${c(id)}/groups`),
  group: (id: string, group: string) => get<GroupDetail>(`${c(id)}/groups/${e(group)}`),
  resetGroup: (id: string, group: string, topic: string, to: 'earliest' | 'latest') =>
    request<GroupDetail>('POST', `${c(id)}/groups/${e(group)}/reset`, { topic, to }),
  deleteGroup: (id: string, group: string) => request<void>('DELETE', `${c(id)}/groups/${e(group)}`),
}
