export function bytes(n: number | null | undefined): string {
  if (n === null || n === undefined) return '—'
  if (n < 1024) return `${n} B`
  const units = ['KB', 'MB', 'GB', 'TB']
  let v = n / 1024
  let i = 0
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024
    i++
  }
  return `${v < 10 ? v.toFixed(1) : Math.round(v)} ${units[i]}`
}

export function count(n: number | null | undefined): string {
  if (n === null || n === undefined) return '—'
  return n.toLocaleString('en-US')
}

/** 2026-12-09 14:03:22.120 in local time. */
export function time(ms: number): string {
  if (ms < 0) return '—'
  const d = new Date(ms)
  const p = (x: number, n = 2) => String(x).padStart(n, '0')
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}.${p(d.getMilliseconds(), 3)}`
}

export function ago(ms: number): string {
  const s = Math.max(0, Math.floor((Date.now() - ms) / 1000))
  if (s < 60) return `${s}s ago`
  const m = Math.floor(s / 60)
  if (m < 60) return `${m}m ago`
  const h = Math.floor(m / 60)
  if (h < 48) return `${h}h ago`
  return `${Math.floor(h / 24)}d ago`
}

/** Pretty-printed JSON when the text is JSON, else null. */
export function prettyJson(text: string | null): string | null {
  if (!text) return null
  const s = text.trim()
  if (!(s.startsWith('{') || s.startsWith('['))) return null
  try {
    return JSON.stringify(JSON.parse(s), null, 2)
  } catch {
    return null
  }
}

/** retention.ms and friends, readable: 604800000 → "7d". */
export function duration(ms: string | null): string | null {
  if (ms === null || !/^-?\d+$/.test(ms)) return null
  const n = Number(ms)
  if (n < 0) return 'forever'
  if (n === 0) return null
  const units: [number, string][] = [[86400000, 'd'], [3600000, 'h'], [60000, 'm'], [1000, 's']]
  for (const [u, l] of units) if (n >= u && n % u === 0) return `${n / u}${l}`
  return null
}

export function errorText(e: unknown): string {
  return e instanceof Error ? e.message : String(e)
}
/** "Chrome on Linux" from a User-Agent header. */
export function browser(ua: string | null): string | null {
  if (!ua) return null
  const name = /Edg\//.test(ua) ? 'Edge' : /Firefox\//.test(ua) ? 'Firefox' : /Chrome\//.test(ua) ? 'Chrome' : /Safari\//.test(ua) ? 'Safari' : /curl\//.test(ua) ? 'curl' : 'Browser'
  const os = /Windows/.test(ua) ? 'Windows' : /Mac OS X/.test(ua) ? 'macOS' : /Android/.test(ua) ? 'Android' : /Linux/.test(ua) ? 'Linux' : ''
  return os ? `${name} on ${os}` : name
}

/** Loopback addresses read as "localhost". */
export function displayIp(ip: string | null): string | null {
  if (!ip) return null
  if (ip === '0:0:0:0:0:0:0:1' || ip === '::1' || ip === '127.0.0.1') return 'localhost'
  return ip
}
