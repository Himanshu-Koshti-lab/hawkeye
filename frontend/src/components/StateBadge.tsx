/** A consumer group's state as a coloured badge. */
export function StateBadge({ state }: { state: string }) {
  const tone = state === 'STABLE' ? 'ok' : state === 'EMPTY' ? 'idle' : state === 'DEAD' ? 'bad' : 'warn'
  return <span className={`badge ${tone}`}>{state.toLowerCase().replace(/_/g, ' ')}</span>
}
