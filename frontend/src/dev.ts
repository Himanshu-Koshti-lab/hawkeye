import type { DevProducer } from './api'

/** Shared by the Test producers screen and Live flow. */
export const producerActive = (p: DevProducer) => p.status === 'RUNNING' || p.status === 'STARTING'

/** The defaults the server uses too: a numbered key (spreads over the partitions) and a small JSON order. */
export const DEFAULT_KEY = 'order-{{n}}'
export const DEFAULT_VALUE = '{"order":{{n}},"at":{{ts}},"source":"hawkeye-dev"}'
