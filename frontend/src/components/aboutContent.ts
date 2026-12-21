import type { AboutContent } from './About'

export const ABOUT: AboutContent = {
  app: 'Hawkeye',
  tagline: 'a Kafka console',
  intro:
    'Hawkeye connects to your Kafka clusters and shows brokers, topics, messages, producers and consumer groups, with a live flow of one topic from producers through brokers to consumers. Your app talks to Kafka as it always does; a header on each record and a good group id are all Hawkeye needs to show it by name.',
  diagramTitle: 'How your app shows up in Hawkeye',
  nodes: [
    { id: 'producer', col: 0, row: 1, title: 'Your producer', sub: 'writes records', tone: 'ok' },
    { id: 'kafka', col: 1, row: 1, title: 'Kafka', sub: 'kafka-kafka-bootstrap:9092', tone: 'sky' },
    { id: 'consumer', col: 2, row: 1, title: 'Your consumer', sub: 'reads in a group', tone: 'violet' },
    { id: 'hawkeye', col: 1, row: 2, title: 'Hawkeye', sub: 'Kafka console', tone: 'accent' },
    { id: 'you', col: 2, row: 2, title: 'You', sub: 'ADMIN or VIEWER', tone: 'muted' },
  ],
  steps: [
    { from: 'producer', to: 'kafka', label: 'writes records', detail: 'header producer=<your app>' },
    { from: 'consumer', to: 'kafka', lane: -1, label: 'polls in its group', detail: 'group.id, client.id' },
    { from: 'kafka', to: 'consumer', lane: 1, label: 'delivers, commits', detail: 'offsets per partition' },
    { from: 'hawkeye', to: 'kafka', lane: -1, label: 'reads metadata + offsets', detail: 'admin client, every second' },
    { from: 'kafka', to: 'hawkeye', lane: 1, label: 'producers, groups, lag', detail: 'named by header / client id' },
    { from: 'hawkeye', to: 'you', label: 'Live flow, topics, messages', detail: 'ADMIN writes, VIEWER reads' },
  ],
  stepsTitle: 'Make your app visible in four steps',
  cards: [
    {
      title: 'Connect to the cluster',
      body: 'Apps in kind connect to the shared Kafka at `kafka-kafka-bootstrap.infra-dev.svc:9092`; locally it is `localhost:19092`.',
      code: 'KAFKA_BOOTSTRAP_SERVERS=kafka-kafka-bootstrap.infra-dev.svc:9092',
    },
    {
      title: 'Name your producer',
      body: 'Live flow names a producer by the first of these record headers it finds: `producer`, `app`, `application`, `service`, `source`, `client-id`, `ers-producer`.',
      code: 'headers: { producer: "orders" }',
      note: 'Without a header the producer appears by its producer id only.',
    },
    {
      title: 'Name your consumer group',
      body: 'Consumers lists every group with its members, partitions and lag. Use a group id that says who you are, and a client id per instance.',
      code: 'group.id   = orders\nclient.id  = orders-7f9c4',
    },
    {
      title: 'Watch it in Hawkeye',
      body: 'Open Live flow on your topic: dots move as records are written, replicated and read. Messages shows what is in the topic; Producers and Consumers show rates and lag.',
    },
  ],
  codeTitle: 'Use it from your code',
  stacks: [
    {
      name: 'Spring Kafka',
      hint: 'Set the group and client id in configuration, and the header on each record:',
      code: 'spring:\n  kafka:\n    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS}\n    client-id: orders\n    consumer:\n      group-id: orders\n\n// ProducerRecord<String, String> r = new ProducerRecord<>("orders", key, json);\n// r.headers().add("producer", "orders".getBytes(UTF_8));',
    },
    {
      name: 'KafkaJS',
      hint: 'The same with Node.js:',
      code: "const kafka = new Kafka({ clientId: 'orders', brokers: [process.env.KAFKA_BOOTSTRAP_SERVERS] })\nawait producer.send({ topic: 'orders',\n  messages: [{ key, value: JSON.stringify(order), headers: { producer: 'orders' } }] })\n\nconst consumer = kafka.consumer({ groupId: 'orders' })",
    },
    {
      name: 'Add a cluster',
      hint: 'ADMINs can add another cluster in the UI (Add cluster) or in configuration:',
      code: 'hawkeye:\n  clusters:\n    - id: prod\n      name: production\n      bootstrap-servers: kafka-prod-1:9093,kafka-prod-2:9093\n      read-only: true',
    },
  ],
  talks: [
    ['Your producer → Kafka', 'records, with a `producer` header', 'all the time', 'your Kafka credentials (plain text inside kind)'],
    ['Your consumer ↔ Kafka', 'fetch and offset commits in its group', 'all the time', 'your Kafka credentials'],
    ['Hawkeye → Kafka', 'metadata, offsets, group descriptions; writes only for ADMINs', 'every second while a view is open', 'per-cluster read-only switch; SASL / TLS settings'],
    ['You → Hawkeye', 'sign in, browse, produce, manage topics', 'any time', 'password encrypted in the browser, lockout, ADMIN / VIEWER roles'],
  ],
  foot: 'Hawkeye never needs anything inside your app beyond the header and ids above. Details: `docs/features.md` · `docs/configuration.md`.',
}
