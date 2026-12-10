# Hawkeye

A Kafka console: connect to clusters, look at brokers, create and manage topics, send messages and read what is
in a topic. A React UI on a Spring Boot 4 backend, in the same style as
[Red Skull](https://github.com/Himanshu-Koshti-lab/red-skull).

![Topics and messages](docs/screenshots/01-topics-messages.png)

## What it does

| Area | What you can do |
| --- | --- |
| **Clusters** | Several clusters side by side. Some come from configuration, and you can add more in the UI by bootstrap servers (Hawkeye checks that the cluster answers first). Clusters added in the UI are saved in `clusters.json`. A cluster can be **read-only**: you can browse it, but writes are refused. |
| **Overview** | Brokers, the active KRaft controller, topics, partitions, under-replicated and offline partitions, and size on disk. |
| **Live flow** | One topic drawn as producers → brokers (each partition's leader and followers) → consumer groups and their members, with dots moving as records are written, replicated and read, driven by offsets polled every second. **+ producer** (2, 10 or 50 records/s) and **+ consumer** start test clients from here, and every test producer and consumer on the diagram has its own ▶ start, ❚❚ stop and ✕ delete buttons. Each partition row shows the records it holds now (count and bar; the offset range on hover). Each broker's **⌫** cleans it: deletes the records of the partitions it leads, and with them the follower copies on other brokers, after a confirm that names the partitions and the record count; the topic and its offsets stay. Writes no test producer reported show as *Other producers*. Wheel or `+`/`-` to zoom, drag to pan, `0` or double-click to fit. |
| **Brokers** | Each broker with its address, rack, leader partitions, replicas and disk use. You can view all of a broker's configs and edit the **dynamic** ones (applied at once, no restart); static ones are shown as read-only. |
| **Topics** | List, search and show internal topics. Create a topic with partitions, replication factor, retention, cleanup policy and any other configs. Add partitions, purge every message (the topic stays) or delete the topic; destructive actions ask you to type the name. |
| **Messages** | Read the newest or oldest messages, from an offset or from a time, per partition or all. Search key, value and headers. JSON values are pretty-printed and colour-coded, and binary data is shown as base64. **Live** mode streams new messages as they arrive (server-sent events). |
| **Produce** | Send a key, value, headers and partition (or let the key choose). Count > 1 sends a batch, and `{{n}}` becomes 1, 2, … for test data. |
| **Partitions** | Leader, replicas (out-of-sync ones marked), ISR, earliest and latest offsets per partition. |
| **Topic configs** | Every config with its source; edit or reset the overrides. |
| **Producers** (dev) | Start test producers on a topic: records per second (up to 1,000), a key and value template (`{{n}}`, `{{ts}}`, `{{uuid}}`), a fixed partition or by key, and several instances at once. Each one shows, live: records acknowledged, rate against target with a 60-second chart, acknowledgement latency (`acks=all`), errors, records in flight, per-partition counts and the last record. Stop, start again (same client id; numbering carries on) and delete. Off unless `HAWKEYE_DEV_PRODUCERS=true` (`make backend` and docker compose set it). |
| **Consumers** (dev) | Start test consumers in a group on a topic, from the earliest or latest offset, optionally slowed down per message. Each one shows what it reads, live: messages consumed, messages/second with a 60-second chart, lag, data read, latency from produce to read, rebalances, its partitions and the last message. Add instances to a group to watch partitions being shared out; stop and remove them. Off unless `HAWKEYE_DEV_CONSUMERS=true` (`make backend` and docker compose set it). |
| **Consumer groups** | State, members, assigned partitions and lag per partition. Reset an inactive group to the earliest or latest offset, or delete it. Each topic also has a **Consumers** tab listing the groups that read it. |

<details>
<summary>More screenshots</summary>

| | |
| --- | --- |
| ![Partitions](docs/screenshots/02-partitions.png) | ![Produce](docs/screenshots/03-produce-light.png) |
| ![Brokers](docs/screenshots/04-brokers.png) | ![Consumer groups](docs/screenshots/05-consumer-groups-light.png) |
| ![Test consumers](docs/screenshots/06-dev-consumers.png) | ![Browse messages](docs/screenshots/09-browse-messages.png) |
| ![Add cluster](docs/screenshots/08-add-cluster.png) | ![Collapsed sidebar](docs/screenshots/07-sidebar-collapsed.png) |
| ![Live flow](docs/screenshots/10-live-flow.png) | ![Live flow zoomed in](docs/screenshots/11-live-flow-zoom.png) |
| ![Test producers](docs/screenshots/12-dev-producers.png) | ![Clean broker: confirm](docs/screenshots/14-clean-broker-confirm.png) |
| ![Live flow before cleaning broker 1](docs/screenshots/13-clean-broker-before.png) | ![After cleaning broker 1: P2 and P3 at 0](docs/screenshots/15-clean-broker-done.png) |

</details>

## Quick start

You need Docker. For local development you also need Java 25+ and Node 24+.

Machine sizing, ports, setup modes and troubleshooting: [docs/initialsetup.md](docs/initialsetup.md).

```bash
# Everything in Docker: a 3-broker Kafka cluster (KRaft) and Hawkeye
make up            # or: docker compose up -d --build --wait
open http://localhost:8095
```

Or run a released jar (Java 25+, against your own Kafka). Download it from
[Releases](https://github.com/Himanshu-Koshti-lab/hawkeye/releases/latest), then:

```bash
KAFKA_BOOTSTRAP_SERVERS=broker1:9092 java -jar hawkeye-0.3.1.jar
open http://localhost:8095
```

What changed in each version: [CHANGELOG.md](CHANGELOG.md).

Development, with hot reload:

```bash
make kafka         # brokers on localhost:19092, :29092, :39092
make backend       # Spring Boot on :8095
make frontend      # Vite on http://localhost:5174 (proxies /api to :8095)
```

Other targets: `make test` (backend tests, which start their own Kafka in Docker, plus the UI type check and lint),
`make build` (a single jar with the UI inside), `make image`, `make down`, `make kafka-reset` (deletes all Kafka data).

## Configuration

`backend/src/main/resources/application.yml`; every setting can be overridden with environment variables.

| Setting | Default | |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092,localhost:29092,localhost:39092` | The built-in `local` cluster |
| `KAFKA_CLUSTER_NAME` / `KAFKA_READ_ONLY` | `local` / `false` | Its name, and whether it is read-only |
| `HAWKEYE_DATA_DIR` | `~/.hawkeye` (`/data` in Docker) | Where clusters added in the UI are saved; empty = keep them in memory only |
| `HAWKEYE_DEV_PRODUCERS` | `false` (`true` in `make backend` and docker compose) | The Test producers screen and **+ producer** in Live flow. They write real records until stopped: leave off on shared clusters. At most 10 run at once, each up to 1,000 records/s. |
| `HAWKEYE_DEV_CONSUMERS` | `false` (`true` in `make backend` and docker compose) | The Consumers screen's test consumers. They join real groups and commit offsets: leave off on shared clusters. At most 20 run at once. |
| `HAWKEYE_MAX_MESSAGES` | `500` | The most messages one read returns |
| `HAWKEYE_MAX_SCAN` | `5000` | Records searched per partition by one search |
| `HAWKEYE_API_TIMEOUT` / `HAWKEYE_POLL_TIMEOUT` | `15s` / `5s` | Admin call timeout / how long one read polls |
| `PORT` | `8095` | HTTP port |

Several clusters, or clusters with SASL / TLS, go in `hawkeye.clusters`:

```yaml
hawkeye:
  clusters:
    - id: local
      name: local
      bootstrap-servers: localhost:19092
    - id: prod
      name: production
      bootstrap-servers: kafka-prod-1:9093,kafka-prod-2:9093
      read-only: true
      properties:            # any Kafka client setting
        security.protocol: SASL_SSL
        sasl.mechanism: SCRAM-SHA-512
        sasl.jaas.config: ${PROD_KAFKA_JAAS}
```

Client properties are never sent to the browser.

## API

Everything the UI does is a JSON call under `/api/clusters`. Errors come back as `{"message": "..."}` with a
status code that says what went wrong: 400 invalid, 403 read-only, 404 unknown, 409 already exists, 502/504 the
cluster failed or did not answer.

```text
GET    /api/clusters                                   clusters
POST   /api/clusters                                   {name, bootstrapServers, readOnly}
POST   /api/clusters/test                              {bootstrapServers} → cluster id, brokers, topics (adds nothing)
DELETE /api/clusters/{id}                              (clusters added in the UI only)
GET    /api/clusters/{id}/overview                     brokers, controller, counts
GET    /api/clusters/{id}/brokers/{broker}/configs
PUT    /api/clusters/{id}/brokers/{broker}/configs     {name, value}   value null = remove the override
GET    /api/clusters/{id}/topics?internal=false
POST   /api/clusters/{id}/topics                       {name, partitions, replicationFactor, configs}
GET    /api/clusters/{id}/topics/{topic}               partitions, leaders, ISR, offsets
DELETE /api/clusters/{id}/topics/{topic}
POST   /api/clusters/{id}/topics/{topic}/partitions    {count}
POST   /api/clusters/{id}/topics/{topic}/purge         ?broker= only the partitions that broker leads (Live flow's clean)
GET    /api/clusters/{id}/topics/{topic}/configs
PUT    /api/clusters/{id}/topics/{topic}/configs       {name, value}
GET    /api/clusters/{id}/topics/{topic}/consumers     groups reading it, with lag
GET    /api/clusters/{id}/topics/{topic}/messages      ?mode=latest|earliest|offset|timestamp&partition=&offset=&timestamp=&limit=&q=
POST   /api/clusters/{id}/topics/{topic}/messages      {key, value, partition, headers:[{key,value}], count}
GET    /api/clusters/{id}/topics/{topic}/messages/stream   server-sent events: new messages
GET    /api/dev/consumers                              {enabled, consumers: [stats]}
POST   /api/dev/consumers                              {clusterId, topic, groupId, offsetReset, delayMs}
POST   /api/dev/consumers/{id}/stop
POST   /api/dev/consumers/{id}/start                   rejoin the group (same client id), from its committed offsets
DELETE /api/dev/consumers/{id}
GET    /api/dev/producers                              {enabled, maxRate, producers: [stats]}
POST   /api/dev/producers                              {clusterId, topic, rate, key, value, partition}
POST   /api/dev/producers/{id}/stop
POST   /api/dev/producers/{id}/start                   same settings and client id; record numbers carry on
DELETE /api/dev/producers/{id}
GET    /api/clusters/{id}/groups
GET    /api/clusters/{id}/groups/{group}
POST   /api/clusters/{id}/groups/{group}/reset         {topic, to: earliest|latest}
DELETE /api/clusters/{id}/groups/{group}
```

Example, sending 100 test orders:

```bash
curl -X POST localhost:8095/api/clusters/local/topics \
  -H 'Content-Type: application/json' -d '{"name":"orders","partitions":3,"replicationFactor":3}'
curl -X POST localhost:8095/api/clusters/local/topics/orders/messages \
  -H 'Content-Type: application/json' -d '{"key":"order-{{n}}","value":"{\"id\":{{n}}}","count":100}'
```

## How it works

- **Backend** (`backend/`, Spring Boot 4.2, Java 25): uses the plain Kafka client, not Spring Kafka, because clusters
  are added at runtime. Each cluster gets one shared `Admin` client and one `Producer` (`acks=all`). Every read or
  live tail opens its own short-lived consumer **without a group id**: it reads assigned partitions and commits
  nothing, so browsing never shows up as a consumer group and never moves anyone's offsets. Live tails run on
  virtual threads; at most 20 are open at once, each closes after 30 minutes.
- **Frontend** (`frontend/`, React 19 + Vite, no UI library): the same design tokens, JetBrains Mono and dark/light
  themes as Red Skull. What you have selected (cluster, view, topic, tab) is kept in the URL, so you can bookmark
  or share a view.
- **Packaging**: `make build` puts the UI into the jar (`frontend/dist` → `static/`). The Docker image is
  multi-stage and runs as a non-root user (uid 10001).
- **Local Kafka**: `docker-compose.yml` runs three `apache/kafka:4.2.0` nodes in KRaft combined mode. Replication
  factor 3, `min.insync.replicas` 2, and auto topic creation off.

## Security notes

There is **no sign-in yet**. Anyone who can reach port 8095 can create, delete and purge topics and clean brokers on
every writable cluster. Keep it on localhost or a trusted network, and mark shared or production clusters `read-only`.
Adding authentication (as in Red Skull) is the first item on the roadmap.

## Roadmap

- Sign-in with roles (viewer / admin) and an audit log of write actions
- SASL / TLS settings in the "Add cluster" dialog
- Schema Registry (Avro / Protobuf decoding)
- Kubernetes manifests (`deploy/` with Kustomize) for the kind cluster
