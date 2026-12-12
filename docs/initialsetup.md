# Initial setup and resource requirements

This page covers what Hawkeye needs to run (machine, software, ports, disk) and how to get it running for the
first time, from a fresh clone to the Live flow screen moving.

- [What runs](#what-runs)
- [Resource requirements](#resource-requirements)
- [Software prerequisites](#software-prerequisites)
- [Ports](#ports)
- [Setup: choose a mode](#setup-choose-a-mode)
- [First-run check](#first-run-check)
- [Configuration you will likely touch](#configuration-you-will-likely-touch)
- [Data, persistence and reset](#data-persistence-and-reset)
- [Development sizing vs production](#development-sizing-vs-production)
- [Troubleshooting](#troubleshooting)

## What runs

| Component | What it is | Needed? |
| --- | --- | --- |
| **Hawkeye** | One Spring Boot process (Java 25) serving the API and the built React UI on port 8095 | Always |
| **Kafka** | Any Kafka cluster Hawkeye can reach. The repo ships a local 3-broker KRaft cluster (`apache/kafka:4.2.0`) in `docker-compose.yml` | Only if you have no cluster to point at |
| **Vite dev server** | Serves the UI with hot reload on port 5174 and proxies `/api` to 8095 | Development only |

Hawkeye has no database. The only thing it writes is `clusters.json` (clusters added in the UI).

## Resource requirements

### Measured usage

The development stack is sized for a laptop (see [Development sizing vs production](#development-sizing-vs-production)).
Measured with a 6-partition RF 3 topic, about 45 records/s for a minute, 6 test consumers reading it, and the
topic and group endpoints polled the way Live flow does:

| Process | Memory (RSS) | CPU | Before the tuning |
| --- | --- | --- | --- |
| Kafka broker (each of 3) | ~255 MiB idle, ~280 MiB under load | 1–3 % of one core | ~540 MiB (fixed 384 MiB heap) |
| Hawkeye in Docker | ~125 MiB idle, ~160–180 MiB under load | 1–4 % of one core | ~330 MiB |
| Hawkeye with `make backend` | ~150 MiB idle | 1–5 % of one core | ~330 MiB |
| Maven (`make backend` only) | ~220 MiB | idle | ~460 MiB |
| Browser tab, Live flow | modest | one core briefly at 50/s | Up to 700 animated dots; pause motion on slow machines. Hidden tabs stop polling |

Totals for the whole stack: about **1 GB** in Docker mode (A) and about **1.2 GB** in development mode (B), plus the
browser. Before the tuning these were about 2 GB and 2.4 GB.

### Disk

| Item | Size |
| --- | --- |
| `apache/kafka:4.2.0` image | 678 MB |
| `hawkeye` runtime image | 560 MB |
| Build-time images (`node:24-alpine`, `eclipse-temurin:25-jdk`), Docker mode only | ~0.7 GB (estimate) |
| Kafka data volumes | Under 1 MB each when new; grows with your data. `docker system df` shows more, because index files are pre-allocated as sparse files that take no real disk space |
| `~/.m2` Maven cache (dev) | ~570 MB |
| `frontend/node_modules` (dev) | ~100 MB |
| Hawkeye jar | 44 MB |

### Recommended machine

| Mode | CPU | Free memory | Free disk |
| --- | --- | --- | --- |
| **A. Everything in Docker** (Kafka ×3 + Hawkeye) | 2 cores | 2 GB (3 GB recommended) | 3 GB |
| **B. Development** (Kafka ×3 in Docker, backend + Vite on the host) | 2 cores (4 recommended) | 2.5 GB (4 GB recommended) | 3 GB |
| **C. Hawkeye only**, against an existing cluster | 1 core | 512 MB | 100 MB (jar) or 600 MB (image) |

On macOS and Windows, Docker Desktop's VM must have this memory assigned (Settings → Resources), not only the host.
Compose caps each broker at 640 MiB and Hawkeye at 512 MiB (`mem_limit`), so the stack cannot grow past about 2.5 GB.

### Container limits

The image sets `-XX:MaxRAMPercentage=60` with the serial GC, so the JVM sizes its heap from the container limit:

```yaml
resources:
  requests: { cpu: 100m, memory: 384Mi }
  limits:   { memory: 768Mi }   # heap ≈ 460 MiB
```

512 MiB works for light use. Use 768 MiB or more if many people tail topics at once or the test consumers are on.

## Software prerequisites

| Tool | Version | Needed for |
| --- | --- | --- |
| Docker Engine + Compose v2 | Docker 24+, `docker compose` | Modes A and B, `make test` (Testcontainers), building the image |
| Java (JDK) | 25 or newer | Mode B, building the jar. Maven comes with the repo (`./mvnw`) |
| Node.js + npm | 24 or newer | Mode B, building the UI |
| GNU make | any | The `make` shortcuts (optional: every target is a plain command in the `Makefile`) |
| git | any | Cloning |

Check them:

```bash
docker --version && docker compose version
java -version        # 25+
node -v              # v24+
```

## Ports

| Port | Used by | Change with |
| --- | --- | --- |
| 8095 | Hawkeye (API + UI) | `PORT` |
| 5174 | Vite dev server (dev only) | `frontend/vite.config.ts` (`API_TARGET` points its proxy at another backend) |
| 19092, 29092, 39092 | Local Kafka brokers, from the host | `docker-compose.yml` (`ports` and `KAFKA_ADVERTISED_LISTENERS`) |
| 9092 / 9093 | Kafka inside the compose network (clients / controllers) | not published |
| 8195 | Hawkeye in kind (`make port-forward`, dev) | `LOCAL_PORT` in the Makefile |

Check that nothing else is using them before you start:

```bash
ss -ltn | grep -E ':(8095|5174|19092|29092|39092)\b' || echo "ports free"
```

## Setup: choose a mode

Clone the repository first:

```bash
git clone https://github.com/Himanshu-Koshti-lab/hawkeye.git
cd hawkeye
```

### A. Everything in Docker (quickest)

```bash
make up            # = docker compose up -d --build --wait
```

The first run builds the image (a few minutes: npm and Maven download their dependencies), then starts three brokers,
waits until they are healthy, and starts Hawkeye. Open <http://localhost:8095>.

Test producers and consumers are on in this stack (`HAWKEYE_DEV_PRODUCERS=true`, `HAWKEYE_DEV_CONSUMERS=true`). Stop with `make down`.

### B. Development (hot reload)

Three terminals:

```bash
make kafka         # 1. brokers on localhost:19092, :29092, :39092 (waits until healthy)
make backend       # 2. Spring Boot on :8095, test producers and consumers on
make frontend      # 3. npm install + Vite on http://localhost:5174
```

Open <http://localhost:5174>. Changes to the UI reload in the browser. Restart `make backend` after Java changes.

### C. Hawkeye only, against an existing cluster

As a jar:

```bash
make build                                   # UI + jar, development consumers off
KAFKA_BOOTSTRAP_SERVERS=broker1:9092,broker2:9092 \
KAFKA_CLUSTER_NAME=staging \
KAFKA_READ_ONLY=true \
java -jar backend/target/hawkeye-*.jar
```

As a container:

```bash
make image                                   # hawkeye:<version>
docker run -d --name hawkeye -p 8095:8095 \
  -e KAFKA_BOOTSTRAP_SERVERS=broker1:9092,broker2:9092 \
  -e KAFKA_CLUSTER_NAME=staging -e KAFKA_READ_ONLY=true \
  -v hawkeye-data:/data \
  --memory 768m \
  hawkeye:0.2.0
```

The brokers' **advertised** addresses must be reachable from wherever Hawkeye runs. `localhost` inside a container
is the container itself: use the broker host names, or `host.docker.internal` for brokers on your machine.

For SASL / TLS or several clusters, see [configuration.md](configuration.md).

### D. In the kind cluster, with Kafka

The repo also deploys the environment's Kafka. In the namespace `infra-$ENV` (dev: `infra-dev`) it runs Hawkeye and a
3-node Kafka cluster run by the [Strimzi](https://strimzi.io) operator. Each node is broker and controller (KRaft),
sized like the compose brokers. Manifests are in `deploy/`:

| Path | What |
| --- | --- |
| `deploy/strimzi/` | Strimzi operator 1.3.1 in `strimzi-system`, once per cluster. It watches `infra-dev`, `infra-qa` and `infra-prod` (RoleBindings in `watched-namespaces.yaml`) |
| `deploy/base/kafka.yaml` | `Kafka` + `KafkaNodePool`: Kafka 4.3.2, 3 replicas, 1Gi volume each, RF 3 / min ISR 2 |
| `deploy/base/hawkeye.yaml` | Hawkeye: Deployment, Service, 64 MiB volume for clusters added in the UI |
| `deploy/overlays/dev/` | namespace `infra-dev` (shared namespace objects), Kafka open to dev namespaces only |

```bash
make deploy        # Strimzi operator → image → kind load → kubectl apply -k → wait for Kafka and Hawkeye
make port-forward  # http://localhost:8195
make status        # Kafka, its pods and volumes, Hawkeye
```

The first deploy pulls the operator and Kafka images and forms the quorum, which takes a few minutes.

- Apps connect to `kafka-kafka-bootstrap.infra-dev.svc:9092` (plain text). Strimzi's NetworkPolicy for that port
  lets in only namespaces labelled `env: dev`, so qa and prod cannot reach dev's Kafka. EDS and ERS in `product-dev`
  use it.
- `make undeploy` deletes Hawkeye and the Kafka cluster but keeps Kafka's volumes (`deleteClaim: false`), so a new
  deploy keeps the topics. To wipe them: `kubectl -n infra-dev delete pvc -l strimzi.io/cluster=kafka`.
- There are no topic or user operators: create topics in Hawkeye, or let apps create theirs on start-up.
- Test producers and consumers are off in kind. Turn them on with `HAWKEYE_DEV_PRODUCERS` / `HAWKEYE_DEV_CONSUMERS`
  in the overlay.
- The Docker brokers are still the cluster for local runs (`make kafka`, modes A to C). Kind no longer uses them.
- There is no sign-in: in kind, Hawkeye is reachable only by port-forward and from pods of the same environment.

## First-run check

1. **Health**: `curl -s localhost:8095/actuator/health` returns `{"status":"UP",...}`.
2. **Cluster**: `curl -s localhost:8095/api/clusters` lists `local` (or your cluster). The top bar in the UI shows
   3 brokers, the controller, and 0 under-replicated and 0 offline partitions.
3. **Create a topic**: Topics → **+ New topic**, or:

   ```bash
   curl -s -X POST localhost:8095/api/clusters/local/topics -H 'Content-Type: application/json' \
     -d '{"name":"orders","partitions":6,"replicationFactor":3,"configs":{}}'
   ```

4. **See it move**: open **Overview → Live flow**, pick `orders`, choose `10/s` and click **+ producer**, then click
   **+ consumer** two or three times. Violet dots go to the partition leaders, grey dots to the followers, and green
   dots to the consumers. Each test producer and consumer has ▶ / ❚❚ / ✕ buttons on the diagram to start, stop and
   delete it. (These need `HAWKEYE_DEV_PRODUCERS=true` and `HAWKEYE_DEV_CONSUMERS=true`: on in modes A and B.)
   **Producer → Test producers** has the full form: key and value templates, a fixed partition, several instances.
5. Click **■ stop all** when you are done. Stopped producers and consumers stay listed, to start again.

## Configuration you will likely touch

| Variable | Default | When to set it |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092,localhost:29092,localhost:39092` | Pointing at another cluster |
| `KAFKA_CLUSTER_NAME` / `KAFKA_READ_ONLY` | `local` / `false` | Naming it; protecting shared or production clusters |
| `HAWKEYE_DEV_PRODUCERS` | `false` (on in `make backend` and compose) | Test producers and **+ producer** in Live flow. They write real records until stopped: keep off on shared clusters |
| `HAWKEYE_DEV_CONSUMERS` | `false` (on in `make backend` and compose) | Test consumers and **+ consumer** in Live flow. They join real groups and commit offsets: keep off on shared clusters |
| `HAWKEYE_DATA_DIR` | `~/.hawkeye` (`/data` in the image) | Where `clusters.json` goes; empty keeps added clusters in memory only |
| `PORT` | `8095` | Port clash |

The full list is in [configuration.md](configuration.md).

## Data, persistence and reset

| What | Where | Kept across restarts? |
| --- | --- | --- |
| Clusters added in the UI | `~/.hawkeye/clusters.json`, or the `hawkeye-data` volume (`/data`) in Docker | Yes |
| Topics and messages (local Kafka) | Volumes `hawkeye_kafka-1..3` | Yes, until `make kafka-reset` |
| Test producers and consumers | Memory | No: gone when Hawkeye stops |

```bash
make down          # stop the Docker stack, keep data
make kafka-down    # stop only the brokers
make kafka-reset   # remove brokers and volumes: deletes ALL topics and messages
make clean         # delete build output (backend/target, frontend/dist)
```

## Development sizing vs production

Everything in this repo that runs Kafka or launches Hawkeye for you is tuned for development: small and quick to
start, not fast.

| Where | Development setting | Why it is fine for development |
| --- | --- | --- |
| `docker-compose.yml`, brokers | Heap `-Xms64m -Xmx256m`, serial GC, C1 compiler only (`-XX:TieredStopAtLevel=1`), 512 KiB thread stacks | Little data and little traffic; GC pauses don't matter |
| | 6 partitions for `__consumer_offsets`, `__transaction_state` and `__share_group_state` (default 50 each) | A few groups. **Only takes effect when the cluster is created**: run `make kafka-reset` once to get it on an existing cluster (deletes all topics) |
| | 2 network, 2 I/O and 4 background threads (default 3 / 8 / 10) | A handful of clients |
| | No GC log (`EXTRA_ARGS: -name kafkaServer`); `mem_limit: 640m` per broker | The default GC log keeps up to 1 GB per broker |
| `docker-compose.yml`, Hawkeye | `mem_limit: 512m` (heap ~300 MiB from `MaxRAMPercentage=60`) | One user |
| `Makefile`, `make backend` | Maven `-Xmx192m`; the app `-Xms64m -Xmx256m`, serial GC, C1 only | Same; override with `make backend DEV_JVM_ARGS="…"` or `DEV_MAVEN_OPTS="…"` |
| UI | Polling stops while the tab is hidden; Live flow reads consumer groups every 2 s instead of every second | Same in production: it only removes wasted load |

### Taking it to production

The compose Kafka cluster is **not** a production cluster: use your managed or platform Kafka, and point Hawkeye at it.
For Hawkeye itself:

- **Run the image, not `make backend`.** It needs no flags: the JVM sizes itself from the container memory limit
  (`MaxRAMPercentage=60`, serial GC, C1 only). Give it `requests: {cpu: 100m, memory: 384Mi}` and
  `limits: {memory: 768Mi}`, or more if many people tail topics at once (see [Container limits](#container-limits)).
- **Leave `HAWKEYE_DEV_PRODUCERS` and `HAWKEYE_DEV_CONSUMERS` off** (the default). Test producers write real records
  until stopped, and test consumers join real groups and commit offsets. Mark clusters `KAFKA_READ_ONLY=true`
  wherever writes matter: both are refused there.
- **Mount `/data`** (or set `HAWKEYE_DATA_DIR`) so clusters added in the UI survive restarts.
- **Probes**: `/actuator/health/liveness` and `/actuator/health/readiness`.
- **There is no sign-in yet.** Keep Hawkeye behind your VPN or SSO proxy, or on a trusted network, until
  authentication lands (first item on the roadmap).
- If you run your own brokers, start from Kafka's defaults (G1 GC, a heap of 4–6 GB, the default partition and
  thread counts), not from this compose file.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| `Cannot reach local at localhost:19092…` | The brokers are not up yet. Run `make kafka` and wait for "healthy", or check `docker compose ps` |
| Brokers keep restarting, or containers exit with code 137 | Out of memory: Docker has too little (give it at least 2 GB), or you loaded a broker past its 640 MiB cap. For heavy local tests, raise `KAFKA_HEAP_OPTS` and `mem_limit` in `docker-compose.yml` |
| `__consumer_offsets` still has 50 partitions | The cluster was created before the tuning. `make kafka-reset` then `make kafka` (deletes all topics and messages) |
| Hawkeye in Docker cannot reach brokers on `localhost` | Inside a container, localhost is the container itself. Use broker host names or `host.docker.internal` |
| A cluster is added, but reads time out | The brokers advertise addresses Hawkeye cannot reach. "Test connection" in the Add cluster dialog lists the advertised addresses |
| `release version 25 not supported` while building | The JDK is older than 25. Check `java -version` and `JAVA_HOME` |
| Vite fails to start, or shows syntax errors in `node_modules` | Node older than 24. Upgrade, then delete `frontend/node_modules` and run `make frontend` again |
| **+ producer** or **+ consumer** is greyed out | `HAWKEYE_DEV_PRODUCERS` / `HAWKEYE_DEV_CONSUMERS` is off, or the cluster is read-only |
| Port 8095 / 5174 already in use | Another Hawkeye is running, or set `PORT=…` (and start Vite with `API_TARGET=http://localhost:<port>`) |
| Live flow is slow on an old laptop | Use **❚❚ motion** to pause the dots (the numbers keep updating), or stop some test producers |

> **Security:** Hawkeye has no sign-in yet. Anyone who can reach port 8095 can create, purge and delete topics on
> every writable cluster. Keep it on localhost or a trusted network, and mark shared clusters read-only.
