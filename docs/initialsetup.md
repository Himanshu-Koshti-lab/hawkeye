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

Measured on the local compose stack (3 brokers, a 6-partition RF 3 topic at ~50 records/s, the Live flow screen open,
about 20 test consumers running):

| Process | Memory (RSS) | CPU | Notes |
| --- | --- | --- | --- |
| Kafka broker (each of 3) | ~540 MiB | 2–4 % of one core | Heap fixed at 384 MiB (`KAFKA_HEAP_OPTS`); the rest is metaspace, threads and buffers |
| Hawkeye backend | ~330 MiB | 3–6 % of one core | Grows with open live tails (max 20) and test consumers (max 20) |
| Maven (`make backend` only) | ~460 MiB | idle | The `spring-boot:run` launcher; not there when running the jar or the image |
| Browser tab, Live flow | modest | one core briefly at 50/s | Up to 700 animated dots; pause motion on slow machines |

### Disk

| Item | Size |
| --- | --- |
| `apache/kafka:4.2.0` image | 678 MB |
| `hawkeye` runtime image | 560 MB |
| Build-time images (`node:24-alpine`, `eclipse-temurin:25-jdk`), Docker mode only | ~0.7 GB (estimate) |
| Kafka data volumes | ~1.2 GB each at first start, mostly pre-allocated index files for the 50 `__consumer_offsets` partitions; grows with your data |
| `~/.m2` Maven cache (dev) | ~570 MB |
| `frontend/node_modules` (dev) | ~100 MB |
| Hawkeye jar | 44 MB |

### Recommended machine

| Mode | CPU | Free memory | Free disk |
| --- | --- | --- | --- |
| **A. Everything in Docker** (Kafka ×3 + Hawkeye) | 2 cores (4 recommended) | 3 GB (4 GB recommended) | 6 GB |
| **B. Development** (Kafka ×3 in Docker, backend + Vite on the host) | 4 cores | 4 GB (6 GB recommended) | 7 GB |
| **C. Hawkeye only**, against an existing cluster | 1 core | 512 MB | 100 MB (jar) or 600 MB (image) |

On macOS and Windows, Docker Desktop's VM must have this memory assigned (Settings → Resources), not only the host.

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

Test consumers are on in this stack (`HAWKEYE_DEV_CONSUMERS=true`). Stop with `make down`.

### B. Development (hot reload)

Three terminals:

```bash
make kafka         # 1. brokers on localhost:19092, :29092, :39092 (waits until healthy)
make backend       # 2. Spring Boot on :8095, test consumers on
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

For SASL / TLS or several clusters, see [Configuration](../README.md#configuration) in the README.

## First-run check

1. **Health**: `curl -s localhost:8095/actuator/health` returns `{"status":"UP",...}`.
2. **Cluster**: `curl -s localhost:8095/api/clusters` lists `local` (or your cluster). The top bar in the UI shows
   3 brokers, the controller, and 0 under-replicated and 0 offline partitions.
3. **Create a topic**: Topics → **+ New topic**, or:

   ```bash
   curl -s -X POST localhost:8095/api/clusters/local/topics -H 'Content-Type: application/json' \
     -d '{"name":"orders","partitions":6,"replicationFactor":3,"configs":{}}'
   ```

4. **See it move**: open **Overview → Live flow**, pick `orders`, set **generate** to `10/s`, then click
   **+ consumer** two or three times. Violet dots go to the partition leaders, grey dots to the followers, and green
   dots to the consumers. (**+ consumer** needs `HAWKEYE_DEV_CONSUMERS=true`: on in modes A and B.)
5. Stop the generator (**off**) and the consumers (**stop consumers**) when you are done.

## Configuration you will likely touch

| Variable | Default | When to set it |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092,localhost:29092,localhost:39092` | Pointing at another cluster |
| `KAFKA_CLUSTER_NAME` / `KAFKA_READ_ONLY` | `local` / `false` | Naming it; protecting shared or production clusters |
| `HAWKEYE_DEV_CONSUMERS` | `false` (on in `make backend` and compose) | Test consumers and **+ consumer** in Live flow. They join real groups and commit offsets: keep off on shared clusters |
| `HAWKEYE_DATA_DIR` | `~/.hawkeye` (`/data` in the image) | Where `clusters.json` goes; empty keeps added clusters in memory only |
| `PORT` | `8095` | Port clash |

The full list is in the README's [Configuration](../README.md#configuration) section.

## Data, persistence and reset

| What | Where | Kept across restarts? |
| --- | --- | --- |
| Clusters added in the UI | `~/.hawkeye/clusters.json`, or the `hawkeye-data` volume (`/data`) in Docker | Yes |
| Topics and messages (local Kafka) | Volumes `hawkeye_kafka-1..3` | Yes, until `make kafka-reset` |
| Test consumers, the Live flow generator | Memory | No: gone when Hawkeye stops or the tab closes |

```bash
make down          # stop the Docker stack, keep data
make kafka-down    # stop only the brokers
make kafka-reset   # remove brokers and volumes: deletes ALL topics and messages
make clean         # delete build output (backend/target, frontend/dist)
```

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| `Cannot reach local at localhost:19092…` | The brokers are not up yet. Run `make kafka` and wait for "healthy", or check `docker compose ps` |
| Brokers keep restarting, or containers exit with code 137 | Not enough memory for Docker. Each broker needs ~550 MiB; give Docker at least 3 GB |
| Hawkeye in Docker cannot reach brokers on `localhost` | Inside a container, localhost is the container itself. Use broker host names or `host.docker.internal` |
| A cluster is added, but reads time out | The brokers advertise addresses Hawkeye cannot reach. "Test connection" in the Add cluster dialog lists the advertised addresses |
| `release version 25 not supported` while building | The JDK is older than 25. Check `java -version` and `JAVA_HOME` |
| Vite fails to start, or shows syntax errors in `node_modules` | Node older than 24. Upgrade, then delete `frontend/node_modules` and run `make frontend` again |
| **+ consumer** is greyed out | `HAWKEYE_DEV_CONSUMERS` is off, or the cluster is read-only |
| Port 8095 / 5174 already in use | Another Hawkeye is running, or set `PORT=…` (and start Vite with `API_TARGET=http://localhost:<port>`) |
| Live flow is slow on an old laptop | Use **❚❚ motion** to pause the dots (the numbers keep updating), or use a lower generator rate |

> **Security:** Hawkeye has no sign-in yet. Anyone who can reach port 8095 can create, purge and delete topics on
> every writable cluster. Keep it on localhost or a trusted network, and mark shared clusters read-only.
