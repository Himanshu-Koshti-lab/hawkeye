# Configuration

`backend/src/main/resources/application.yml`; every setting can be overridden with environment variables.

| Setting | Default | |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092,localhost:29092,localhost:39092` | The built-in `local` cluster |
| `KAFKA_CLUSTER_NAME` / `KAFKA_READ_ONLY` | `local` / `false` | Its name, and whether it is read-only |
| `HAWKEYE_DATA_DIR` | `~/.hawkeye` (`/data` in Docker) | Where clusters added in the UI are saved; empty = keep them in memory only |
| `HAWKEYE_PRODUCER_NAME_HEADERS` | `producer,app,application,service,source,client-id,ers-producer` | Live flow names a producer by the first of these headers on the record it wrote last (brokers keep no client id) |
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

For machine sizing, ports and the settings most people change first, see [initialsetup.md](initialsetup.md).
