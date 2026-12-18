# Configuration

`backend/src/main/resources/application.yml`; every setting can be overridden with environment variables.

| Setting | Default | |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092,localhost:29092,localhost:39092` | The built-in `local` cluster |
| `KAFKA_CLUSTER_NAME` / `KAFKA_READ_ONLY` | `local` / `false` | Its name, and whether it is read-only |
| `HAWKEYE_DATA_DIR` | `~/.hawkeye` (`/data` in Docker) | Where clusters added in the UI are saved; empty = keep them in memory only |
| `HAWKEYE_PRODUCER_NAME_HEADERS` | `producer,app,application,service,source,client-id,ers-producer` | Live flow names a producer by the first of these headers on the record it wrote last (brokers keep no client id) |
| `HAWKEYE_GENERATOR` | `false` (`true` with the `dev` profile and in the kind dev overlay) | **Generate Events**: lets ADMINs write test events (e.g. card swipes for EDS) to topics. Writes real records: development only |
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

## Sign-in

Users and their sign-in history are in PostgreSQL; Flyway creates the tables (`hk_user`, `hk_login_event`) at start.
How the login works and what each role may do: [security.md](security.md).

| Setting | Default | |
| --- | --- | --- |
| `SPRING_DATASOURCE_URL` / `_USERNAME` / `_PASSWORD` | none (required) | The database. In kind, pgaas-agent writes them to the Secret `hawkeye-db`; locally `make backend` gets them from it (`scripts/pgaas-db.sh`); `make up` uses the compose Postgres |
| `HAWKEYE_ADMIN_PASSWORD` / `HAWKEYE_VIEWER_PASSWORD` | blank (random, printed in the log once) | **Seed** passwords for `admin` (ADMIN) and `viewer` (VIEWER), used only when the user doesn't exist yet. Plain or `{bcrypt}...` |
| `HAWKEYE_MAX_FAILED_ATTEMPTS` / `HAWKEYE_LOCK_MINUTES` | `5` / `15` | Wrong passwords in a row that lock an account, and for how long |
| `HAWKEYE_RATE_LIMIT_ATTEMPTS` / `HAWKEYE_RATE_LIMIT_WINDOW_SECONDS` | `10` / `300` | Sign-in and password-change attempts per client address in the window, then `429` |
| `HAWKEYE_SECURITY_DEV_QUICK_LOGIN` | `false` (`true` in the `dev` profile and the kind dev overlay) | Lists the seed accounts with their passwords on the login page. Development only |
| `HAWKEYE_HEIMDALL_CLIENT_SECRET` | blank (off) | Hawkeye's client secret at Heimdall. Set = **Sign in with Heimdall** on, next to passwords ([security.md](security.md#sign-in-with-heimdall)). In kind from the optional Secret `hawkeye-heimdall` (`make heimdall-secret`) |
| `HAWKEYE_HEIMDALL_CLIENT_ID` | `hawkeye` | Hawkeye's client id at Heimdall |
| `HEIMDALL_ISSUER` | `http://localhost:8196` | Heimdall's address as browsers see it, and the `iss` of its tokens |
| `HEIMDALL_URL` | the issuer | Where Hawkeye itself reaches Heimdall for tokens and keys (kind: `http://heimdall.infra-dev.svc.cluster.local:8096`) |
| `HAWKEYE_HEIMDALL_ADMINS` / `HAWKEYE_HEIMDALL_VIEWERS` | blank | Heimdall account ids (`sub`), comma-separated, that sign in as ADMIN / VIEWER. Other accounts are refused |

Sessions time out after 30 minutes idle (`server.servlet.session.timeout`). More users, or other roles:

```yaml
hawkeye:
  security:
    users:
      - {username: admin, password: '{bcrypt}$2a$12$...', roles: ADMIN}
      - {username: alice, password: '${ALICE_PASSWORD}', roles: VIEWER}
```

For machine sizing, ports and the settings most people change first, see [initialsetup.md](initialsetup.md).
