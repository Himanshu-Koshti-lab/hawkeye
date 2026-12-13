# Development

You need Docker, Java 25+ and Node 24+ ([versions and checks](initialsetup.md#software-prerequisites)). Run each of
these in its own terminal, then open http://localhost:5174. The UI reloads as you edit; restart
`make backend` after backend changes:

```bash
make kafka         # brokers on localhost:19092, :29092, :39092
make backend       # Spring Boot on :8095, dev profile, users in Hawkeye's PGaas database from kind
make frontend      # Vite on http://localhost:5174 (proxies /api to :8095)
```

`make backend` reads the Secret `hawkeye-db` from kind and port-forwards PGaas's PostgreSQL to `localhost:15432`
(`scripts/pgaas-db.sh`), so Hawkeye must have been deployed to kind once (`make deploy`). The local run and the kind
Hawkeye then share the same users. The dev profile lists `admin` / `admin@dev` and `viewer` / `viewer@dev` on the
login page: one click signs in.

Other targets: `make test` (backend tests, which start their own Kafka and PostgreSQL in Docker, plus the UI type check and lint),
`make build` (a single jar with the UI inside), `make image`, `make down`, `make kafka-reset` (deletes all Kafka data).

Machine sizing for the development stack, and how it differs from production:
[initialsetup.md](initialsetup.md#development-sizing-vs-production).

## Layout

| Path | What |
| --- | --- |
| `backend/` | Spring Boot 4 app (Java 25): REST API, Kafka clients |
| `frontend/` | React 19 + Vite UI; `npm run dev` on :5174, `npm run build` → `frontend/dist` |
| `docker-compose.yml` | 3-node KRaft Kafka (`make kafka`) and Hawkeye (`make up`) |
| `docs/` | These pages; `docs/screenshots/` is used by the README and PRs |

More on the design: [architecture.md](architecture.md).

## Releasing

1. A PR that bumps the version in `backend/pom.xml`, `frontend/package.json` and `frontend/package-lock.json`, and
   renames the CHANGELOG's *Unreleased* section to the version and date.
2. After it is merged: `make build` on `main`. Use `make build`, not `mvn package` alone: the jar bundles whatever is
   in `frontend/dist`, and `make build` rebuilds it first.
3. An annotated tag `vX.Y.Z` (`Hawkeye X.Y.Z`) on the merge commit, then a GitHub release with that title, the
   CHANGELOG section as notes and `backend/target/hawkeye-X.Y.Z.jar` attached.
