# How it works

- **Backend** (`backend/`, Spring Boot 4.2, Java 25): uses the plain Kafka client, not Spring Kafka, because clusters
  are added at runtime. Each cluster gets one shared `Admin` client and one `Producer` (`acks=all`). Every read or
  live tail opens its own short-lived consumer **without a group id**: it reads assigned partitions and commits
  nothing, so browsing never shows up as a consumer group and never moves anyone's offsets. Live tails run on
  virtual threads; at most 20 are open at once, each closes after 30 minutes.
- **Frontend** (`frontend/`, React 19 + Vite, no UI library): the same design tokens, JetBrains Mono and light
  theme as Red Skull (light only, no theme switch). What you have selected (cluster, view, topic, tab) is kept in the URL, so you can bookmark
  or share a view.
- **Packaging**: `make build` puts the UI into the jar (`frontend/dist` → `static/`). The Docker image is
  multi-stage and runs as a non-root user (uid 10001).
- **Local Kafka**: `docker-compose.yml` runs three `apache/kafka:4.2.0` nodes in KRaft combined mode. Replication
  factor 3, `min.insync.replicas` 2, and auto topic creation off.
