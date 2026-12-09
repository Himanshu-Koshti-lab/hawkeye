# Changelog

## Unreleased

- Configs (topic and broker) are grouped by the dots in their names: `segment.bytes` and `segment.ms` sit under a
  folding `segment` group. Single-branch prefixes merge (`local.retention`), groups of one config are not made,
  each group shows how many configs it holds and how many are set. Searching or "not default only" opens every
  group with a match; "Expand all" / "Collapse all" in the toolbar.

## 0.1.0 — 2026-12-09

First release.

- Clusters: from configuration or added in the UI (checked before saving, kept in `clusters.json`), read-only mode
- Overview: brokers, active KRaft controller, topics, partitions, under-replicated / offline partitions, disk use
- Brokers: load and disk per broker; all configs, with dynamic ones editable
- Topics: list, search, create (partitions, replication, retention, cleanup policy, any config), add partitions,
  purge, delete; partition leaders, replicas, ISR and offsets; topic configs editable
- Messages: latest / earliest / from offset / from time, per partition, search in key, value and headers, JSON
  pretty-printed, binary as base64, live tail over server-sent events
- Produce: key, value, headers, partition, batches with `{{n}}`
- Consumer groups: state, members, lag per partition, reset to earliest / latest, delete
- Local 3-broker KRaft cluster in docker compose; multi-stage Docker image, non-root
