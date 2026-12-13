# Features

What each screen does, in the sidebar's order: **Overview** (Live flow, Browse messages), **Kafka management**
(Topics, Brokers), **Producer** (Producers), **Consumer** (Consumers) and **Development** (Test producers, Test
consumers). Setup is in [initialsetup.md](initialsetup.md), settings in [configuration.md](configuration.md).

| Area | What you can do |
| --- | --- |
| **Clusters** | Several clusters side by side. Some come from configuration, and you can add more in the UI by bootstrap servers (Hawkeye checks that the cluster answers first). Clusters added in the UI are saved in `clusters.json`. A cluster can be **read-only**: you can browse it, but writes are refused. |
| **Top bar** | One row above every screen, as in Red Skull: the cluster name (and a read-only tag), then a compact strip: a health dot with KRaft and the active controller (cluster id, bootstrap servers and read-only on hover), brokers (their addresses on hover), topics (+ internal), partitions with a health bar (in sync / under-replicated / offline, named when not 0) and size on disk. Each fact is shown once: the sidebar has no counts. |
| **Live flow** | One topic drawn as producers → brokers (each partition's leader and followers) → consumer groups and their members, with dots moving as records are written, replicated and read, driven by offsets polled every second. **+ producer** (2, 10 or 50 records/s) and **+ consumer** start test clients from here, and every test producer and consumer on the diagram has its own ▶ start, ❚❚ stop and ✕ delete buttons. Each partition row shows the records it holds now (count and bar; the offset range on hover). Each broker's **⌫** cleans it: deletes the records of the partitions it leads, and with them the follower copies on other brokers, after a confirm that names the partitions and the record count; the topic and its offsets stay. Each **application producer** is its own node with its write rate: the brokers know every idempotent or transactional producer (the Kafka client default since 3.0) by producer id and count its records per partition. It is named by its `transactional.id`, else by a header on its records (`producer`, `app`, `application`, `service`, `source`, `client-id`, see `HAWKEYE_PRODUCER_NAME_HEADERS`), else shown as *producer &lt;id&gt;*: set a `producer` header in your apps to see their names. Producers idle for 5 minutes drop off. Only writes no producer claims (clients with idempotence off) show as *Other producers*. Wheel or `+`/`-` to zoom, drag to pan, `0` or double-click to fit. |
| **Brokers** | Each broker with its address, rack, leader partitions, replicas and disk use. You can view all of a broker's configs and edit the **dynamic** ones (applied at once, no restart); static ones are shown as read-only. |
| **Topics** | List, search and show internal topics. Create a topic with partitions, replication factor, retention, cleanup policy and any other configs. Add partitions, purge every message (the topic stays) or delete the topic; destructive actions ask you to type the name. |
| **Browse messages** | Read the newest or oldest messages, from an offset or from a time, per partition or all. Search key, value and headers. JSON values are pretty-printed and colour-coded, and binary data is shown as base64. **Live** mode streams new messages as they arrive (server-sent events). |
| **Produce** (topic panel) | A topic's **Produce** tab sends a key, value, headers and partition (or lets the key choose). Count > 1 sends a batch, and `{{n}}` becomes 1, 2, … for test data. |
| **Partitions** | Leader, replicas (out-of-sync ones marked), ISR, earliest and latest offsets per partition. |
| **Topic configs** | Every config with its source; edit or reset the overrides. |
| **Producers** | Every producer writing to the cluster, as the partition leaders know them: producer id, idempotent / transactional / in a transaction, topics, records/s, records sent and last write (active ones, written in the last minute, have a green dot). Click one for its partitions: records, last write and the start offset of an open transaction. Kafka keeps this for idempotent and transactional producers (the client default since Kafka 3.0) for a day after their last write (`producer.id.expiration.ms`), and has no client id for them; producers with `enable.idempotence=false` are not listed. |
| **Consumers** | Consumer groups and their consumers in one list: each group with its state, topics and lag, and under it every active consumer with its partitions and host. Search by group, consumer (client id or host) or topic. Click a group for its offsets and lag per partition (with the consumer that owns each); reset an inactive group to the earliest or latest offset, or delete it. Each topic also has a **Consumers** tab listing the groups that read it. |
| **Test producers** (Development) | Start test producers on a topic: records per second (up to 1,000), a key and value template (`{{n}}`, `{{ts}}`, `{{uuid}}`), a fixed partition or by key, and several instances at once. Each one shows, live: records acknowledged, rate against target with a 60-second chart, acknowledgement latency (`acks=all`), errors, records in flight, per-partition counts and the last record. Stop, start again (same client id; numbering carries on) and delete. Off unless `HAWKEYE_DEV_PRODUCERS=true` (`make backend` and docker compose set it). |
| **Test consumers** (Development) | Start test consumers in a group on a topic, from the earliest or latest offset, optionally slowed down per message. Each one shows what it reads, live: messages consumed, messages/second with a 60-second chart, lag, data read, latency from produce to read, rebalances, its partitions and the last message. Add instances to a group to watch partitions being shared out; stop and remove them. Off unless `HAWKEYE_DEV_CONSUMERS=true` (`make backend` and docker compose set it). |

## Screenshots

![Topics and messages](screenshots/01-topics-messages.png)

| | |
| --- | --- |
| ![Producers: every producer id, one open](screenshots/16-producers.png) | ![Consumers: groups with their consumers](screenshots/17-consumers.png) |
| ![Sidebar: Overview to Development, Browse messages](screenshots/18-sidebar-overview.png) | ![Top bar, dark](screenshots/19-topbar.png) |
| ![Top bar, light](screenshots/20-topbar-light.png) | |

| | |
| --- | --- |
| ![Partitions](screenshots/02-partitions.png) | ![Produce](screenshots/03-produce-light.png) |
| ![Brokers](screenshots/04-brokers.png) | ![Consumer groups](screenshots/05-consumer-groups-light.png) |
| ![Test consumers](screenshots/06-dev-consumers.png) | ![Browse messages](screenshots/09-browse-messages.png) |
| ![Add cluster](screenshots/08-add-cluster.png) | ![Collapsed sidebar](screenshots/07-sidebar-collapsed.png) |
| ![Live flow](screenshots/10-live-flow.png) | ![Live flow zoomed in](screenshots/11-live-flow-zoom.png) |
| ![Test producers](screenshots/12-dev-producers.png) | ![Clean broker: confirm](screenshots/14-clean-broker-confirm.png) |
| ![Live flow before cleaning broker 1](screenshots/13-clean-broker-before.png) | ![After cleaning broker 1: P2 and P3 at 0](screenshots/15-clean-broker-done.png) |
