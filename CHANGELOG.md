# Changelog

## 1.4.1 — 2026-12-23
### Changed
- **Bolder text.** The base font weight is 500 instead of 400, so body text no longer looks faint.

## 1.4.0 — 2026-12-22
### Added
- **About** (`ⓘ About` at the top right, `#about`): how an app shows up in Hawkeye. A moving diagram plays the messages
  between your app and Hawkeye in order, followed by the steps with copyable snippets, code examples and a
  who-talks-to-whom table. No API change.

### Removed
- **Dark theme.** Hawkeye is light only: the Dark / Light switch is gone from the login page and the profile menu,
  and a saved `hawkeye.theme` choice is ignored.

### Fixed
- The login page's password box had no input style (a plain white box); it now matches the username box.

## 1.3.0 — 2026-12-20
### Changed
- **Generate Events moved into Live flow.** It is no longer a sidebar screen: a floating bar next to the zoom
  buttons starts or stops a stream to the topic on screen (events per second, ▶ Start / ■ Stop, sent count while it
  runs). **✦** opens the rest: the share built to be rejected, *Send one kind* (N events of one scenario) and the
  streams running on other topics, each with its own stop. Drag it by **⠿** anywhere over the diagram and resize
  it from its top-left corner; place and size are remembered, and double-clicking ⠿ puts it back beside zoom. Old `?v=generate` links open Live flow. The bar shows only
  when the server runs with `HAWKEYE_GENERATOR=true`.

## 1.2.0 — 2026-12-19
### Changed
- **Ocean-blue palette.** The accent is now the shared scale `#0077b6 #0096c7 #00b4d8 #48cae4 #90e0ef #ade8f4
  #caf0f8` (cyan on dark with dark text on solid buttons, deep ocean blue on light), like Vault Manager 2.5.0.
  Highlights, glows, the avatar and the favicon follow it; status colours are unchanged.
- **Light theme by default.** Until you pick one with the Dark / Light switch, the app opens in the light theme
  (it used to follow the system setting). A saved choice is kept.

## 1.1.0 — 2026-12-19

### Changed
- **pgaas-agent runs as a sidecar in Hawkeye's pod**, like EDS, ERS, Falcon, Heimdall, RPaaS and Vault Manager,
  instead of as a Deployment of its own. It starts before Hawkeye (native sidecar: an init container with
  `restartPolicy: Always`) and listens on 9080 in the pod. Only the agent container gets a service-account token
  (projected volume `agent-sa`); the app still has none. The Service `hawkeye-pgaas-agent` keeps its name and port
  8080 (now selecting the Hawkeye pod, `publishNotReadyAddresses` on), so the PGaas registry entry is unchanged.
  `make deploy` deletes the old `hawkeye-pgaas-agent` Deployment. Its logs: `kubectl logs deploy/hawkeye -c pgaas-agent`.
- **Full width.** The views use the whole window, as in Red Skull: no padding and no frame round the list and its
  panel, no gap under the top bar. One line separates the list from an open panel; Generate Events' cards are bands.

## 1.0.0 — 2026-12-18

### Breaking
- **kind dev runs the Spring profile `dev`** (`SPRING_PROFILES_ACTIVE=dev` in `deploy/overlays/dev/`), and **quick login
  is off**: the login page no longer lists accounts with their passwords, in kind or locally (`make backend`,
  `make run`, `make up`). The `dev` profile only sets known seed passwords for users not yet in the database.
  `HAWKEYE_SECURITY_DEV_QUICK_LOGIN=true` still turns quick login on for a local run.

### Added
- **Generate Events** (sidebar → Producer): test events written to a topic by Hawkeye's server, from a preset. The
  first preset, **Card swipe (EDS)**, is EDS's test generator moved here (EDS 4.0.0 drops its own): the same 13
  scenarios (valid, malformed, duplicate, bad Luhn digit, unknown / inactive / blocked / lost-stolen / closed /
  expired card, expiry mismatch, invalid amount, over the limit) and the same test cards. A **stream** (N/s, max 500,
  a share built to be rejected) runs on the server per topic until stopped; **Send one kind** writes N events of one
  scenario. Records carry `producer: hawkeye-generator`, so Live flow names them. ADMIN only; off unless
  `HAWKEYE_GENERATOR=true`, which the `dev` profile and the kind dev overlay set. API under
  `/api/clusters/{id}/generator`.

- **Live flow follows the records on (chain).** When an app reads the topic in a consumer group and writes another
  topic under the same name (a producer named by its `transactional.id` or a record header such as `ers-producer`),
  the next topic is drawn to the right as a stage of its own, up to 3 topics. In kind: `card-swipes` → **eds** →
  `card-swipes-approved` → Falcon's group. The app's group becomes a **processor**: what it reads goes into a
  spinning gear (yellow *process* dots), its writes leave from there, and it shows `in → out` and the share passed on
  (the rest it filtered out, e.g. declined swipes). A *chain* pill names the stages; **⛓ chain on/off** turns it off
  (`?chain=off`). New `GET /api/clusters/{id}/topics/{topic}/downstream` (cached 10 s).

### Upgrading
- Sign in with a password or Heimdall: the login page no longer lists the dev accounts. For the old one-tap list on a
  local run, set `HAWKEYE_SECURITY_DEV_QUICK_LOGIN=true`.
- Test card swipes for EDS now come from **Generate Events** here (EDS 4.0.0 removes its own generator). Set
  `HAWKEYE_GENERATOR=true` where you want it (the `dev` profile and the kind dev overlay already do).

## 0.8.0 — 2026-12-18

- **Profile menu, top right.** Your avatar at the right of the top bar opens a menu with who is signed in (user, role),
  the **Dark / Light** switch, **Settings** and **Sign out**. It closes on Escape or a click elsewhere. Failed sign-in
  attempts since your last login show as an amber dot on the avatar and a line in the menu. The sidebar no longer
  has the user block at its foot, so it is navigation only, expanded or collapsed. The avatar sits in a bare button,
  so it keeps its colour on hover.

## 0.7.0 — 2026-12-18

- **Sign in with Heimdall** next to the password login (OpenID Connect, Spring Security oauth2Login, PKCE). On when
  `HAWKEYE_HEIMDALL_CLIENT_SECRET` is set. Roles by Heimdall account id (`HAWKEYE_HEIMDALL_ADMINS` / `_VIEWERS`);
  other accounts are refused with their id shown. Heimdall users have no password to change here.
  `GET /api/auth/options`, `provider` in `/api/auth/me`, optional Secret `hawkeye-heimdall`, `make heimdall-secret`.

## 0.6.0 — 2026-12-13

- **kind: one-click sign-in survives restarts.** The dev overlay sets the seed passwords to `admin@dev` /
  `viewer@dev`, as the docs said. Left blank, every start picked new random ones that no longer matched the stored
  hashes, so the quick-login list was empty after the first restart.

- **Signing in no longer signs you out of Red Skull (and the other apps on localhost).** The session cookie is now
  `HAWKEYE_SESSION` instead of `JSESSIONID`. Browsers scope cookies by host, not port, so every Spring app reached on
  `localhost:<port>` shared one `JSESSIONID` and each sign-in replaced the other app's session. Existing sessions end
  once with this upgrade.

## 0.5.0 — 2026-12-13

- **Sign-in, as in Red Skull.** Every screen and API call now needs a sign-in. Users are in PostgreSQL (`hk_user`,
  bcrypt cost 12; Flyway migrations), with roles `ADMIN` (every change) and `VIEWER` (read-only: the server refuses
  any non-GET `/api/**` call with `403`, and the UI shows every cluster read-only and hides *Add / Remove cluster*).
  The password leaves the browser only RSA-OAEP encrypted with a single-use nonce; plain-text passwords are refused.
  Lockout after 5 wrong passwords (15 min), 10 attempts per 5 min per address, CSRF on every write, 30 min idle
  sessions, sign-in history (`hk_login_event`). Sidebar foot: user and role, failed attempts since the last sign-in,
  **Settings** (sign-in details, recent activity, change password) and **Sign out**. Seed users `admin` / `viewer`
  from `HAWKEYE_ADMIN_PASSWORD` / `HAWKEYE_VIEWER_PASSWORD` (random and logged once when blank). The `dev` profile,
  `make up` and the kind dev overlay offer one-click sign-in. In kind the database comes from PGaas
  (`hawkeye-dev-host-request-db`, pgaas-agent → Secret `hawkeye-db`; `make pgaas-token` once); `make backend` uses
  the same database through `scripts/pgaas-db.sh`; `make up` gets its own Postgres.

- **Development mode removed.** No more Test producers / Test consumers screens (Development group in the sidebar),
  no **+ producer**, **+ consumer**, **■ stop all** or per-client ▶ / ❚❚ / ✕ on Live flow, and no `/api/dev/*`
  endpoints. `HAWKEYE_DEV_PRODUCERS` / `HAWKEYE_DEV_CONSUMERS` are gone (also from `make backend`, docker compose
  and the kind overlay). Hawkeye shows the producers and consumers your apps run; old `?v=dev-producers` /
  `?v=dev-consumers` links open Producers / Consumers.
- **Live flow: real producers instead of "Other producers".** Each idempotent or transactional producer writing to
  the topic (the Kafka client default) is its own node with its write rate, from the record counts the partition
  leaders keep per producer id. It is named by its `transactional.id`, else by a record header (`producer`, `app`,
  `service`, `source`, ...; `HAWKEYE_PRODUCER_NAME_HEADERS`), else shown as *producer &lt;id&gt;*. *Other producers*
  now appears only for writes nobody claims (idempotence off). New endpoint
  `GET /api/clusters/{id}/topics/{topic}/producers`.

- **Live flow: consumer speed for application groups.** Members of groups that aren't Hawkeye test consumers
  (EDS, Falcon, ...) always showed `0/s`: their rate was stored per group, but the member rows read it per member.
  It is now worked out per member from the partitions it owns, and averaged over the last 10 seconds of committed
  offsets, so apps that commit in bursts no longer flicker to 0 between commits.

## 0.4.1 — 2026-12-13

- **Top bar as in Red Skull**: the six cluster tiles become one compact strip next to the cluster name: health dot,
  KRaft and controller, brokers, topics (+ internal), partitions with an in-sync / under-replicated / offline health
  bar, and size on disk; details (cluster id, bootstrap servers, broker addresses) on hover. The screens get the
  height back.

## 0.4.0 — 2026-12-13

- **kind dev overlay** runs the test producers and consumers (`HAWKEYE_DEV_PRODUCERS` / `HAWKEYE_DEV_CONSUMERS`
  `=true` in `deploy/overlays/dev` only; the base stays off).

- **Sidebar regrouped**: Overview (Live flow, **Browse messages**), Kafka management (Topics, Brokers), Producer
  (Producers), Consumer (Consumers) and a new **Development** group with Test producers and Test consumers. The
  *Produce messages* screen is gone; a topic's **Produce** tab still sends messages. Old `?v=groups` and `?v=produce`
  links open Consumers and Producers.
- New **Producers** screen: every producer writing to the cluster, from the partition leaders
  (`GET /api/clusters/{id}/producers`, Admin `describeProducers`): producer id, idempotent / transactional / in a
  transaction, topics, records/s, records and last write; click one for its partitions. Covers idempotent and
  transactional producers (the client default since Kafka 3.0), for a day after their last write.
- **Consumers** merges Consumer groups with their consumers: each group lists its active members (client id,
  partitions, host) underneath, and search finds consumers too. `GET /api/clusters/{id}/groups` now returns each
  group's `consumers`. The group panel no longer repeats the members or the lag.
- Each fact shown once: the sidebar's topic and broker counts (in the tiles), the "dev" tags (the Development group
  says it), the top bar's "Hawkeye /" and bootstrap pill (in the sidebar's cluster switcher; on hover over the id),
  and the Brokers list's "N online" are gone.

- **Strimzi watches `infra-dev` only.** The qa and prod environments are gone: no RoleBindings in `infra-qa` /
  `infra-prod`, and `STRIMZI_NAMESPACE` is `infra-dev`. Run `make strimzi-operator` to apply it.

- Runs in the kind cluster, together with the environment's Kafka: `make deploy` installs the **Strimzi** operator
  (1.3.1, namespace `strimzi-system`, watching `infra-dev|qa|prod`) and deploys a 3-node KRaft Kafka 4.3.2 cluster
  plus Hawkeye in `infra-dev`. Apps connect to `kafka-kafka-bootstrap.infra-dev.svc:9092`, and only from dev
  namespaces. `make port-forward` opens http://localhost:8195; `make status` and `make undeploy` are also new (undeploy
  keeps Kafka's volumes). The infra-dev quota allows 15 volumes / 14Gi. See
  [docs/initialsetup.md](docs/initialsetup.md#d-in-the-kind-cluster-with-kafka).

## 0.3.1 — 2026-12-10

- Live flow: every broker has a **⌫ clean** button that deletes the records now in the partitions it leads, after a
  confirm that names the partitions and the record count. Kafka deletes records per partition, so the follower copies
  on other brokers go too; the topic and all offsets stay. Hidden on read-only clusters. Backed by a new optional
  `broker` parameter on `POST /api/clusters/{id}/topics/{topic}/purge`.
- Live flow partition rows show the **records kept** instead of the latest offset, so a clean or purge shows as 0.
  Offsets never go back in Kafka; the range is in the row's tooltip.

## 0.3.0 — 2026-12-10

- New **Test producers** screen (sidebar → Producer), the counterpart of Test consumers: start producers inside
  Hawkeye that send a steady stream to a topic (1 to 1,000 records/s each) from a key and value template (`{{n}}`,
  `{{ts}}`, `{{uuid}}`), by key or to a fixed partition. Each has its own client id (`hawkeye-devp-<id>`), and shows
  acknowledged records, rate against target with a 60-second chart, acknowledgement latency, errors, in-flight
  records, per-partition counts and the last record. Off unless `HAWKEYE_DEV_PRODUCERS=true` (on in `make backend`
  and docker compose); refused on read-only clusters; at most 10 at once.
- Test producers and consumers can be **started again** after a stop: same id and client id. A consumer rejoins its
  group from the committed offsets; a producer carries on numbering. New endpoints `POST /api/dev/producers/{id}/start`
  and `POST /api/dev/consumers/{id}/start`. Both lists keep their creation order, so restarting one doesn't move it.
- Live flow: each test producer is its own node, and test consumers show in their group even when stopped. Every one
  of them has **▶ start, ❚❚ stop and ✕ delete** buttons on the diagram. **+ producer** (2, 10 or 50/s) replaces the
  in-browser generator, and **■ stop all** stops every test client on the topic. Writes no test producer reported
  are drawn as "Other producers".

- Smaller development stack: about 1 GB instead of 2 GB in Docker. Compose brokers start with a 64 MiB heap
  that grows to 256 MiB, use the serial GC and C1 compiler only, fewer threads, 6-partition internal topics and no
  GC log, and are capped at 640 MiB each. Hawkeye in compose is capped at 512 MiB. `make backend` runs Maven
  and the app with small heaps (`DEV_MAVEN_OPTS` / `DEV_JVM_ARGS` override them).
- The UI stops polling while its tab is hidden and catches up when it is shown again. Live flow reads consumer
  groups every 2 s.
- `docs/initialsetup.md`: new measurements, smaller recommended machine, and a "Development sizing vs production"
  section.

- New **Live flow** screen (sidebar → Overview): one topic drawn as producers → brokers (each partition's leader and
  followers) → consumer groups and their members, with dots moving along the links as records are written,
  replicated and read. Driven by real offsets polled every second; writes Hawkeye did not make show as "other
  producers" (Kafka keeps no list of producers). A built-in generator (2, 10 or 50 records/s, random keys) and a
  "+ consumer" button (test consumer in `hawkeye-flow-<topic>`) set the whole path moving from one screen. Motion
  can be paused and starts paused when the system asks for reduced motion.
- Live flow zooms and pans: mouse wheel zooms at the cursor, drag pans, `+` / `-` / `0` keys and the on-canvas
  buttons zoom in, out and back to fit; double-click resets. The diagram fits the panel by default.
- `GET /api/clusters/{id}/topics/{topic}/consumers` now fills each partition's `member` (the client reading it).

## 0.2.0 — 2026-12-10

- Sidebar grouped by task: a cluster switcher under the logo (current cluster and its health; others and "Add
  cluster" one click away), then **Kafka management** (Topics, Brokers), **Producer** (Produce messages) and
  **Consumer** (Browse messages, Consumer groups, Test consumers)
- New Produce messages and Browse messages screens: pick a topic and send to it or read it, without opening it under
  Topics first. The topic is kept in the URL (`?tp=`)
- Bigger sidebar logo and icons
- Fix: the compose brokers kept their data in /tmp/kafka-logs inside the containers, not on the mounted volumes, so
  topics and messages were lost whenever a broker container was recreated. `KAFKA_LOG_DIRS` now points at the volume.
- Fix: reading a topic that has empty partitions (one message in a 3-partition topic) failed with "Undefined offset
  with no reset policy". Only partitions with records to read are assigned now.
- Add cluster dialog reworked: "Test connection" shows the cluster id, brokers and topic count before adding; the
  address is checked as you type (host:port); errors say what to fix in plain words, including that localhost
  inside Docker is the container itself; a cluster whose brokers advertise unreachable addresses is refused; a name
  or server already added is refused (409); the read-only option no longer runs off the dialog. New endpoint
  `POST /api/clusters/test`.
- Collapsible sidebar: the button by the logo or the `[` key folds it to a 56px icon rail (views as icons, clusters
  as initials with their health dot, a one-button theme toggle; names as tooltips). Kept in the browser. Below 820px
  the collapsed rail stays visible.
- Consumers screen (development): start test consumers in a consumer group on a topic (earliest / latest, optional
  delay per message, several instances) and watch each one live: consumed, messages/second with a 60 s chart, lag,
  bytes, produce-to-read latency, rebalances, assigned partitions and the last message. Stop, remove, add instances.
  Off unless `HAWKEYE_DEV_CONSUMERS=true`; on in `make backend` and docker compose. Read-only clusters refuse them.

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
