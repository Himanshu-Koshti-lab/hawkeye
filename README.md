# Hawkeye

A Kafka console: connect to clusters, look at brokers, create and manage topics, send messages and read what is
in a topic. A React UI on a Spring Boot 4 backend, in the same style as
[Red Skull](https://github.com/Himanshu-Koshti-lab/red-skull).

**Watch the video** (74 seconds, with sound):

https://github.com/user-attachments/assets/4fb30935-0a95-41c7-8912-dfbfc4eeaa97

![Topics and messages](docs/screenshots/01-topics-messages.png)

**ⓘ About** (top right, or `#about`) shows how an app shows up in Hawkeye: a moving diagram of who talks to whom, the steps with copyable snippets, code examples and how each call is secured.

| The About page | Who talks to whom, in order |
|---|---|
| ![About: what Hawkeye is and how to connect your app](docs/screenshots/34-about.png) | ![The moving diagram of the messages between your app and Hawkeye](docs/screenshots/35-about-flow.gif) |

See all 28 screenshots on one page: [docs/screenshots.md](docs/screenshots.md).

## Features

- **Sign-in**: users in PostgreSQL with bcrypt hashes, the password encrypted in the browser, lockout and rate limit,
  sign-in history. `ADMIN` changes things, `VIEWER` reads.
- **Clusters**: several side by side, from config or added in the UI; any of them can be read-only.
- **Overview and brokers**: controller, partition health, disk use; view broker configs and edit the dynamic ones.
- **Live flow**: one topic drawn as producers → brokers → consumer groups, animated from real offsets, with each
  application producer by name, and a per-broker clean.
- **Topics**: create, add partitions, edit configs, purge, delete.
- **Messages**: browse by offset or time, search, live tail; produce single messages or batches from a topic.
- **Producers**: every producer writing to the cluster, by producer id, with its partitions and rate.
- **Consumers**: consumer groups with their consumers, assignments and lag; reset or delete inactive groups.

Every screen in detail, with screenshots: [docs/features.md](docs/features.md).

## Quick start

You need Docker. For local development you also need Java 25+ and Node 24+.

Machine sizing, ports, setup modes and troubleshooting: [docs/initialsetup.md](docs/initialsetup.md).

```bash
# Everything in Docker: a 3-broker Kafka cluster (KRaft) and Hawkeye
make up            # or: docker compose up -d --build --wait
open http://localhost:8095   # sign in as admin / admin@dev or viewer / viewer@dev
```

Or run a released jar (Java 25+, against your own Kafka). Download it from
[Releases](https://github.com/Himanshu-Koshti-lab/hawkeye/releases/latest), then:

```bash
KAFKA_BOOTSTRAP_SERVERS=broker1:9092 SPRING_DATASOURCE_URL=jdbc:postgresql://db:5432/hawkeye \
SPRING_DATASOURCE_USERNAME=hawkeye SPRING_DATASOURCE_PASSWORD=... java -jar hawkeye-1.4.1.jar
# the admin and viewer passwords are printed in the log once (or set HAWKEYE_ADMIN_PASSWORD / _VIEWER_PASSWORD)
open http://localhost:8095
```

Development with hot reload: [docs/development.md](docs/development.md).

## Documentation

| Page | What's in it |
| --- | --- |
| [Features](docs/features.md) | Every screen in detail, and all the screenshots |
| [Initial setup](docs/initialsetup.md) | Machine sizing, prerequisites, ports, setup modes, troubleshooting |
| [Configuration](docs/configuration.md) | Environment variables, several clusters, SASL / TLS |
| [API](docs/api.md) | Every endpoint, errors, curl examples |
| [How it works](docs/architecture.md) | Backend, frontend, packaging, local Kafka |
| [Development](docs/development.md) | Dev setup, make targets, repo layout, releasing |
| [Security](docs/security.md) | Users and roles, how the login works, lockout, production checklist |
| [Changelog](CHANGELOG.md) | What changed in each version |

## Security

Every screen needs a sign-in. `VIEWER`s browse; only `ADMIN`s create, delete, produce, purge, change configs and
offsets, and add clusters (checked on the server). Passwords leave the browser only RSA-encrypted and are stored as
bcrypt hashes; wrong passwords lock the account and attempts are rate-limited. See [docs/security.md](docs/security.md).

## Roadmap

- An audit log of write actions, and user management in the UI
- SASL / TLS settings in the "Add cluster" dialog
- Schema Registry (Avro / Protobuf decoding)
