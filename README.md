# Hawkeye

A Kafka console: connect to clusters, look at brokers, create and manage topics, send messages and read what is
in a topic. A React UI on a Spring Boot 4 backend, in the same style as
[Red Skull](https://github.com/Himanshu-Koshti-lab/red-skull).

![Topics and messages](docs/screenshots/01-topics-messages.png)

## Features

- **Clusters**: several side by side, from config or added in the UI; any of them can be read-only.
- **Overview and brokers**: controller, partition health, disk use; view broker configs and edit the dynamic ones.
- **Live flow**: one topic drawn as producers → brokers → consumer groups, animated from real offsets, with test
  producers and consumers you can start and stop, and a per-broker clean.
- **Topics**: create, add partitions, edit configs, purge, delete.
- **Messages**: browse by offset or time, search, live tail; produce single messages or batches from a topic.
- **Producers**: every producer writing to the cluster, by producer id, with its partitions and rate.
- **Consumers**: consumer groups with their consumers, assignments and lag; reset or delete inactive groups.
- **Development**: test producers and consumers (dev only), steady traffic to watch rates, lag and rebalances.

Every screen in detail, with screenshots: [docs/features.md](docs/features.md).

## Quick start

You need Docker. For local development you also need Java 25+ and Node 24+.

Machine sizing, ports, setup modes and troubleshooting: [docs/initialsetup.md](docs/initialsetup.md).

```bash
# Everything in Docker: a 3-broker Kafka cluster (KRaft) and Hawkeye
make up            # or: docker compose up -d --build --wait
open http://localhost:8095
```

Or run a released jar (Java 25+, against your own Kafka). Download it from
[Releases](https://github.com/Himanshu-Koshti-lab/hawkeye/releases/latest), then:

```bash
KAFKA_BOOTSTRAP_SERVERS=broker1:9092 java -jar hawkeye-0.4.0.jar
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
| [Security](docs/security.md) | What's exposed today and how to limit it |
| [Changelog](CHANGELOG.md) | What changed in each version |

## Security

There is **no sign-in yet**: anyone who can reach port 8095 can change every writable cluster. Keep it on
localhost or a trusted network and mark shared clusters `read-only`. See [docs/security.md](docs/security.md).

## Roadmap

- Sign-in with roles (viewer / admin) and an audit log of write actions
- SASL / TLS settings in the "Add cluster" dialog
- Schema Registry (Avro / Protobuf decoding)
