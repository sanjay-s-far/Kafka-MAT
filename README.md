<div align="center">

<img src="docs/images/logo.svg" alt="Kafka MAT logo" width="140">

# Kafka MAT

**Know before your consumers fall behind.**

Kafka Monitoring and Alerts Tool: dashboards, history and alerts for your Kafka, in one small program.

[![License](https://img.shields.io/badge/license-Apache_2.0-blue)](LICENSE)
![Rust](https://img.shields.io/badge/Rust-server-b7410e?logo=rust&logoColor=white)
![React](https://img.shields.io/badge/React-19-087ea4?logo=react&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-tested_on_4.3-231f20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-optional-336791?logo=postgresql&logoColor=white)

[Features](#features) · [Why Kafka MAT](#why-kafka-mat) · [Quick start](#quick-start) · [Connect your Kafka](#connect-your-kafka) · [Guides](#guides)

</div>

---

Kafka MAT shows which consumers are falling behind, keeps the history that explains when it started, and emails or
messages you about it. No agents on your brokers.

<img src="docs/images/overview.jpg" alt="Overview screen: 3 of 6 consumer groups falling behind, key numbers and live flow from topics to groups">

<sub>Screenshots use the built-in demo cluster, which simulates some figures that real clusters do not report.</sub>

## Features

### 📊 See what is happening

- **One-line answer first:** the overview says whether any consumer group is falling behind
- **Live flow** from each topic to the groups that read it
- **Lag per partition**, message rates, broker and replica health
- **Latest messages** of any topic
- **Honest during outages:** statuses turn to "Unknown" instead of staying green

### 🔔 Be told about it

- **Alerts** on lag, consumer count, read rate, message rate and replicas
- **Email and Webex**, with your own subject and message
- **Schedules:** check all the time or only in set hours
- **Send again** while a problem lasts, and report when it clears

### 🧩 Make it yours

- **Custom dashboards** with drag-to-reorder widgets
- **Several clusters** in one screen
- **Schema Registry** subjects, versions and field changes
- **Light and dark** themes, and `⌘K` / `Ctrl+K` search

<img src="docs/images/consumer-groups.jpg" alt="Consumer groups screen with lag per partition for each group">

## Why Kafka MAT

The aim is **monitoring and alerting without assembling a stack**: one program, plus PostgreSQL if you want history
and alerts.

| Common approach | Good at | What Kafka MAT does differently |
|---|---|---|
| Kafka web UIs such as [Kafbat UI](https://github.com/kafbat/kafka-ui), [AKHQ](https://akhq.io), [Kafdrop](https://github.com/obsidiandynamics/kafdrop) and [Redpanda Console](https://github.com/redpanda-data/console) | Browsing and managing topics, messages and groups | Built around watching: history and alerts are part of the app |
| Exporter, Prometheus, Alertmanager and Grafana | Very flexible metrics and alert routing | One program to run, and alerts are made in the UI |
| [Burrow](https://github.com/linkedin/Burrow) | Judging consumer lag without thresholds | Comes with a web UI, dashboards and thresholds you choose |
| Commercial platforms | Wide management, governance and support | Free and open source under Apache 2.0 |

**Choose something else if** you need to create or change topics, reset offsets, decode Avro or Protobuf messages,
manage users and roles, or collect broker metrics such as disk and CPU. Kafka MAT does not do these today.

<sub>A general comparison as of December 2026. These projects change, so check their current documentation.</sub>

## How it works

```mermaid
flowchart LR
    B[Browser] -->|HTTP| M[Kafka MAT]
    M -->|every 10 s| K[(Kafka clusters)]
    M -->|HTTP| S[Schema Registry]
    M -->|history and alerts| P[(PostgreSQL)]
    M -->|notify| N[Email and Webex]
```

## Quick start

Try it with demo data. No Kafka is needed.

You need [Rust](https://rustup.rs) (stable), [Node.js](https://nodejs.org) 24 and a C compiler with `make`
(on macOS: `xcode-select --install`).

```bash
git clone https://github.com/sanjay-s-far/Kafka-MAT.git
cd Kafka-MAT
```

```bash
npm --prefix ui ci && npm --prefix ui run build
```

```bash
cargo run --release --manifest-path server/Cargo.toml
```

Open http://127.0.0.1:8787. With no Kafka address set, you see a simulated cluster.

If the folder path contains spaces, put `CARGO_TARGET_DIR="$HOME/.cache/kafka-mat-target"` in front of `cargo`,
otherwise the Kafka library does not build.

## Connect your Kafka

Edit [`configuration.json`](configuration.json) and restart:

```json
{
  "KAFKA_CLUSTERS": [
    { "KAFKA_CLUSTER_NAME": "Local Kafka", "KAFKA_BOOTSTRAP_URL": "127.0.0.1:9092" }
  ]
}
```

| Your Kafka | How to set it up |
|---|---|
| None yet, you want one to try | [Local Kafka and Schema Registry](docs/local-testing.md) |
| Apache Kafka | [Configuration: clusters](docs/configuration.md#clusters) |
| Confluent Cloud | [Configuration: secrets and SASL](docs/configuration.md#secrets) |
| Google Cloud Managed Service for Apache Kafka | [Configuration: Google Cloud](docs/configuration.md#google-cloud-managed-service-for-apache-kafka) |

Keep passwords out of the file: write `"env:NAME"` and set the environment variable `NAME`.

## Recommended setup

| Choice | Recommendation |
|---|---|
| Mode | **Flexi**: add PostgreSQL to get 30 days of history and alerts. [Database guide](docs/database.md) |
| Copies | Run one Kafka MAT for each database |
| Sign-in | Set `KMAT_LOGIN=enabled` and put TLS in front whenever it is reachable beyond your machine |
| Kafka permissions | Give it read and describe rights only. It can show message contents |

Without a database it runs in **realtime** mode: 24 hours in memory and no alerts.

```bash
KMAT_DATABASE_URL='postgres://kafka_mat:CHOOSE-A-PASSWORD@localhost:5432/kafka_mat' cargo run --release --manifest-path server/Cargo.toml
```

## Other ways to run it

| Way | Guide |
|---|---|
| Docker Compose (app, PostgreSQL and a trial Kafka) | [Deployment](docs/deployment.md#docker-compose) |
| `uv tool install` | [Deployment](docs/deployment.md#uv) |
| Kubernetes with Helm | [Deployment](docs/deployment.md#helm) |
| Kubernetes without Helm | [Deployment](docs/deployment.md#plain-kubernetes) |

## What has been tested

Tested on macOS with Apache Kafka 4.3 (from Confluent Community 8.3) and Schema Registry, without TLS or sign-in,
with PostgreSQL 18.

**Not yet tested:** Confluent Cloud, Google Managed Kafka, any TLS or SASL connection, email and Webex delivery,
Docker, uv, Kubernetes and Helm.

## Known limits

- No alert is sent when the whole cluster is unreachable. The screen shows it, but alert rules are not checked.
- Avro, Protobuf and JSON Schema messages are shown as raw text.
- Bytes in and out and log size are not available over the Kafka protocol, so real clusters show a dash.
- The Kafka version is shown only for connections without TLS or SASL.
- The Schema Registry address can carry a user name and password, but not Google's OAuth sign-in.
- There is one sign-in account.

## Guides

In this repository:

- [Getting started](docs/getting-started.md)
- [Local testing with a real Kafka](docs/local-testing.md)
- [Configuration](docs/configuration.md)
- [Database](docs/database.md)
- [Deployment](docs/deployment.md)
- [User guide](docs/user-guide.md)
- [Design](DESIGN.md) and [requirements](docs/requirements.md)

Elsewhere:

- [Apache Kafka quickstart](https://kafka.apache.org/quickstart)
- [Confluent Platform: install from an archive](https://docs.confluent.io/platform/current/installation/installing_cp/zip-tar.html)
- [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html)
- [Confluent Cloud quick start](https://docs.confluent.io/cloud/current/get-started/index.html)
- [Google Cloud Managed Service for Apache Kafka](https://cloud.google.com/managed-service-for-apache-kafka/docs)
- [librdkafka properties](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
- [PostgreSQL downloads](https://www.postgresql.org/download/)

## License

[Apache License 2.0](LICENSE)
