# Kafka MAT

**Kafka Monitoring and Alerts Tool.** One small program that watches Kafka topics and consumer groups, shows them in
a web UI, and tells you when something falls behind. Rust server, React UI, no agents on your brokers.

- Lag per consumer group and partition, message rates, broker and replica health
- Custom dashboards
- Alerts by email and Webex, with schedules and editable messages
- Latest messages of a topic
- Schema Registry subjects, versions and field changes
- Several clusters in one screen

## Quick start (demo data, no Kafka needed)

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
