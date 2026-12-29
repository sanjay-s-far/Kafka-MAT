<div align="center">

<img src="docs/images/logo.svg" alt="Kafka MAT logo" width="140">

# Kafka MAT

**Know before your consumers fall behind.**

Self-hosted monitoring and alerting for Apache Kafka, delivered as one service and one configuration file.

[![License](https://img.shields.io/badge/license-Apache_2.0-blue)](LICENSE)
![Rust](https://img.shields.io/badge/Rust-server-b7410e?logo=rust&logoColor=white)
![React](https://img.shields.io/badge/React-19-087ea4?logo=react&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-tested_on_4.3-231f20?logo=apachekafka&logoColor=white)
![Docker](https://img.shields.io/badge/deploy-Docker_Compose-2496ed?logo=docker&logoColor=white)

[Overview](#overview) · [Capabilities](#capabilities) · [Where it fits](#where-it-fits) · [Architecture](#architecture) · [Installation](#installation) · [Configuration](#configuration) · [Production](#production-readiness) · [Documentation](#documentation)

</div>

---

## Overview

When a consumer group falls behind, orders ship late, balances go stale and dashboards show yesterday's numbers, often
while every broker still reports healthy. Kafka MAT watches for that condition. It measures every topic and consumer
group every 10 seconds, retains 30 days of history, and notifies the responsible team by email or Webex when a limit
that you define is crossed.

It connects as an ordinary Kafka client. Nothing is installed on the brokers, it never joins or rebalances your
consumer groups, and all collected data stays in your own PostgreSQL database.

<img src="docs/images/overview.jpg" alt="Overview screen: 3 of 6 consumer groups falling behind, key numbers and live flow from topics to groups">

<sub>Screenshots show the built-in demo cluster, which simulates some figures that real clusters do not report.</sub>

### At a glance

| | |
|---|---|
| **Measurement interval** | Every 10 seconds, for every topic and consumer group |
| **History** | 30 days in PostgreSQL, or 24 hours in memory |
| **Notifications** | Email and Webex, with your own wording, schedule and reminders |
| **Works with** | Apache Kafka, Confluent, Google Cloud Managed Kafka and compatible services ([validation status](#validation-and-limitations)) |
| **To run it** | One container, one PostgreSQL database, one `config.yaml` |
| **Cost** | Free and open source under Apache 2.0 |

## Capabilities

| The question during an incident | How Kafka MAT answers it |
|---|---|
| **Is anything falling behind right now?** | The overview opens with a one-line verdict, followed by the affected groups |
| **Which consumer is the cause?** | Lag for each partition, alongside the consumer that owns it |
| **When did it start?** | Lag and message rates for up to 30 days |
| **Is it the producer or the consumer?** | Incoming and consumed rates side by side, with a live flow from topics to groups |
| **What is in the messages?** | The latest messages of any topic, in the browser |
| **Did a schema change break it?** | Schema Registry versions with the fields that changed |
| **Will we be told next time?** | Alerts on lag, consumer count, message rates and replicas, with schedules, reminders and recovery notices |
| **Can I trust what I see?** | If a cluster cannot be reached, its statuses change to *Unknown* instead of staying green |

### What you can be alerted on

| Condition | Typical use |
|---|---|
| **Total consumer lag** | A group has more unread messages than the business can accept |
| **Largest partition lag** | One partition is stuck while the total still looks healthy |
| **Consumer throughput** | A consumer is connected but has stopped making progress |
| **Consumer count** | Instances of a service have disappeared |
| **Topic messages a second** | A producer has gone silent, or is sending far more than usual |
| **Under-replicated and offline partitions** | Data is at risk, or already unavailable |

Each alert has a limit, a minimum duration that filters out short spikes, a severity and its own recipients. It can run
all day or only during set hours, repeat while the problem lasts, and confirm when it is resolved.

Teams can also build their own dashboards and monitor several clusters from one installation.

<img src="docs/images/consumer-groups.jpg" alt="Consumer groups screen with lag per partition for each group">

## Where it fits

Most teams already have a way to look at Kafka. The practical question is what each option asks of you, and what it
still leaves for you to build.

| | Metrics stack<br><sub>exporter, Prometheus, Alertmanager, Grafana</sub> | Kafka administration UI<br><sub>Kafbat UI, AKHQ, Redpanda Console</sub> | **Kafka MAT** |
|---|---|---|---|
| **Primary purpose** | Metrics for the whole estate | Operating Kafka: topics, messages, configuration | Detecting and explaining consumer lag |
| **What you run** | Four components, each with its own configuration | One service | One service and PostgreSQL |
| **Creating a lag alert** | Write a query and a routing rule, then deploy them | Usually handled by a separate monitoring system | Fill in a form; no deployment |
| **Investigating the alert** | Graphs here, messages in another tool | Messages here, history in another tool | History, partitions, consumers and messages together |
| **Skills required** | PromQL and dashboard design | Kafka administration | Knowing which topic or group matters |
| **Best suited to** | Platform teams with an established observability practice | Kafka administrators | Teams that own consumers and are accountable for delays |

**Use Kafka MAT when** consumer delay is a business risk, the people on call are not Kafka specialists, and you do not
want to build and maintain a metrics stack to cover it. It also works beside either alternative.

**Choose another tool when** you need to:

| Requirement | Better choice |
|---|---|
| Create topics, change configuration or reset offsets | An administration UI such as [Kafbat UI](https://github.com/kafbat/kafka-ui), [AKHQ](https://akhq.io) or [Redpanda Console](https://github.com/redpanda-data/console) |
| Read Avro or Protobuf messages in decoded form | One of the same administration UIs |
| Monitor broker disk, CPU and network | A metrics stack that reads broker JMX metrics |
| Judge lag automatically, without setting limits | [Burrow](https://github.com/linkedin/Burrow) |
| Give each user a separate account and role | A commercial platform, or an administration UI with role support |

<sub>A general comparison as of December 2026. Confirm specifics in each product's current documentation.</sub>

## Architecture

```mermaid
flowchart LR
    U[Browser] -->|HTTPS| P[Your reverse proxy]
    P -->|HTTP| M[Kafka MAT]
    C[config.yaml] -.->|read at startup| M
    M -->|every 10 s, read only| K[(Kafka clusters)]
    M -->|HTTP| S[Schema Registry]
    M -->|history, alerts, dashboards| D[(PostgreSQL)]
    M -->|notifications| N[Email and Webex]
```

| Concern | Approach |
|---|---|
| **Footprint** | One Rust process with the web interface inside it. No agents, plugins or broker changes |
| **Access to Kafka** | Reads metadata, offsets and, on request, messages. It never writes to Kafka |
| **Data stored** | Measurements, alert rules and dashboards. Message contents are displayed but never stored |
| **Failure behaviour** | If Kafka MAT stops, your producers and consumers are unaffected |

## Installation

Docker Compose is the supported installation. It builds the image from this repository and starts it with PostgreSQL.

**Prerequisites:** [Docker](https://docs.docker.com/get-started/get-docker/) with Compose version 2, and
[Git](https://git-scm.com).

**1. Get the source**

```bash
git clone https://github.com/sanjay-s-far/Kafka-MAT.git && cd Kafka-MAT
```

**2. Set the database password**

```bash
cp .env.example .env
```

Open `.env` and give `KMAT_DB_PASSWORD` a strong value. PostgreSQL stores it at the first start, so choose it now.

**3. Build and start** (on Windows, run this in Git Bash or WSL)

```bash
./start.sh
```

The first build compiles the server and the Kafka client library, so allow several minutes.

**4. Confirm that it is running**

```bash
docker compose ps
```

Both services should report `healthy`. Open **http://127.0.0.1:8787** to explore the simulated cluster, then continue
with your own.

## Configuration

Every setting is in [`config.yaml`](config.yaml), including the port and the PostgreSQL connection. The
**[configuration cheat sheet](docs/configuration-cheat-sheet.md)** explains each field with its allowed values and
examples. Passwords and tokens are the one exception: they live in `.env`, and `config.yaml` refers to them as
`env:NAME`.

**Connect your cluster** in the `clusters` section at the end of the file. The entry there is a demo: change its `id`,
`name` and `type`, and fill in `bootstrap_servers` and any security fields. A completed entry looks like this:

```yaml
clusters:
  - id: orders-prod
    name: Orders platform
    environment: production
    type: apache
    bootstrap_servers: broker-1:9092,broker-2:9092
    security:
      protocol: SASL_SSL
      sasl_mechanism: SCRAM-SHA-512
      sasl_username: env:ORDERS_KAFKA_USER
      sasl_password: env:ORDERS_KAFKA_PASSWORD
```

Add the two variables to `.env`, then apply both files with the same command as before:

```bash
./start.sh
```

A misspelled key, a missing value or an undefined variable stops the server with a message that explains the problem.
See it with `docker compose logs kafka-mat`.

**Choose the mode** with one word in the same file:

| | `flexi` (recommended) | `realtime` |
|---|---|---|
| **Intended for** | Shared and production use | Evaluation and short investigations |
| **History** | 30 days, kept across restarts | 24 hours, lost on restart |
| **Alerts** | Email and Webex | Not available |
| **Dashboards** | Shared by all users | Saved in each browser |
| **PostgreSQL** | Required | Not used |

**Google Cloud Managed Kafka** signs in with Workload Identity or a JSON key file. Choose with `gcp.auth`, as shown in
the [examples](docs/configuration-cheat-sheet.md#examples).

**Change the port** by editing `server.listen`, for example `0.0.0.0:9000`, and running `./start.sh` again.

## Production readiness

Complete this list before other people rely on the service.

| Area | Action |
|---|---|
| **Sign-in** | Set `sign_in.enabled` to `true`. The application can display message contents |
| **Encryption** | Place an HTTPS reverse proxy in front. The port is published to the local machine only |
| **Kafka access** | Use a dedicated account that can read and describe topics and describe groups, and nothing more |
| **Secrets** | Keep them in `.env` and `credentials/`, readable by administrators only. Git ignores both |
| **Capacity** | Size PostgreSQL from the [storage table](docs/database.md#storage-requirements): 100 topics and 50 groups need about 11 GB |
| **Backup** | Schedule a database backup. It holds your alert rules and dashboards as well as history |
| **Single instance** | Run exactly one Kafka MAT for each database. A second copy would duplicate data and alerts |
| **Independent check** | Monitor the cluster's availability separately; see the first limitation below |

The [deployment guide](docs/deployment.md) covers each step, together with upgrades, backup and publishing the image.

## Validation and limitations

**Validated** on macOS against Apache Kafka 4.3, Schema Registry and PostgreSQL 18, without TLS or SASL.

**Not yet validated:** the Docker image and Compose deployment, TLS and SASL connections, Confluent Cloud, Google Cloud
Managed Kafka, and email and Webex delivery. Test these in your own environment before depending on them.

**Current limitations**

- No alert is sent when an entire cluster is unreachable. The interface shows it, but alert rules are not evaluated.
- Avro, Protobuf and JSON Schema messages are shown as raw text.
- Byte rates and log size are not available through the Kafka protocol, so real clusters show a dash.
- The Kafka version is shown only for connections without TLS and SASL.
- There is one shared sign-in account, without roles or single sign-on.

## Documentation

| Guide | For |
|---|---|
| [Deployment](docs/deployment.md) | Installing, securing, upgrading and backing up the service |
| [Configuration cheat sheet](docs/configuration-cheat-sheet.md) | Every field in `config.yaml`, with examples for each kind of cluster |
| [Database](docs/database.md) | Using your own PostgreSQL, tables and storage requirements |
| [User guide](docs/user-guide.md) | Screens, dashboards and alerts |
| [Trial Kafka](docs/local-testing.md) | Evaluating with a real broker on one machine |
| [Development](docs/development.md) | Building, testing and changing the source |
| [Design](docs/design.md) | Technical decisions and roadmap |

## License

Released under the [Apache License 2.0](LICENSE).
