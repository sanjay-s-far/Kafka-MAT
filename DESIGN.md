# Kafka MAT: design and first draft

Kafka Monitoring and Alerts Tool. This document covers the design; [docs/requirements.md](docs/requirements.md) holds the requirements.

## Shape

One process, one port. No agents on the brokers. PostgreSQL is the only service Flexi mode needs.

```
Browser (React) ──HTTP──▶ kafka-mat (Rust)
                            ├─ collector: every 10 s per cluster ──Kafka protocol──▶ cluster
                            ├─ history:   memory (realtime) or PostgreSQL (flexi)
                            ├─ alerts:    rules ─▶ email, Webex bot
                            └─ schema registry proxy ──HTTP──▶ registry
```

| Choice | Why |
|---|---|
| Rust for the server | Small single binary, low memory, the UI is embedded in it. |
| librdkafka | Speaks to Apache, Confluent, Google Managed and compatible services. |
| Python only for packaging | `maturin` ships the binary as a wheel for `uv`. No Python runs in production. The requirements also allow Python backend code; none is needed yet. |
| PostgreSQL | History and alerts live outside the app, in a database teams already run. Three tables, see [docs/database.md](docs/database.md). |
| Fonts bundled | On-prem servers often have no internet access. |

## The two modes

| | Flexi (default) | Realtime |
|---|---|---|
| Storage | PostgreSQL | Memory |
| History | 30 days | 24 hours |
| Alerts | Yes | No |
| Dashboards saved | On the server | In the browser |

## Look and feel

The UI follows the "Kafka MAT" design canvas (light and dark boards).

- Header with search, pause, **New alert** and the theme switch; sidebar with cluster, pages and broker health.
- **The overview answers one question first:** is anything falling behind? Then key numbers, live flow, alerts,
  charts, and groups with lag per partition.
- Light is the default, with a dark theme. Colours are the CSS variables at the top of `ui/src/styles.css`.
- Inter for text and JetBrains Mono for names, both bundled.
- Dropdowns are drawn by the app (`ui/src/Select.tsx`). `⌘K` / `Ctrl+K` focuses the search box.

## Screens

Overview, Topics (partitions, traffic, latest messages), Consumer groups (lag per partition, consumers), Dashboards
(widgets that can be dragged into order and set to half or full width), Alerts (email and Webex, schedule, editable
message), Schemas (versions and field changes), Clusters, Settings (read only).

## Alerts

The settings are in [docs/configuration.md](docs/configuration.md#alert-channels).

An alert checks all the time or only in set hours, in the time zone of the browser that saved it.

Webex messages are sent by the bot to the Room ID entered on each alert. Add the bot to that room first.

TLS to the mail server trusts public certificate authorities only; a private CA is not supported yet.
Anyone who can sign in can send alert mail to any address, so keep `KMAT_LOGIN` enabled.

## What the metrics need

Bytes in and out, log size, and produce and fetch request rates are not available over the Kafka protocol. The demo
cluster simulates them; real clusters show a dash until broker metrics are collected. Rebalance count and duration and
last commit time are derived from what Kafka MAT observes every 10 seconds, so short events can be missed. Offset commit
rate is not available for real clusters.

## Run and deploy

See [docs/getting-started.md](docs/getting-started.md), [docs/configuration.md](docs/configuration.md) and
[docs/deployment.md](docs/deployment.md).

## Security

The app can read messages, so treat it as sensitive. Set `KMAT_LOGIN=enabled` with a username and password whenever it listens beyond localhost,
put TLS in front of it, and give its Kafka principal read and describe rights only.

## Status of this draft

Tested with the built-in demo cluster, and with a local Apache Kafka 4.3 and Schema Registry without TLS or sign-in.
**Not yet tested** with Google Managed Kafka, Confluent Cloud or any secured cluster.

Next, in order:

1. Alert when a cluster is unreachable, then test against Google Managed Kafka.
2. Fetch offsets in parallel: the current calls are one at a time and will be slow with thousands of partitions.
3. Real users and roles (OIDC), and audit of alert changes.
4. Broker metrics (bytes, disk, CPU) through JMX or Cloud Monitoring; the Kafka protocol does not provide them.
5. Teams and Slack alert channels.
6. Postgres as an option when more than one replica is needed.
7. Avro, Protobuf and JSON Schema decoding in the message browser.
