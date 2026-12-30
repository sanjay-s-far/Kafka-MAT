# Design

Kafka Monitoring and Alerts Tool.

## Shape

One process, one port. No agents on the brokers. PostgreSQL is the only service `flexi` mode needs.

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
| One installation method | Docker Compose builds and runs everything, so there is one path to document, test and support. |
| One configuration file | `config.yaml` holds every setting and is checked strictly at startup. Secrets are referenced, not stored. |
| PostgreSQL | History and alerts live outside the app, in a database teams already run. Three tables, see [database.md](database.md). |
| Fonts bundled | On-prem servers often have no internet access. |

## The two modes

| | `flexi` (recommended) | `realtime` |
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
- Light and dark themes. The system's setting is the default, and the switch in the header overrides it. Colours are the CSS variables at the top of `ui/src/styles.css`.
- Inter for text and JetBrains Mono for names, both bundled.
- Dropdowns are drawn by the app (`ui/src/Select.tsx`). `⌘K` / `Ctrl+K` focuses the search box.

## Screens

Overview, Topics (partitions, traffic, latest messages), Consumer groups (lag per partition, consumers), Dashboards
(widgets that can be dragged into order and set to half or full width), Alerts (email and Webex, schedule, editable
message), Schemas (versions and field changes), Utility (Publisher sends messages in any format, Consumer saves messages to a file),
Clusters, Settings (read only).

## Alerts

The settings are in [configuration-cheat-sheet.md](configuration-cheat-sheet.md#email).

An alert checks all the time or only in set hours, in the time zone of the browser that saved it.

Webex messages are sent by the bot to the Room ID entered on each alert. Add the bot to that room first.

TLS to the mail server trusts public certificate authorities only; a private CA is not supported yet.
Anyone who can sign in can send alert mail to any address, so keep sign-in enabled.

## What the metrics need

Bytes in and out, log size, and produce and fetch request rates are not available over the Kafka protocol. The demo
cluster simulates them; real clusters show a dash until broker metrics are collected. Rebalance count and duration and
last commit time are derived from what Kafka MAT observes every 10 seconds, so short events can be missed. Offset commit
rate is not available for real clusters.

## Run and deploy

See [deployment.md](deployment.md) and [configuration-cheat-sheet.md](configuration-cheat-sheet.md). To build from source, see
[development.md](development.md).

## Security

The app can read and publish messages, so treat it as sensitive. Enable sign-in in `config.yaml` whenever others can reach it,
put TLS in front of it, and give its Kafka principal read and describe rights, plus write only on topics people may
publish to. Publishing is off for real clusters until `allow_publish` is set.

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
7. Schemas that refer to other schemas.
