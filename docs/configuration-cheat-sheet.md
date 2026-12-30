# Configuration cheat sheet

Every setting of Kafka MAT is in one file, [`config.yaml`](../config.yaml). This page explains each field.

**To apply a change:** save `config.yaml` or `.env`, then run `./start.sh`.

| Jump to | Fields |
|---|---|
| [server](#server) | Mode, address and **port** |
| [database](#database) | PostgreSQL connection |
| [sign_in](#sign_in) | User name and password for the web page |
| [email](#email) and [webex](#webex) | Where alerts are sent |
| [clusters](#clusters) | Your Kafka clusters, with [examples](#examples) |

## Three rules

1. **Indent with two spaces, never tabs.** The indentation shows what belongs together.
2. **Empty means "not set".** The default in the tables below then applies.
3. **Spelling matters.** An unknown or repeated key stops the server, and the log names it:
   `docker compose logs kafka-mat`.

Put a value in single quotes if it contains a space followed by `#`, starts with a character such as `*`, `&` or `@`,
or is a name made only of digits.

## Passwords and tokens

Never type a secret into `config.yaml`. Write `env:` followed by a name of your choice, and give that name its value in
`.env`, which Git ignores:

| File | Content |
|---|---|
| `config.yaml` | `password: env:KMAT_DB_PASSWORD` |
| `.env` | `KMAT_DB_PASSWORD='the real password'` |

This works for any text field. If a name that is needed is missing from `.env`, the server does not start and says which
one.

## server

```yaml
server:
  mode: flexi
  listen: 0.0.0.0:8787
```

| Field | What it does | Allowed values | Default |
|---|---|---|---|
| `mode` | Where history is stored, and whether alerts work | `flexi`, `realtime` | **Required** |
| `listen` | The address and port the server uses | `ADDRESS:PORT` | `127.0.0.1:8787` |

### Choosing the mode

| | `flexi` (recommended) | `realtime` |
|---|---|---|
| **Use it for** | Every shared or production installation | An evaluation or a short investigation |
| **Data is kept in** | PostgreSQL | The memory of the process |
| **History** | 30 days, kept across restarts | 24 hours, lost at every restart |
| **Alerts** | Email and Webex | Not available |
| **Dashboards** | Shared by everyone | Saved in each person's browser |
| **`database` section** | Required | Ignored |

### Changing the port

Change the number after the colon. For port 9000:

```yaml
server:
  mode: flexi
  listen: 0.0.0.0:9000
```

Run `./start.sh`, and the application is at http://127.0.0.1:9000. The script passes the port to Docker, which cannot
read `config.yaml` itself, so use it instead of `docker compose up`.

Keep `0.0.0.0` in Docker: it is the address *inside* the container. From outside, the port is open to the same machine
only, until you [add HTTPS](deployment.md#3-secure-it).

## database

PostgreSQL, used in `flexi` mode. Kafka MAT connects with these values and creates its tables at the first start.

```yaml
database:
  host: postgres
  port: 5432
  name: kafka_mat
  username: kafka_mat
  password: env:KMAT_DB_PASSWORD
  ssl_mode: prefer
  ssl_root_certificate:
```

| Field | What it does | Default |
|---|---|---|
| `host` | Server name or IP address. `postgres` is the database that comes with Kafka MAT | **Required** |
| `port` | TCP port of PostgreSQL | `5432` |
| `name` | Database to use. It must exist already | **Required** |
| `username` | Account to sign in with | **Required** |
| `password` | Password of that account. Use `env:` | none |
| `ssl_mode` | Encryption of the connection, see below | `prefer` |
| `ssl_root_certificate` | Path, inside the container, of a private CA certificate | system certificates |

| `ssl_mode` | Encrypted | Checks the server's identity |
|---|---|---|
| `disable` | Never | No |
| `prefer` | If the server offers it | No |
| `require` | Always | No |
| `verify-ca` | Always | Who issued the certificate |
| `verify-full` | Always | The issuer and the host name. Use this across a network |

With the included PostgreSQL, keep the values shown and set only `KMAT_DB_PASSWORD` in `.env`. To connect to a server of
your own, see [Database](database.md#use-your-own-postgresql).

## sign_in

Kafka MAT shows message contents, and can publish messages where you allow it, so enable this before other people can reach it.

```yaml
sign_in:
  enabled: true
  username: admin
  password: env:KMAT_ADMIN_PASSWORD
```

| Field | What it does | Default |
|---|---|---|
| `enabled` | `true` shows a sign-in page. `false` lets everyone in | `false` |
| `username` | Name of the one shared account | Required when enabled |
| `password` | Its password. Use `env:` | Required when enabled |

A session lasts 12 hours, and ends at sign-out or when the server restarts.

## email

Sends alerts by email. Needs `flexi` mode.

```yaml
email:
  smtp_url: smtps://smtp.example.com:465
  username: kafka-alerts@example.com
  password: env:SMTP_PASSWORD
  from: kafka-alerts@example.com
```

| Field | What it does | Default |
|---|---|---|
| `smtp_url` | Mail server, without a user name or password. `smtps://` is encrypted; `smtp://relay.internal:25` suits an internal relay | empty, email is off |
| `username`, `password` | Mail account. Set both, or neither for a relay without sign-in | none |
| `from` | Sender address | Required with `smtp_url` |

Recipients are chosen in each alert, not here. The mail server's certificate must come from a public authority.

## webex

Sends alerts to a Webex room. Needs `flexi` mode.

```yaml
webex:
  bot_token: env:WEBEX_BOT_TOKEN
```

| Field | What it does | Default |
|---|---|---|
| `bot_token` | Access token of your Webex bot | empty, Webex is off |

The room is chosen in each alert. Add the bot to that room first.

## clusters

A list with one entry for each Kafka cluster, and at least one. Each entry starts with a dash.

**To connect your first cluster**, edit the demo entry in `config.yaml`: give it your own `id` and `name`, change `type`
from `demo` to your kind of cluster, and enter the brokers in `bootstrap_servers`. Leave fields that you do not need
empty. A cluster without encryption and sign-in needs nothing under `security`.

| Field | What it does | Default |
|---|---|---|
| `id` | Short, unique name that **never changes**. History, alerts and dashboards are stored under it, so a new `id` starts from nothing | **Required** |
| `name` | Name shown on screen | the `id` |
| `environment` | Label such as `production` or `staging` | none |
| `type` | Kind of cluster, see below | **Required** |
| `bootstrap_servers` | Brokers as `host:port`, separated by commas | **Required**, except for `demo` |
| `schema_registry_url` | Address of the Schema Registry | none |
| `allow_publish` | `true` lets people publish messages to this cluster and mark messages as read, see below | `false`; always on for `demo` |
| `security` | Encryption and sign-in, see below. Leave it out for an open cluster | none |
| `gcp` | Sign-in to Google Cloud, for the type `gcp` only, see below | Workload Identity |
| `properties` | Any other [librdkafka property](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md), as `name: value` | none |

| `type` | Use it for |
|---|---|
| `apache` | Apache Kafka that you run yourself |
| `confluent` | Confluent Cloud or Confluent Platform |
| `gcp` | Google Cloud Managed Service for Apache Kafka |
| `compatible` | Any other service that speaks the Kafka protocol |
| `demo` | Simulated data, without Kafka |

| Field in `security` | What it does |
|---|---|
| `protocol` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL` |
| `sasl_mechanism` | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` |
| `sasl_username` | User name, or the API key in Confluent Cloud |
| `sasl_password` | Password, or the API secret in Confluent Cloud. Use `env:` |
| `ca_certificate` | Path, inside the container, of a private CA certificate |

| Field in `gcp` | What it does | Default |
|---|---|---|
| `auth` | How to sign in: `workload_identity` or `service_account_key` | `workload_identity` |
| `credentials_file` | Path, inside the container, of the JSON key file. Required for `service_account_key` | none |
| `service_account` | Service account email, for `workload_identity` only | found automatically |

| `auth` | Choose it when | What is stored |
|---|---|---|
| `workload_identity` | Kafka MAT runs on Google Cloud: GKE, or a VM with a service account | Nothing. **Recommended** |
| `service_account_key` | Kafka MAT runs anywhere else, such as your own servers | The JSON key file |

In Docker, `localhost` means the container itself. For a broker on the same computer, use a name that the container can
reach, such as `host.docker.internal` in Docker Desktop. The broker must advertise that name too.

### Allowing people to publish

`allow_publish: true` turns on **Utility > Publisher** for every topic of that cluster except those that
start with an underscore, which belong to Kafka or tools beside it, such as the Schema Registry's `_schemas`.
It also allows **Mark them as read** in **Utility > Consumer**, which moves a consumer group past downloaded messages, so that its
application no longer receives them.
Before you turn it on:

- enable [`sign_in`](#sign_in), because everyone who can open Kafka MAT can then publish;
- give the Kafka account write permission on the topics concerned, and read permission on the groups. Kafka refuses the
  others.

Each publish is noted in the log with its topic and place, never its content.

### Examples

**Apache Kafka without security**

```yaml
clusters:
  - id: orders-dev
    name: Orders development
    environment: development
    type: apache
    bootstrap_servers: broker-1:9092
    schema_registry_url: http://schema-registry:8081
```

**Apache Kafka with a user name, password and extra properties**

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
    properties:
      socket.keepalive.enable: true
```

**Confluent Cloud**

```yaml
clusters:
  - id: payments-cloud
    name: Payments
    environment: production
    type: confluent
    bootstrap_servers: pkc-xxxxx.region.provider.confluent.cloud:9092
    security:
      protocol: SASL_SSL
      sasl_mechanism: PLAIN
      sasl_username: env:CONFLUENT_KEY
      sasl_password: env:CONFLUENT_SECRET
```

**Google Cloud with Workload Identity**

```yaml
clusters:
  - id: events-gcp
    name: Events
    environment: production
    type: gcp
    bootstrap_servers: bootstrap.CLUSTER.REGION.managedkafka.PROJECT.cloud.goog:9092
    schema_registry_url: https://managedkafka.googleapis.com/v1/projects/PROJECT/locations/REGION/schemaRegistries/REGISTRY
    gcp:
      auth: workload_identity
```

**Google Cloud with a JSON key file**

```yaml
clusters:
  - id: events-gcp
    name: Events
    environment: production
    type: gcp
    bootstrap_servers: bootstrap.CLUSTER.REGION.managedkafka.PROJECT.cloud.goog:9092
    schema_registry_url: https://managedkafka.googleapis.com/v1/projects/PROJECT/locations/REGION/schemaRegistries/REGISTRY
    gcp:
      auth: service_account_key
      credentials_file: /etc/kafka-mat/credentials/credentials.json
```

Save the key as `credentials/credentials.json` in the project folder. Git ignores everything in that folder, and Docker
makes it available at the path shown. The key gives access to your Google project, so on Linux allow only the
container's user to read it:

```bash
sudo chown 10001 credentials/credentials.json && sudo chmod 400 credentials/credentials.json
```

For both ways:

- Leave `security` empty. Encryption and sign-in are set automatically.
- Grant the service account the role `roles/managedkafka.client`, and for the Schema Registry
  `roles/managedkafka.schemaRegistryViewer`.
- Tokens are requested and renewed automatically, and the same sign-in is used for Google's Schema Registry.
- The network must reach the cluster's private address, for example over a VPN when running outside Google Cloud.

**Several clusters**

```yaml
clusters:
  - id: orders-prod
    type: apache
    bootstrap_servers: orders-broker:9092
  - id: billing-prod
    type: apache
    bootstrap_servers: billing-broker:9092
```

## Moving from version 0.1.0

`configuration.json` and the `KMAT_*` and `KAFKA_*` environment variables are no longer read. Enter their values in
`config.yaml`, and keep each cluster's `id`, because its history and alerts are stored under it. The server refuses to
start while `KMAT_LOGIN` or `KMAT_BASIC_AUTH` is still set, so a protected installation cannot become open by accident.
