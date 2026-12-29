# Configuration

All settings live in one file, `configuration.json`. Every key is also the name of an environment variable.

## Which value wins

1. An environment variable with the key's name, if it is not empty.
2. The value in `configuration.json`. An empty string means "not set".
3. The built-in default.

The server reads `configuration.json` in the folder it is started from. `KMAT_CONFIG` points it somewhere else.
If the file does not exist, only environment variables and defaults are used. A misspelled key stops the server
with an "unknown field" error. Changes apply after a restart.

The **Settings** screen shows what the server is running with. User names are shown; passwords and tokens appear as `***`.

## Server

| Key | Meaning | Default |
|---|---|---|
| `KMAT_LISTEN` | Address and port | `127.0.0.1:8787` |
| `KMAT_MODE` | `flexi` (30 days in PostgreSQL, alerts) or `realtime` (24 hours in memory) | `flexi` if a database is set, else `realtime` |
| `KMAT_DATABASE_URL` | PostgreSQL address for Flexi mode, see [Database](database.md) | none |
| `KMAT_LOGIN` | `enabled` to show a sign-in page, or `disabled` | `disabled` |
| `KMAT_USERNAME` | Sign-in username. Required when the login is enabled | none |
| `KMAT_PASSWORD` | Sign-in password. Required when the login is enabled | none |
| `KMAT_CONFIG` | Path to the configuration file. Environment only | `configuration.json` |

## Sign-in

```json
{
  "KMAT_LOGIN": "enabled",
  "KMAT_USERNAME": "admin",
  "KMAT_PASSWORD": "env:KAFKA_MAT_PASSWORD"
}
```

A session lasts 12 hours. **Sign out** ends it, and so does a server restart. Attempts are checked one at a time, with
a one second wait after a wrong one. There is one account. Use TLS in front of any server that is not on localhost,
otherwise the password travels in clear text.

Scripts that call the API sign in first and keep the cookie:

```bash
curl -c cookies.txt -H 'content-type: application/json' -d '{"username":"admin","password":"..."}' http://127.0.0.1:8787/api/login
```

`KMAT_BASIC_AUTH` is no longer supported. The server refuses to start while that environment variable is set.

## Alert channels

| Key | Meaning |
|---|---|
| `KMAT_SMTP_URL` | Mail server, without a username or password: `smtps://smtp.example.com:465` or `smtp://relay.internal:25` |
| `KMAT_SMTP_USERNAME` | Mail account. Leave empty for a relay that needs no sign-in |
| `KMAT_SMTP_PASSWORD` | Its password. Set together with the username |
| `KMAT_EMAIL_FROM` | Sender address. Required with `KMAT_SMTP_URL` |
| `KMAT_WEBEX_BOT_TOKEN` | Access token of the Webex bot |

## Clusters

`KAFKA_CLUSTERS` is a list, one entry for each cluster.

| Key | Meaning | Default |
|---|---|---|
| `KAFKA_CLUSTER_ID` | Unique, stable identifier. History and alerts are stored under it | `demo`, `local`, then `cluster-2`, `cluster-3` |
| `KAFKA_CLUSTER_NAME` | Name shown in the UI | the ID |
| `KAFKA_CLUSTER_ENVIRONMENT` | For example `production` | empty |
| `KAFKA_CLUSTER_TYPE` | `apache`, `confluent`, `gcp`, `compatible` or `demo` | `apache` with a bootstrap address, otherwise `demo` |
| `KAFKA_BOOTSTRAP_URL` | Brokers, `host:port`, separated by commas | required except for `demo` |
| `KAFKA_SCHEMA_REGISTRY_URL` | Schema registry address | none |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL` | librdkafka's default (`SASL_SSL` for `gcp`) |
| `KAFKA_SASL_MECHANISM` | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` or `OAUTHBEARER` | `OAUTHBEARER` for `gcp` |
| `KAFKA_SASL_USERNAME` | User name or API key | none |
| `KAFKA_SASL_PASSWORD` | Password or API secret | none |
| `KAFKA_SSL_CA_LOCATION` | Path to a private CA certificate | system CAs |
| `KAFKA_GCP_AUTH_PRINCIPAL` | Service account email, `gcp` only | read from the metadata server |
| `KAFKA_PROPERTIES` | Any other [librdkafka property](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) | `{}` |

A `KAFKA_*` environment variable applies to the **first** cluster in the list. With no list at all, the variables
describe one cluster. `KAFKA_PROPERTIES` cannot be set from the environment.

## Secrets

Do not commit passwords or tokens in `configuration.json`. Any text value can be `"env:NAME"`, which reads the
environment variable `NAME`. This also works for clusters after the first one:

```json
{
  "KAFKA_CLUSTERS": [
    {
      "KAFKA_CLUSTER_ID": "cloud",
      "KAFKA_CLUSTER_TYPE": "confluent",
      "KAFKA_BOOTSTRAP_URL": "pkc-xxxxx.region.provider.confluent.cloud:9092",
      "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
      "KAFKA_SASL_MECHANISM": "PLAIN",
      "KAFKA_SASL_USERNAME": "env:CONFLUENT_KEY",
      "KAFKA_SASL_PASSWORD": "env:CONFLUENT_SECRET"
    }
  ]
}
```

The server stops at startup if a referenced variable is not set.

## Google Cloud Managed Service for Apache Kafka

Set `KAFKA_CLUSTER_TYPE` to `gcp` and `KAFKA_BOOTSTRAP_URL` to the cluster's bootstrap address. Kafka MAT signs in
with the pod or VM service account, which needs `roles/managedkafka.client`. There is no password to store.
