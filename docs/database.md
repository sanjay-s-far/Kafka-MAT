# Database

Flexi mode stores its data in PostgreSQL. Realtime mode needs no database: it keeps 24 hours in memory, has no
alerts, and keeps dashboards in the browser.

| `KMAT_MODE` | `KMAT_DATABASE_URL` | Result |
|---|---|---|
| empty | set | Flexi |
| empty | empty | Realtime, with a note in the log |
| `flexi` | set | Flexi |
| `flexi` | empty | The server stops with an error |
| `realtime` | anything | Realtime |

## Set it up

1. Create a database and a user for Kafka MAT. Run this as a PostgreSQL administrator, with your own password:

   ```sql
   CREATE USER kafka_mat WITH PASSWORD 'CHOOSE-A-PASSWORD';
   CREATE DATABASE kafka_mat OWNER kafka_mat;
   ```

2. Give the server the address, either in `configuration.json`:

   ```json
   { "KMAT_DATABASE_URL": "env:DATABASE_URL" }
   ```

   or as an environment variable:

   ```bash
   export KMAT_DATABASE_URL='postgres://kafka_mat:CHOOSE-A-PASSWORD@localhost:5432/kafka_mat'
   ```

3. Start the server. It creates the tables.

The address is `postgres://user:password@host:port/database`. Percent-encode special characters in the password
(`@` is `%40`, `:` is `%3A`, `/` is `%2F`, `#` is `%23`). For TLS, add `?sslmode=require`, or
`?sslmode=verify-full&sslrootcert=/path/to/ca.pem` to also check the server's certificate.

## How tables are created

At startup the server looks for its three tables. If any is missing it runs
[`deploy/postgres/schema.sql`](../deploy/postgres/schema.sql), which only creates what is not there. Existing tables
and their rows are left alone. It does not change the columns of a table that already exists.

If the server's user may not create tables, have a DBA run the file once:

```bash
psql "$KMAT_DATABASE_URL" -f deploy/postgres/schema.sql
```

The server's user then needs `SELECT`, `INSERT`, `UPDATE` and `DELETE` on the three tables.

## The tables

There are three. Everything else is in the code or in memory.

### 1. `kmat_metrics`: history for the charts

| Column | Type | Meaning |
|---|---|---|
| `cluster` | text | `KAFKA_CLUSTER_ID` |
| `metric` | text | For example `cluster.lag`, `topic.rate_in:orders.created` or `group.lag:billing` |
| `ts` | bigint | Unix time in seconds |
| `value` | double precision | The measurement |

Indexed on `(cluster, metric, ts)` and on `ts`. Rows older than 30 days are deleted as new ones arrive.

### 2. `kmat_alerts`: alert rules and their history

| Column | Type | Meaning |
|---|---|---|
| `id` | bigint | Generated row number |
| `kind` | text | `rule` or `event` |
| `rule_id` | text | The alert the row belongs to |
| `cluster` | text | `KAFKA_CLUSTER_ID` |
| `name` | text | Alert name |
| `ts` | bigint | When the rule was saved, or when the event happened |
| `body` | jsonb | The full rule (condition, schedule, recipients, message) or event (state, value) |

The newest 500 events are kept. Events stay after their rule is deleted.

### 3. `kmat_dashboards`: saved dashboards

| Column | Type | Meaning |
|---|---|---|
| `id` | text | Dashboard ID |
| `cluster` | text | `KAFKA_CLUSTER_ID` |
| `name` | text | Dashboard name |
| `position` | integer | Order in the list |
| `body` | jsonb | The dashboard and its widgets |

## How much space

Each collection, every 10 seconds, writes one row for each of these: 5 to 7 cluster totals, each topic, and two for
each consumer group. A row with its indexes takes about 210 bytes.

`rows in 30 days = (7 + topics + 2 × groups) × 259,200`

| Topics | Groups | Rows | Disk |
|---|---|---|---|
| 10 | 5 | 7 million | about 1.5 GB |
| 100 | 50 | 54 million | about 11 GB |
| 500 | 200 | 235 million | about 50 GB |

Size the database for your cluster, and use realtime mode if you do not need history or alerts.

## Run one copy

Run one Kafka MAT per database. Each copy collects on its own and keeps alert rules in memory, so two would store
every point twice and send every alert twice.
