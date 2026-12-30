# Database

In `flexi` mode, Kafka MAT stores its history, alert rules and dashboards in PostgreSQL. The Compose file includes a
PostgreSQL 18 server, so a standard installation needs nothing from this page. `realtime` mode uses no database.

## Use your own PostgreSQL

Choose this when your organisation already operates PostgreSQL with backups and monitoring.

1. As an administrator, create an account and a database:

   ```sql
   CREATE USER kafka_mat WITH PASSWORD 'CHOOSE-A-PASSWORD';
   CREATE DATABASE kafka_mat OWNER kafka_mat;
   ```

2. Describe it in `config.yaml`, and put the password in `.env`:

   ```yaml
   database:
     host: db.example.com
     port: 5432
     name: kafka_mat
     username: kafka_mat
     password: env:KMAT_DB_PASSWORD
     ssl_mode: verify-full
   ```

3. In `docker-compose.yml`, remove the `postgres` service, the `depends_on` entry that refers to it and the `pgdata`
   volume.

4. Start Kafka MAT. It creates its tables.

## How tables are created

At startup the server looks for its three tables. If any is missing it runs
[`deploy/postgres/schema.sql`](../deploy/postgres/schema.sql), which only creates what is not there. Existing tables
and their rows are left alone. It does not change the columns of a table that already exists.

If the server's user may not create tables, have a DBA run the file once:

```bash
psql -h HOST -U USER -d kafka_mat -f deploy/postgres/schema.sql
```

The server's user then needs `SELECT`, `INSERT`, `UPDATE` and `DELETE` on the three tables.

## The tables

There are three. Everything else is in the code or in memory.

### 1. `kmat_metrics`: history for the charts

| Column | Type | Meaning |
|---|---|---|
| `cluster` | text | The cluster's `id` |
| `metric` | text | For example `cluster.lag`, `topic.rate_in:orders.created`, `topic.count:orders.created` or `group.lag:billing` |
| `ts` | bigint | Unix time in seconds |
| `value` | double precision | The measurement |

Indexed on `(cluster, metric, ts)` and on `ts`. Rows older than 30 days are deleted as new ones arrive.

### 2. `kmat_alerts`: alert rules and their history

| Column | Type | Meaning |
|---|---|---|
| `id` | bigint | Generated row number |
| `kind` | text | `rule` or `event` |
| `rule_id` | text | The alert the row belongs to |
| `cluster` | text | The cluster's `id` |
| `name` | text | Alert name |
| `ts` | bigint | When the rule was saved, or when the event happened |
| `body` | jsonb | The full rule (condition, schedule, recipients, message) or event (state, value) |

The newest 500 events are kept. Events stay after their rule is deleted.

### 3. `kmat_dashboards`: saved dashboards

| Column | Type | Meaning |
|---|---|---|
| `id` | text | Dashboard ID |
| `cluster` | text | The cluster's `id` |
| `name` | text | Dashboard name |
| `position` | integer | Order in the list |
| `body` | jsonb | The dashboard and its widgets |

## Storage requirements

Each collection, every 10 seconds, writes one row for each of these: 5 to 7 cluster totals, each topic, and two for
each consumer group. Once a minute it adds one message count for each topic and each group, and a second one
for a group whose positions differ from what it has read (`group.ahead`), so that counting goes on after a restart. A row
with its indexes takes about 210 bytes.

`rows in 30 days = (7 + topics + 2 × groups) × 259,200 + (topics + groups) × 43,200`

| Topics | Groups | Rows | Disk |
|---|---|---|---|
| 10 | 5 | 8 million | about 1.6 GB |
| 100 | 50 | 60 million | about 13 GB |
| 500 | 200 | 265 million | about 56 GB |

Size the database for your cluster, and use `realtime` mode if you do not need history or alerts.

## Run one copy

Run one Kafka MAT per database. Each copy collects on its own and keeps alert rules in memory, so two would store
every point twice and send every alert twice.
