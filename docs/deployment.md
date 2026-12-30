# Deployment guide

Docker Compose is the supported way to run Kafka MAT. This guide takes an installation from the first build to
production.

| File | Purpose | Commit it? |
|---|---|---|
| [`Dockerfile`](../Dockerfile) | Builds the web interface and the server into one image | Yes |
| [`docker-compose.yml`](../docker-compose.yml) | Runs that image together with PostgreSQL | Yes |
| [`config.yaml`](../config.yaml) | Every application setting | Yes, as it holds no secrets |
| [`start.sh`](../start.sh) | Reads the port from `config.yaml`, then builds and starts with Compose | Yes |
| `.env` | Passwords and tokens | **Never** |
| `credentials/` | Google key files and private CA certificates | **Never** |

## 1. Install

From the project folder, create the secrets file:

```bash
cp .env.example .env
```

Set `KMAT_DB_PASSWORD` in `.env`. To generate a strong value:

```bash
openssl rand -hex 24
```

Restrict the file to your own account:

```bash
chmod 600 .env
```

Build and start:

```bash
./start.sh
```

Check that both services are `healthy`:

```bash
docker compose ps
```

The application is at http://127.0.0.1:8787 and starts with a simulated cluster.

## 2. Connect your clusters

Replace the demo entry in `config.yaml`, using the [cluster examples](configuration-cheat-sheet.md#examples), and add any secrets to
`.env`. Then apply both files:

```bash
./start.sh
```

`config.yaml` must be readable by the container's user (`chmod 644 config.yaml`).

**Network addresses.** The container has its own network, so `localhost` in `config.yaml` means the container itself.
The brokers' *advertised* addresses must also be reachable from the container, because Kafka clients reconnect to the
addresses that the brokers announce.

**Private certificate authority.** Save the certificate in the `credentials` folder, and set
`security.ca_certificate` to its path inside the container, such as `/etc/kafka-mat/credentials/ca.pem`.

## 3. Secure it

Kafka MAT can display message contents, so complete both steps before giving anyone else access.

**Enable sign-in.** In `config.yaml`:

```yaml
sign_in:
  enabled: true
  username: admin
  password: env:KMAT_ADMIN_PASSWORD
```

Define `KMAT_ADMIN_PASSWORD` in `.env` and run `./start.sh`.

**Add HTTPS.** The port from `server.listen` is published on `127.0.0.1` only. Run a reverse proxy on the same host to provide HTTPS.
With [Caddy](https://caddyserver.com/docs/quick-starts/reverse-proxy), the complete configuration is:

```text
kafka-mat.example.com {
    reverse_proxy 127.0.0.1:8787
}
```

With another proxy, forward the `X-Forwarded-Proto` header so that the session cookie is marked as secure.

**Limit Kafka permissions.** Create a dedicated Kafka account that can read and describe topics and describe consumer
groups. Add write permission only on topics that people may publish to, and only for clusters with
[`allow_publish: true`](configuration-cheat-sheet.md#allowing-people-to-publish).

## 4. Operate it

| Task | Command |
|---|---|
| Follow the log | `docker compose logs -f kafka-mat` |
| Apply a change in `config.yaml` or `.env` | `./start.sh` |
| Stop, keeping all data | `docker compose down` |

> [!WARNING]
> `docker compose down -v` also deletes the database volume, including all history, alert rules and dashboards.

`http://127.0.0.1:8787/healthz` answers `ok` while the process is running. It does not test the connection to Kafka.

### Back up

```bash
docker compose exec -T postgres pg_dump -U kafka_mat -Fc kafka_mat > kafka-mat.dump
```

Store the file on another machine, and rehearse a restore before you need one. The following replaces the current
contents of the database with the backup:

```bash
docker compose stop kafka-mat
```

```bash
docker compose exec -T postgres pg_restore -U kafka_mat -d kafka_mat --clean --if-exists < kafka-mat.dump
```

```bash
docker compose start kafka-mat
```

### Upgrade

Take a backup and read the release notes first. Then update the source, keeping your own edits to `config.yaml`:

```bash
git pull --rebase --autostash
```

```bash
./start.sh
```

## 5. Publish the image

Building once and deploying the same image everywhere keeps environments identical. The workflow in
[`.github/workflows/docker.yml`](../.github/workflows/docker.yml) builds for Intel and ARM and publishes to Docker Hub.

1. In Docker Hub, create an access token with read and write permission.
2. In the GitHub repository, open **Settings → Secrets and variables → Actions** and add `DOCKERHUB_USERNAME` and
   `DOCKERHUB_TOKEN`.
3. Publish a GitHub release such as `v0.2.0`. The image receives the tags `0.2.0` and `latest`.

A target server then needs only `start.sh`, `docker-compose.yml`, `config.yaml` and `.env`, with the image named in `.env`:

```text
KMAT_IMAGE=your-account/kafka-mat:0.2.0
```

```bash
./start.sh
```

When `.env` names an image, `start.sh` downloads that image instead of building one. Use a version tag in production rather than `latest`, so that every upgrade is deliberate.

## Troubleshooting

| Symptom | Cause and action |
|---|---|
| Compose reports `set KMAT_DB_PASSWORD in .env` | `.env` is missing or the value is empty |
| The log says `unknown field` | A key in `config.yaml` is misspelled. The message names the key and the accepted ones |
| The log says `environment variable NAME is not set` | `config.yaml` refers to `env:NAME`, which `.env` does not define |
| `cannot connect to PostgreSQL` after changing the password | PostgreSQL keeps the password from its first start. Restore the old value, or change it in the database with `ALTER USER` |
| `cannot reach the cluster` | Check the bootstrap address, the brokers' advertised addresses and the security settings, all from the container's point of view |
| The page does not open after changing the port | The service was started with `docker compose up`, which cannot read `config.yaml`. Run `./start.sh` |
| The page does not open from another machine | Expected: the port is local. Use the reverse proxy |
