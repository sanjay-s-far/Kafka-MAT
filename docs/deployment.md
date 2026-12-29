# Deployment

The app can read messages, so treat it as sensitive. Set `KMAT_LOGIN=enabled` with `KMAT_USERNAME` and `KMAT_PASSWORD` whenever it listens beyond localhost,
put TLS in front of it, and give its Kafka principal read and describe rights only.

Flexi mode needs a PostgreSQL database, see [Database](database.md). Run one copy of Kafka MAT per database.

## Docker Compose

Starts Kafka MAT with PostgreSQL and a throwaway single-node Kafka, using [`deploy/compose.json`](../deploy/compose.json):

```bash
docker compose up --build
```

The database password is for local trials only; change it with `KMAT_DB_PASSWORD` before the first start.

The sign-in (`KMAT_LOGIN`, `KMAT_USERNAME`, `KMAT_PASSWORD`) and alert settings are passed through from your shell (`KMAT_SMTP_URL`, `KMAT_SMTP_USERNAME`, `KMAT_SMTP_PASSWORD`, `KMAT_EMAIL_FROM`, `KMAT_WEBEX_BOT_TOKEN`).

The image sets `KMAT_LISTEN=0.0.0.0:8787` and `KMAT_CONFIG=/etc/kafka-mat/configuration.json`. Being an environment
variable, `KMAT_LISTEN` wins over the file. Mount your own file at that path, and pass `KMAT_DATABASE_URL`.

## uv

Build the UI, then install the tool from the project folder:

```bash
npm --prefix ui ci && npm --prefix ui run build
```

```bash
uv tool install .
```

Start `kafka-mat` in the folder that holds your `configuration.json`, or set `KMAT_CONFIG`.

## Helm

The chart is in [`deploy/helm/kafka-mat`](../deploy/helm/kafka-mat). Build the image and push it to your registry,
then write a values file, for example `my-values.yaml`:

```yaml
image:
  repository: REGISTRY/kafka-mat
  tag: "0.1.0"
existingSecret: kafka-mat-secrets
config:
  KMAT_MODE: flexi
  KAFKA_CLUSTERS:
    - KAFKA_CLUSTER_ID: prod
      KAFKA_CLUSTER_NAME: Orders platform
      KAFKA_CLUSTER_ENVIRONMENT: production
      KAFKA_CLUSTER_TYPE: apache
      KAFKA_BOOTSTRAP_URL: broker-1:9092,broker-2:9092
```

`config` is written to `configuration.json` in a ConfigMap. Helm replaces lists as a whole, so give every cluster
entry you want. Secrets go in a Kubernetes Secret, whose keys become environment variables:

```bash
kubectl create namespace kafka-mat
```

```bash
kubectl -n kafka-mat create secret generic kafka-mat-secrets --from-literal=KMAT_LOGIN=enabled --from-literal=KMAT_USERNAME=admin --from-literal=KMAT_PASSWORD='CHOOSE-A-PASSWORD' --from-literal=KMAT_DATABASE_URL='postgres://kafka_mat:PASSWORD@DB-HOST:5432/kafka_mat'
```

```bash
helm upgrade --install kafka-mat deploy/helm/kafka-mat -n kafka-mat -f my-values.yaml
```

Single settings can also be given on the command line:

```bash
helm upgrade --install kafka-mat deploy/helm/kafka-mat -n kafka-mat -f my-values.yaml --set env.KAFKA_BOOTSTRAP_URL=broker-3:9092
```

The pod restarts by itself when `config` changes. After changing only the Secret, restart it:

```bash
kubectl -n kafka-mat rollout restart deployment/kafka-mat
```

For Google Managed Kafka on GKE, set `KAFKA_CLUSTER_TYPE: gcp` and add the Workload Identity annotation under
`serviceAccount.annotations`. The Google service account also needs a `roles/iam.workloadIdentityUser` binding to
the Kubernetes service account.

## Plain Kubernetes

[`deploy/k8s/kafka-mat.yaml`](../deploy/k8s/kafka-mat.yaml) does the same without Helm. The steps are at the top of
the file.
