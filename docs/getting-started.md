# Getting started

## Requirements

- Rust (stable) and Node 24, or Docker.
- PostgreSQL for Flexi mode (30 days of history and alerts). Without it the app runs in realtime mode.

## Run from source

Run these from the project folder. Build the UI first, because it is embedded in the server.

```bash
npm --prefix ui ci && npm --prefix ui run build
```

```bash
CARGO_TARGET_DIR="$HOME/.cache/kafka-mat-target" cargo run --release --manifest-path server/Cargo.toml
```

`CARGO_TARGET_DIR` is needed only when the project path contains spaces, which breaks the librdkafka build.

Open http://127.0.0.1:8787. With no bootstrap address set, you see a simulated demo cluster.

## Turn on Flexi mode

Create a database (see [Database](database.md)), then start the server with its address:

```bash
KMAT_DATABASE_URL='postgres://kafka_mat:CHOOSE-A-PASSWORD@localhost:5432/kafka_mat' CARGO_TARGET_DIR="$HOME/.cache/kafka-mat-target" cargo run --release --manifest-path server/Cargo.toml
```

The tables are created on the first start.

## Connect your cluster

Either fill in [`configuration.json`](../configuration.json):

```json
{
  "KAFKA_CLUSTERS": [
    { "KAFKA_CLUSTER_NAME": "Local Kafka", "KAFKA_BOOTSTRAP_URL": "localhost:9092" }
  ]
}
```

or set environment variables, which win over the file:

```bash
KAFKA_CLUSTER_NAME="Local Kafka" KAFKA_BOOTSTRAP_URL="localhost:9092" CARGO_TARGET_DIR="$HOME/.cache/kafka-mat-target" cargo run --release --manifest-path server/Cargo.toml
```

Restart the server after any change.

## Work on the UI

Keep the server running and start the UI dev server:

```bash
npm --prefix ui run dev
```

## Run the tests

```bash
CARGO_TARGET_DIR="$HOME/.cache/kafka-mat-target" cargo test --manifest-path server/Cargo.toml
```
