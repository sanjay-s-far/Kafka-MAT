# Development

For people who change the source. To install Kafka MAT, use the [deployment guide](deployment.md).

## Requirements

- [Rust](https://rustup.rs) (stable) and a C compiler with `make`. On macOS: `xcode-select --install`
- [Node.js](https://nodejs.org) 24
- PostgreSQL for `flexi` mode, or none for `realtime`

## Run from source

`config.yaml` is written for Docker. To run from source, change these values in it, and do not commit the change:

| Key | Value |
|---|---|
| `server.listen` | `127.0.0.1:8787` |
| `server.mode` | `realtime`, or keep `flexi` and set `database.host` to your PostgreSQL |

Build the interface first, because it is compiled into the server:

```bash
npm --prefix ui ci && npm --prefix ui run build
```

```bash
CARGO_TARGET_DIR="$HOME/.cache/kafka-mat-target" cargo run --release --manifest-path server/Cargo.toml
```

`CARGO_TARGET_DIR` is needed only when the project path contains spaces, which the Kafka library's build cannot handle.

## Work on the interface

With the server running, start the development server, which reloads on every change:

```bash
npm --prefix ui run dev
```

## Test

```bash
CARGO_TARGET_DIR="$HOME/.cache/kafka-mat-target" cargo test --manifest-path server/Cargo.toml
```

One test loads the shipped `config.yaml`, so a mistake in that file fails the build.
