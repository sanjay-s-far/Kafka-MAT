#!/bin/sh
# Builds and starts Kafka MAT, or applies a change in config.yaml or .env.
# Docker Compose cannot read config.yaml, so this passes it the port from server.listen.
set -eu
cd "$(dirname "$0")"

[ -f .env ] || { echo "No .env file. Run: cp .env.example .env   and set KMAT_DB_PASSWORD in it." >&2; exit 1; }

listen=$(sed -n 's/^ *listen: *["'\'']\{0,1\}\([^"'\'' #]*\).*/\1/p' config.yaml | head -n 1)
port=${listen##*:}
case $port in
  '' | *[!0-9]*) echo "config.yaml: server.listen must be ADDRESS:PORT, for example 0.0.0.0:8787" >&2; exit 1 ;;
esac
case $listen in
  127.* | localhost:*) echo "config.yaml: server.listen must start with 0.0.0.0 in Docker, or nothing outside the container can connect" >&2; exit 1 ;;
esac

# A published image named in .env is used as it is. Otherwise the image is built from this folder.
build=--build
grep -q '^KMAT_IMAGE=.' .env && build=--no-build

KMAT_PORT=$port docker compose up -d "$build" --force-recreate kafka-mat
echo "Kafka MAT: http://127.0.0.1:$port"
