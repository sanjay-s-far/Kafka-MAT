#!/bin/sh
# Runs the test lab. See docs/testing-guide.md.
#   lab.sh up               build and start everything
#   lab.sh work COMMAND     run a workload command, for example: lab.sh work setup
#   lab.sh check            compare Kafka MAT with the brokers and the database
#   lab.sh down             stop, and delete the lab's containers and data
#   lab.sh ...              any other docker compose command, for example: lab.sh logs kafka-mat
#
# LAB_FILES is the folder with config.yaml and results/, when it should not be testing/. Useful on macOS when
# Docker has no permission to read the folder this repository is in.
set -eu
cd "$(dirname "$0")/.."
compose() { KMAT_PORT=8787 docker compose --env-file testing/lab.env -f docker-compose.yml -f testing/docker-compose.yml "$@"; }
case ${1:-} in
  up) compose up -d --build --wait && echo "Kafka MAT: http://127.0.0.1:8787   caught emails: http://127.0.0.1:8025" ;;
  work) shift; compose run --rm workload "$@" ;;
  check) compose run --rm workload lag | python3 testing/check.py docker exec "$(compose ps -q postgres)" ;;
  down) compose --profile work down --volumes ;;
  *) compose "$@" ;;
esac
