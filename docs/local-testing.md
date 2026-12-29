# Evaluate with a trial Kafka

The Compose file includes an optional single-node Apache Kafka broker. Use it to see lag, history and alerts respond to
real traffic. It has no security and does not preserve its data, so it is unsuitable for anything else.

Complete the [installation](deployment.md#1-install) first.

## 1. Start the broker

```bash
docker compose --profile trial up -d kafka
```

## 2. Connect Kafka MAT

In `config.yaml`, replace the demo entry:

```yaml
clusters:
  - id: trial
    name: Trial Kafka
    environment: development
    type: apache
    bootstrap_servers: kafka:19092
```

```bash
./start.sh
```

## 3. Generate traffic

Create a topic:

```bash
docker compose --profile trial exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic orders --partitions 3
```

Produce 100 messages a second for an hour:

```bash
docker compose --profile trial exec kafka /opt/kafka/bin/kafka-producer-perf-test.sh --topic orders --num-records 360000 --record-size 200 --throughput 100 --producer-props bootstrap.servers=kafka:19092
```

In a second terminal, consume them as the group `billing`:

```bash
docker compose --profile trial exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic orders --group billing
```

## 4. Rehearse an incident

| Action | Expected result |
|---|---|
| Leave both running | `billing` keeps up, with a few hundred messages waiting at most |
| Create an alert for `billing` lag above 2,000 | The rule is listed as clear |
| Stop the consumer with Ctrl+C | Lag climbs, and the alert fires after about 20 seconds plus any delay you set |
| Start the consumer again | Lag falls and the alert resolves |
| Run `docker compose --profile trial stop kafka` | Statuses change to *Unknown* |
| Run `docker compose --profile trial start kafka` | Statuses recover |

## 5. Remove the broker

```bash
docker compose --profile trial rm -sf kafka
```
