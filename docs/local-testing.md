# Local testing with a real Kafka

This runs a Kafka broker and Schema Registry on your machine with the
[Confluent Community](https://www.confluent.io/confluent-community-license/) archive, which has its own license.
No Docker is needed. The steps were run on macOS with JDK 27. If Kafka fails to start with a Java error, use a
JDK that Confluent supports, such as 21.

## 1. Download, once (about 430 MB)

```bash
mkdir -p ~/kafka && curl -L https://packages.confluent.io/archive/8.3/confluent-community-8.3.0.tar.gz | tar -xz -C ~/kafka
```

All commands below run in `~/kafka/confluent-8.3.0`.

## 2. Keep it on this machine

In `etc/kafka/server.properties`:

```properties
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
```

In `etc/schema-registry/schema-registry.properties`:

```properties
listeners=http://127.0.0.1:8081
kafkastore.bootstrap.servers=PLAINTEXT://127.0.0.1:9092
```

Use `127.0.0.1` in every place. With `localhost` in some of them, the Messages view can fail to connect.

## 3. Start Kafka

Format the storage the first time only:

```bash
bin/kafka-storage format --standalone -t "$(bin/kafka-storage random-uuid)" -c etc/kafka/server.properties
```

```bash
bin/kafka-server-start etc/kafka/server.properties
```

The data is in `/tmp/kraft-combined-logs`. If that folder is cleared, format again.

## 4. Start Schema Registry, in a second terminal

```bash
bin/schema-registry-start etc/schema-registry/schema-registry.properties
```

## 5. Point Kafka MAT at it

In `configuration.json`, then restart Kafka MAT:

```json
{
  "KAFKA_CLUSTERS": [
    {
      "KAFKA_CLUSTER_ID": "local",
      "KAFKA_CLUSTER_NAME": "Local Kafka",
      "KAFKA_BOOTSTRAP_URL": "127.0.0.1:9092",
      "KAFKA_SCHEMA_REGISTRY_URL": "http://127.0.0.1:8081"
    }
  ]
}
```

## 6. Create some data

```bash
bin/kafka-topics --bootstrap-server 127.0.0.1:9092 --create --topic orders --partitions 3
```

100 messages a second for an hour:

```bash
bin/kafka-producer-perf-test --topic orders --num-records 360000 --record-size 200 --throughput 100 --producer-props bootstrap.servers=127.0.0.1:9092
```

A consumer group, in another terminal:

```bash
bin/kafka-console-consumer --bootstrap-server 127.0.0.1:9092 --topic orders --group billing
```

An Avro message, which also registers a schema:

```bash
echo '{"id":1}' | bin/kafka-avro-console-producer --bootstrap-server 127.0.0.1:9092 --topic orders-avro --property schema.registry.url=http://127.0.0.1:8081 --property value.schema='{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}'
```

A second version of that schema:

```bash
curl -X POST -H 'Content-Type: application/vnd.schemaregistry.v1+json' http://127.0.0.1:8081/subjects/orders-avro-value/versions -d '{"schema":"{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"},{\"name\":\"currency\",\"type\":\"string\",\"default\":\"INR\"}]}"}'
```

## 7. Things to try

| Do this | Expect |
|---|---|
| Run the producer and consumer | `billing` is keeping up, with a few hundred messages waiting at most |
| Stop the consumer | The messages waiting climb |
| Add an alert on `billing` lag above 2,000 | It fires, and clears after you restart the consumer. Needs Flexi mode |
| Open Schemas | `orders-avro-value` with 2 versions |
| Stop the broker | Statuses show as unknown, and recover when you restart it |

## Stop

Press Ctrl+C in each terminal, the Kafka one last.
