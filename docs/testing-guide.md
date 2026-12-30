# Test lab

Three Kafka brokers, a Schema Registry, a mail catcher and a workload in five formats, started next to Kafka MAT in
Docker. It produced the numbers in the [test report](test-report.md), and you can repeat all of them.

The lab is separate from a normal installation: it has its own name, containers and data. It has no encryption and no
sign-in, so its ports are open to your machine only.

## Start

You need Docker with Compose version 2 and about 4 GB of free memory for it. Ports 8787, 8025, 8081, 9092, 9192 and 9292
must be free. The first start builds the images, which takes several minutes.

```bash
./testing/lab.sh up
```

```bash
./testing/lab.sh work setup
```

Kafka MAT is at **http://127.0.0.1:8787** and the emails it sends are at **http://127.0.0.1:8025**. From your machine,
Kafka is at `localhost:9092,localhost:9192,localhost:9292` and the Schema Registry at `http://localhost:8081`.

| Topic | Format | Partitions | Messages | Consumer group |
|---|---|---|---|---|
| `Order.processing` | JSON | 5 | 300,000 | `order-processing-service` |
| `user.loyalty` | Avro | 4 | 100,000 | `user-loyalty-service` |
| `user.metadata` | Protobuf | 4 | 150,000 | `user-metadata-service` |
| `payment.floating.information` | JSON Schema | 5 | 250,000 | `payment-information-service` |
| `final.check.out.status` | Plain text | 5 | 200,000 | `checkout-status-service` |

Every message carries a number. The consumers decode each message and check the numbers, so a lost or repeated message is
noticed.

## Repeat the tests

Wait a minute after `setup`, so that the message history starts at zero.

| Test | Command |
|---|---|
| Publish 1,000,000 messages | `./testing/lab.sh work load` |
| Read everything that waits | `./testing/lab.sh work consume` |
| Steady flow with one slow group | `./testing/lab.sh work flow --rate 800 --seconds 60 --slow user.loyalty --delay-ms 50` |
| A traffic spike | `./testing/lab.sh work flow --topic user.metadata --rate 5000 --seconds 25 --drain 5` |
| Lose a broker, and bring it back | `./testing/lab.sh stop kafka-3`, then `./testing/lab.sh start kafka-3` |
| Compare Kafka MAT with the brokers and the database | `./testing/lab.sh check` |
| Check a downloaded zip file | `python3 testing/check_zip.py FILE.zip` |

Results are printed and saved in `testing/results/`. Alerts are created in the page with **New alert**; the report lists
[the ones used](test-report.md#alerts).

Run `check` when the consumers have stopped, and about a minute after the last message, because message counts are stored
once a minute.

## Stop

This deletes the lab's containers and all of its messages:

```bash
./testing/lab.sh down
```

## If containers do not start on macOS

Docker needs permission to read the folder this repository is in. For folders inside Documents, Desktop or Downloads,
macOS asks once, and containers hang until you answer. Allow it under **System Settings > Privacy & Security > Files and
Folders**, or keep the lab's files elsewhere:

```bash
mkdir -p ~/kafka-mat-lab/results && cp testing/config.yaml ~/kafka-mat-lab/ && export LAB_FILES=~/kafka-mat-lab
```
