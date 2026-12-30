# Test report

What was tested, what was measured and what was not. Run on 29 December 2026 with the [test lab](testing-guide.md),
which lets you repeat every test. The raw results are in [`testing/results`](../testing/results).

## Summary

| | Result |
|---|---|
| Messages published and read | **2,142,080** in five formats. **None lost** |
| Kafka MAT's counts against the brokers | **The same** for every topic, group and partition, in the page, the API and the database |
| Publishing 1,000,000 messages to three brokers | 63,000 to 314,000 a second, depending on the format |
| From producer to consumer, at 800 messages a second on each topic | **About 15 ms** for half of them, **under 25 ms** for 99% |
| Upload of 100,000 messages in the page | Stored in 0.07 s, and with the consumers within 0.14 s |
| 200,000 messages into a zip file | 0.75 s, in 8 files of 25,000. Every message present once |
| Alert rules | **All 9 fired and cleared** as they should, each with its emails |
| One of three brokers stopped | 25,003 messages sent during the outage, 25,003 stored, 25,003 read |

These are short runs on one laptop, where the network adds no delay. They show that Kafka MAT counts correctly and that it
is not the bottleneck at these volumes. They do not predict the speed of your cluster.

**Setup:** Apple M5 with 10 cores, Docker with 7.7 GB of memory. Apache Kafka 4.3.0 with three brokers, three copies of
each message and at least two confirmed. Confluent Schema Registry 8.3.0 and PostgreSQL 18. Producers and consumers use
Confluent's Python client 2.16, so Kafka MAT's numbers are checked against software it has nothing to do with.

## Publishing

One producer for each topic, one topic after the other. *Stored* means confirmed by at least two brokers.

| Topic | Format | Sent | Stored | Failed | Messages a second | MB a second |
|---|---|---|---|---|---|---|
| `Order.processing` | JSON | 300,000 | 300,000 | 0 | 295,277 | 23.8 |
| `user.loyalty` | Avro | 100,000 | 100,000 | 0 | 194,830 | 5.0 |
| `user.metadata` | Protobuf | 150,000 | 150,000 | 0 | 313,650 | 10.2 |
| `payment.floating.information` | JSON Schema | 250,000 | 250,000 | 0 | 63,351 | 5.8 |
| `final.check.out.status` | Plain text | 200,000 | 200,000 | 0 | 309,182 | 13.0 |

JSON Schema is slower because the client checks every message against the schema. The messages are small, 25 to 95 bytes.

![Overview with 1,000,000 messages waiting](images/testing/backlog.jpg)

## Consuming

Each group read its whole backlog, decoded every message and checked its number.

| Group | Consumers | Read | Missing | Repeated | Messages a second |
|---|---|---|---|---|---|
| `order-processing-service` | 5 | 300,000 | 0 | 0 | 2,128,026 |
| `user-loyalty-service` | 4 | 100,000 | 0 | 0 | 504,006 |
| `user-metadata-service` | 4 | 150,000 | 0 | 0 | 1,668,843 |
| `payment-information-service` | 5 | 250,000 | 0 | 0 | 227,134 |
| `checkout-status-service` | 5 | 200,000 | 0 | 0 | 2,333,682 |

The speed counts from the first message, after the consumers have joined, and lasts a fraction of a second. It is a peak,
not something to plan with. Kafka's own `kafka-consumer-perf-test` reached 1.6 to 1.8 million a second with one consumer on
the same topics, which confirms the size of these numbers.

## Rate of flow

All five topics for 60 seconds at 800 messages a second each. The loyalty group was slowed down on purpose: each of its
four consumers needed 50 ms for a message.

| Group | Arriving | Read, measured by the consumers | Read, shown by Kafka MAT | Half within | 99% within |
|---|---|---|---|---|---|
| `order-processing-service` | 800/s | 806/s | 800/s | 14.9 ms | 24.4 ms |
| `user-metadata-service` | 800/s | 800/s | 800/s | 14.2 ms | 23.2 ms |
| `payment-information-service` | 800/s | 801/s | 800/s | 15.0 ms | 23.4 ms |
| `checkout-status-service` | 800/s | 805/s | 800/s | 11.3 ms | 23.4 ms |
| `user-loyalty-service`, slowed | 800/s | **79/s** | **79/s** | 27 s | 54 s |

The times run from the producer to the consumer. When the flow stopped, the slow group had read 4,759 of 48,003 messages.
Kafka MAT showed 43,244 waiting, which is exactly the difference.

![The slowed group with its growing backlog and history of messages read](images/testing/slow-group.jpg)

## Alerts

| Alert | Fires when | How it was caused |
|---|---|---|
| Orders are waiting | Lag above 10,000 for 20 s | 300,000 unread messages |
| One payment partition is stuck | Largest partition lag above 5,000 for 20 s | 50,129 unread in one partition |
| Loyalty messages are waiting | Lag above 5,000 for 10 s | The slowed group |
| Loyalty processing is slow | Read rate below 100/s for 20 s | The slowed group, at 79/s |
| Checkout has no consumer | Fewer than 1 consumer for 10 s | Consumers stopped |
| Order producer is silent | Fewer than 10 messages/s for 20 s | Producer stopped |
| Metadata traffic spike | More than 2,000 messages/s | 5,000/s, measured as 5,002/s |
| A replica is missing | More than 0 for 10 s | One broker stopped |
| A partition is offline | More than 0 | A topic with one copy, on the stopped broker |

All nine fired and cleared. Together they produced 69 events, and all 69 emails arrived. An alert fires at the first check after its waiting
time, and checks run every 10 seconds. After the broker was stopped, the offline partition was reported within 10 seconds
and the missing replicas within 20.

![Five alerts firing](images/testing/alerts.jpg)

![The emails they sent](images/testing/emails.jpg)

**For slow processing, use lag.** An alert on a low read rate also fires when there is simply nothing to read, for example
at night. Lag grows only when messages really wait.

## Losing a broker

One of three brokers was stopped for about 25 seconds while orders arrived at 500 a second.

- 25,003 sent, 25,003 stored, 25,003 read, none repeated. 99% still reached a consumer within 46 ms.
- Kafka MAT kept collecting every 10 seconds through the stop, the restart and the move of groups between brokers.

## Publisher

One message in each format, published in the page, reached its consumer after **28 to 55 ms** and was decoded correctly.
The call itself takes about 23 ms, or half a second for the first one after Kafka MAT starts.

Files uploaded in the page, with the consumers running:

| File | Format | Stored | Refused | Time to store | Last message reached a consumer after |
|---|---|---|---|---|---|
| 100,000 orders | JSON | 100,000 | 0 | 0.07 s | 134 ms |
| 100,000 statuses | Plain text | 100,000 | 0 | 0.04 s | 72 ms |
| 50,000 profiles | Protobuf | 50,000 | 0 | 0.15 s | 160 ms |
| 20,000 loyalty updates | Avro | 20,000 | 0 | 0.15 s | 190 ms |
| 20,000 payments | JSON Schema | 20,000 | 0 | 0.15 s | 230 ms |
| 20,000 with 3 wrong lines | Avro | **0** | All | | Nothing was sent, and the 3 lines were named |

*Time to store* starts after the upload and the check of the lines. The consumers received every message once. *All read*
appeared in the page after 11 seconds, because the page asks for positions every 10 seconds.

The plain text run put all messages in one partition, which was then corrected. The same file now spreads over five
partitions with 19,766 to 20,176 messages each and took 0.59 s on a new topic.

How to do this yourself, with a picture of each step: [Publish and consume messages](publish-and-consume.md).

## Consumer

| Test | Result |
|---|---|
| 25,000 Avro messages on the page | Read, shown as JSON and saved to one file with 25,000 lines |
| 100,000 from a topic | 4 files of 25,000, made in 0.66 s |
| 200,000 waiting for a group, **kept** | 8 files of 25,000, made in 0.75 s. Exactly the 200,000 published. The group's position did not move |
| 100,000, 50,000 and 10,000 of them **marked as read** | Waiting went from 200,000 to 100,000, 50,000 and 40,000 |
| The group's own consumers afterwards | Received exactly the remaining 40,000 |
| Marked as read while consumers run | Refused by the page and by the server, with the reason |
| 473,009, a whole topic | 19 files, made in 2.8 s |
| The file on the server | Deleted after each complete download. Asking again answers that it is gone |

Every zip was opened with a separate script. No message was missing or there twice, and each file and partition matched the
manifest. JSON Lines, JSON and CSV were all covered.

## Counts in four places

After all tests, with every group finished:

| | Written | Read | Brokers | Kafka MAT API | PostgreSQL | Page |
|---|---|---|---|---|---|---|
| `Order.processing` | 505,412 | 505,412 | same | same | same | same |
| `user.loyalty` | 200,408 | 200,408 | same | same | same | same |
| `user.metadata` | 405,411 | 405,411 | same | same | same | same |
| `payment.floating.information` | 350,408 | 350,408 | same | same | same | same |
| `final.check.out.status` | 680,441 | 680,441 | same | same | same | same |

Lag was also compared on every partition with 1,000,000 messages waiting, and after the slow run. It was the same each time.

## Dashboard

A dashboard with seven widgets was built in the page: produced and read, a single number, lag, messages published, messages
read, lag per partition and traffic. While messages flowed at 300 a second, it showed 300 produced and 300 read, and
19.1K waiting where the API said 19,072. The dashboard, the alert rules and the history were still there after a restart.

![The dashboard while messages flow](images/testing/dashboard.jpg)

## What Kafka MAT itself used

| | |
|---|---|
| Memory | 13 MB after a restart, 150 MB after packing 473,009 messages |
| CPU between requests | Under 1% of one core |
| Database | About 200 bytes for each stored number, 5,165 of them in 37 minutes with 6 topics and 6 groups |

## Problems found and corrected

| Problem | Now |
|---|---|
| Each published message took 0.5 to 0.6 s | About 23 ms, because the connection is kept open |
| After groups moved to another broker, figures stood still for 48 seconds or more | Never older than the normal 10 seconds |
| A fast upload without keys put every message in one partition | Spread evenly |
| The overview counted unused groups with nothing waiting as falling behind | Only groups with messages waiting |
| Firing alerts could be hidden below quiet ones on the overview | Firing alerts come first |
| The page did not confirm that messages were marked as read | It waits for the group to move, then confirms |
| An export that found nothing left an empty file on the server | Deleted at once |

A code review after these tests found more, corrected on 30 December 2026:

| Problem | Now |
|---|---|
| Without sign-in, another website could publish through a visitor's browser | Refused |
| *Mark them as read* moved the group before the messages were saved | Moves only when the browser has the file |
| Avro: decimals written as text became other amounts, misspelled fields were dropped, wrong enum values became the default | Decimals are converted, and the others are refused with the line and the reason |
| One failed progress request made the page forget a running job | It tries again, and finds the job after leaving the page |
| A Schema Registry that does not answer stalled reading | Messages are shown undecoded, and it is asked again after 30 seconds |
| A short loss of a broker ended an export | It goes on with the other brokers |
| Zip files that nobody downloads could fill the disk | At most 2 GB wait for their download |
| *Messages read* jumped when a group began with another partition | Only messages really read are counted |
| Bars of message counts were uneven at a steady rate | Even |
| A corrected file could not be chosen again | It can |

## Not covered

- Encrypted and signed-in connections (TLS, SASL), Confluent Cloud and Google Cloud Managed Kafka.
- Delivery through a real mail provider, and Webex. Emails went to a test mail server inside the lab.
- Long runs, large messages, thousands of partitions, and network delay between machines. Each speed was measured once.
- Browsers other than Safari's engine, WebKit, which was used for these tests.

**Known behaviour**

- Alerts that are still firing are sent again after Kafka MAT restarts.
- No alert is sent when the whole cluster is unreachable.
