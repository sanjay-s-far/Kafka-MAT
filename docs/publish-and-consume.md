# Publish and consume messages

How to send messages to Kafka in each format, how to be sure they arrived, and how to save messages from Kafka to a
file. Every picture comes from the [test lab](testing-guide.md), and the numbers behind them are in the
[test report](test-report.md).

- [Before you start](#before-you-start)
- [Publish one message](#publish-one-message): [plain text](#plain-text), [JSON](#json), [Avro](#avro), [Protobuf](#protobuf), [JSON Schema](#json-schema)
- [Publish many messages](#publish-many-messages): [typed](#several-messages), [from a file](#from-a-file)
- [Know that everything arrived](#know-that-everything-arrived)
- [Consume messages](#consume-messages): [on the page](#up-to-25000-messages), [as a zip file](#more-than-25000-messages)
- [Keep the messages, or mark them as read](#keep-the-messages-or-mark-them-as-read)
- [Limits](#limits)

## Before you start

Publishing is off until [`allow_publish: true`](configuration-cheat-sheet.md#allowing-people-to-publish) is set for the
cluster in `config.yaml`. Reading needs no setting. Avro, Protobuf and JSON Schema also need the cluster's
`schema_registry_url`.

## Publish one message

Open **Utility > Publisher**, keep **One message** selected, then:

1. Choose the **Topic**. To start from a consumer group instead, choose **Consumer group** at the top right of the form.
2. Choose the **Format**.
3. Type a **Key** if you want one. Messages with the same key go to the same partition and stay in order.
4. Type the **Message**, add headers if needed, and select **Publish**.

| Format | What you type | What Kafka MAT does with it |
|---|---|---|
| Plain text | Anything | Sends it as typed |
| JSON | A JSON value | Checks that it is JSON, then sends it as typed |
| Avro, Protobuf or JSON Schema | JSON with the schema's fields | Checks it against the newest version of the schema and sends it in the schema's format |

### Plain text

Any text, such as a log line: `seq=9000001|order=ORD-000001|status=CONFIRMED`

![Publisher with a plain text message](images/testing/publish-text.jpg)

### JSON

```json
{ "seq": 9000001, "orderId": "ORD-000001", "status": "CREATED", "items": 2, "total": 499.00 }
```

This picture also has a header named `source`.

![Publisher with a JSON message and a header](images/testing/publish-json.jpg)

### Avro

Choose **Avro, Protobuf or JSON Schema**. The schema named after the topic, here `user.loyalty-value`, is chosen for you.
Write the fields as JSON. A field that may be empty takes `null` or the plain value.

```json
{ "seq": 9000001, "userId": "user-1", "tier": "GOLD", "points": 1200, "referrer": null }
```

![Publisher with an Avro message](images/testing/publish-avro.jpg)

### Protobuf

The same steps. Field names can be written as in the schema (`user_id`) or in the usual JSON form (`userId`).

```json
{ "seq": 9000001, "userId": "user-1", "country": "IN", "device": "ios", "marketingConsent": true }
```

![Publisher with a Protobuf message](images/testing/publish-protobuf.jpg)

### JSON Schema

The same steps again. A value the schema forbids, such as an unknown currency, is refused before anything is sent.

```json
{ "seq": 9000001, "paymentId": "PAY-9000001", "amount": 2499.50, "currency": "INR", "method": "UPI" }
```

![Publisher with a JSON Schema message](images/testing/publish-jsonschema.jpg)

## Publish many messages

### Several messages

Choose **Several messages** and write one message on each line. The button shows how many it will send. For every format
except plain text, **Field to use as key** takes the key from a field of each message, such as `orderId`.

![Four JSON messages published together](images/testing/publish-several.jpg)

### From a file

1. Choose **From a file**, then the topic and format.
2. Select **Choose a file**. Each line of the file becomes one message, and empty lines are skipped. The page shows the
   number of messages and the first lines, so you can check them.
3. Select **Publish**.

**If any line is wrong, nothing is sent.** The page names the lines to correct, so a file is never half published. Here
3 of 20,000 lines are wrong:

![An upload refused with the three wrong lines named](images/testing/upload-mistakes.jpg)

For Avro and Protobuf, the file holds JSON lines too. Kafka MAT converts them. A field the schema does not have, a missing
field without a default and a value the schema does not allow are all wrong lines.

## Know that everything arrived

There are two questions, and the page answers both.

**Does Kafka have it?** A message counts as *stored* only when Kafka has confirmed it, on as many brokers as the topic
requires. One message shows its partition and offset. Many messages show **All 100,000 messages are stored in Kafka** in
green, with the time, the speed, how many were refused, and the offsets in each partition.

**Has my application processed it?** *Read by your consumers* compares each group's position with those offsets. **All
read** means that the group has moved past every one of them. This is refreshed every 10 seconds, so it appears later than
the consumers really finish.

![100,000 messages stored, and all of them read](images/testing/upload-result.jpg)

For single messages, the list on the right changes from *Not read by a consumer group yet* to the name of the group:

![Five messages in five formats, each read by its group](images/testing/publish-read-by.jpg)

"Read" means that the application asked Kafka to remember that it is past the message. Whether its own work succeeded is
something only the application knows.

## Consume messages

Open **Utility > Consumer**. Choose a topic or a consumer group, which messages, and how many.

| Which messages | Gives you |
|---|---|
| Not read by the group yet | What waits for the group. Only when you read from a consumer group |
| Latest messages | The newest ones |
| Oldest messages | From the start of the topic |
| Since a time | Everything from a date and time |

Avro, Protobuf and JSON Schema messages are shown and saved as readable JSON, with the schema they were written with.

### Up to 25,000 messages

Select **Read messages**. The newest 50 appear on the page. **Download file** saves all of them as JSON Lines, JSON or
CSV.

![25,000 Avro messages read and shown as JSON](images/testing/consume-page.jpg)

### More than 25,000 messages

1. Choose 50,000 to 500,000 under **At most**, and a **File format**.
2. Select **Create zip file**. The messages are split into files of 25,000 each.
3. Select **Download zip file**.

![100,000 messages in four files of 25,000](images/testing/consume-zip.jpg)

The zip also holds `manifest.json`, with the number of messages in each file and the first and last offset of every
partition, so you can prove that nothing is missing. This checks it for you, and needs only Python 3:

```bash
python3 testing/check_zip.py ~/Downloads/Order.processing.zip
```

**The file is deleted from the server as soon as your browser has all of it.** The page confirms it, and **Save again**
stores another copy until you leave the page. A download that breaks off can be repeated. If nobody downloads a file, it is
deleted after about an hour, or earlier when newer files need the space.

You can leave the page while the file is made. It is still there when you come back in the same browser tab.

![The page after the download, saying that the file was deleted](images/testing/consume-keep.jpg)

## Keep the messages, or mark them as read

Kafka never removes a message because someone read it. It stays on the topic until its retention time ends, and each
consumer group only remembers how far it has come. So a message is "gone" for a group when the group's position moves
past it. When you read **Not read by the group yet**, you decide with **Afterwards**:

| Afterwards | The group's position | Your application |
|---|---|---|
| **Keep them for the group** (default) | Does not move | Still receives every message |
| **Mark them as read** | Moves past what you downloaded | Never receives those messages. Other groups still do |

With **Mark them as read**, the position moves only when you download the messages and your browser has all of them, so a
failed download loses nothing. Reading alone moves nothing: up to 25,000 messages, select **Download and mark as read**.

![50,000 messages downloaded and marked as read](images/testing/consume-mark.jpg)

The group's consumers must be stopped first, because Kafka lets only running consumers move their own position. If some are
running, the page says so and does nothing:

![Marking as read refused, because four consumers are running](images/testing/consume-refused.jpg)

*Mark them as read* needs `allow_publish: true`, because it changes what an application receives.

## Limits

| | Limit |
|---|---|
| Messages in one upload | 500,000 lines or 128 MB |
| Messages in one zip file | 500,000 messages, 2 GB or 10 minutes of reading |
| Messages read on the page | 25,000 messages, 64 MB or 30 seconds |
| At the same time | One bulk publish and one zip file for the whole installation |
| Zip files waiting for their download | 2 GB together. The oldest are deleted first, but never the newest |

- Topics that start with an underscore belong to Kafka and cannot be published to.
- Schemas that refer to other schemas are not supported yet. Such messages are shown as they are.
- To publish an Avro `decimal`, write it as text: `"amount": "12.34"`. It may have up to 38 digits.
- Avro `bytes` and `decimal` fields are shown as lists of numbers.
- When the Schema Registry does not answer, messages are shown undecoded, and it is asked again after 30 seconds.
- Protobuf 64-bit numbers are shown in quotes, as `"9000001"`, which is Protobuf's own rule for JSON.
