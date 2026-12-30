# User guide

The server checks each cluster every 10 seconds. Pick the cluster in the sidebar. `⌘K` / `Ctrl+K` jumps to the
search box, which finds topics and consumer groups. The header can pause the screen and switch
between light and dark. Without a choice of your own, Kafka MAT follows your system.

| Screen | What it shows |
|---|---|
| Overview | Whether anything is falling behind, key numbers, live flow, alerts, charts and lag per partition |
| Topics | Partitions, traffic, how many messages were published over time, and the latest messages |
| Consumer groups | Lag per partition, the consumers, and how many messages they read over time |
| Dashboards | Your own sets of widgets |
| Alerts | Rules and their history |
| Schemas | Schema registry subjects, versions and field changes |
| Utility | **Publisher** sends messages, **Consumer** saves messages to a file |
| Clusters | Brokers of each cluster, and how to connect another |
| Settings | What the server is running with (read only) |

## Dashboards

Choose **New dashboard** in the sidebar, then **Edit**. Add widgets for any topic or group:

| Widget | Shows |
|---|---|
| Produced and read | Whether the group keeps pace with its topic |
| Lag chart, Lag per partition, Single number | Messages waiting: over time, by partition, now |
| Traffic chart | Messages a second on a topic |
| Messages published, Messages read | How many messages in each stretch of time, and in total |

In edit mode, drag widgets to reorder them and set them to half or full width. In `flexi` mode
dashboards are saved on the server, in `realtime` mode in your browser.

## Alerts

Alerts need `flexi` mode. Choose **New alert**, then set:

- what to watch, on which topic or group, and the limit;
- how long the value must stay past the limit;
- the severity, and whether it is checked all the time or in set hours;
- who to tell: email addresses, a Webex Room ID, or both;
- whether to send again while it lasts, and whether to report when it clears.

Under **Message** you can change the subject and body and send a test. For Webex, add the bot to the room first.
Email and Webex need the settings in [Configuration](configuration-cheat-sheet.md#email).

To hear about slow processing, watch **consumer lag**. A low read rate also occurs when there is nothing to read.

## Utility

**[Publish and consume messages](publish-and-consume.md) shows every step with pictures.** In short:

- **Publisher** sends one message, several, or a file with one message on each line, as plain text, JSON, Avro, Protobuf
  or JSON Schema. It shows when Kafka has stored them and when each consumer group has read them. It is off until
  [`allow_publish`](configuration-cheat-sheet.md#allowing-people-to-publish) is on for the cluster.
- **Consumer** saves up to 500,000 messages as JSON Lines, JSON or CSV. More than 25,000 come as a zip file with 25,000 in
  each file. The messages stay available to the group, unless you choose to mark them as read.

The limit is shared between partitions, so *Latest messages* takes the newest of each. Content that is not text is saved
as base64, and marked with `keyEncoding` or `valueEncoding`.

The demo cluster accepts messages too, and remembers the last 100 until it restarts.

## What real clusters do not report yet

Bytes in and out, log size, and produce and fetch request rates are not available over the Kafka protocol. The
demo cluster simulates them. Real clusters show a dash.
