# User guide

The server checks each cluster every 10 seconds. Pick the cluster in the sidebar. `⌘K` / `Ctrl+K` jumps to the
search box, which finds topics and consumer groups. The header can pause the screen and switch light or dark.

| Screen | What it shows |
|---|---|
| Overview | Whether anything is falling behind, key numbers, live flow, alerts, charts and lag per partition |
| Topics | Partitions, traffic and the latest messages |
| Consumer groups | Lag per partition and the consumers |
| Dashboards | Your own sets of widgets |
| Alerts | Rules and their history |
| Schemas | Schema registry subjects, versions and field changes |
| Clusters | Brokers of each cluster, and how to connect another |
| Settings | What the server is running with (read only) |

## Dashboards

Choose **New dashboard** in the sidebar, then **Edit**. Add a lag chart, traffic chart, lag per partition or a
single number. In edit mode, drag widgets to reorder them and set them to half or full width. In `flexi` mode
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

## What real clusters do not report yet

Bytes in and out, log size, and produce and fetch request rates are not available over the Kafka protocol. The
demo cluster simulates them. Real clusters show a dash.
