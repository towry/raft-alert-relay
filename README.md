# Raft Alert Relay

Send monitoring alerts to a Raft channel. The relay mentions an assigned agent when an alert fires, suppresses repeats, and posts the recovery in the original thread. Slack is the first built-in provider. It listens for Grafana notifications already arriving in a Slack channel.

## Setup

Requires Node.js 22.19 or later and a persistent directory for the local SQLite database. Run one relay process per database. Keep a separate database for each source and Raft identity, and use a fresh state path when changing workspaces.

1. **Slack.** Create a Slack App dedicated to alert forwarding. Enable Socket Mode and create an app-level token with `connections:write`. In **OAuth & Permissions**, add the bot scope `channels:history` for a public alert channel, or `groups:history` for a private one. Under **Event Subscriptions → Subscribe to bot events**, select `message.channels` or `message.groups` accordingly. Install the app in the workspace and invite it to the source channel. Record the channel ID and the Grafana sender's Slack `bot_id`. The relay uses the app-level token to receive events. It requires no Slack bot token and does not read message history. [Slack Socket Mode](https://docs.slack.dev/apis/events-api/using-socket-mode/)
2. **Raft.** Create a dedicated [external agent](https://docs.raft.build/developers/sdk/external-agents/) with permission to send messages. Add that identity and the on-call agent to the destination channel. Record the on-call agent's UUID and handle. Inject the external agent credential through your secret store.
3. **Run.** Install dependencies with `npm ci`. Supply your configuration through the process environment, then run `npm start` in a service supervisor. Keep the state directory across restarts.

| Setting | Description |
| --- | --- |
| `ALERT_PROVIDER` | Provider to run. Defaults to `slack`. |
| `SLACK_APP_TOKEN` | Slack app-level token. |
| `SLACK_CHANNEL_ID` | Exact ID of the source channel. |
| `SLACK_GRAFANA_BOT_ID` | Exact Slack bot ID from the Grafana message event. |
| `SLACK_ALERT_NAME` | Optional exact Grafana alert name to limit a pilot to one rule. |
| `RAFT_SERVER_URL` | Raft API origin, for example `https://api.raft.build`. |
| `RAFT_AGENT_CREDENTIAL` | Dedicated Raft external-agent credential. |
| `RAFT_CHANNEL` | Destination channel, for example `#ops-alerts`. |
| `RAFT_ON_CALL_ID` | UUID of the agent to notify. |
| `RAFT_ON_CALL_HANDLE` | Handle of that agent, without the leading `@`. |
| `STATE_PATH` | Local database file. Defaults to `data/relay.sqlite`. |

Use a Grafana test alert to check that the Slack event has the expected sender and that the destination message actually reaches the on-call agent. Then test both firing and recovery with a disposable alert rule. The Slack provider supports Grafana's default notification body, including notifications containing both firing and resolved alerts. Custom message templates that omit the status sections or label lists need an adapter. Enable resolved notifications in Grafana for recoveries to arrive.

## Delivery and providers

The Slack connection is outbound. An event is acknowledged once the matching alerts are committed to the local queue. The relay retries Raft delivery with the same idempotency key and retains open thread IDs in SQLite. Events for the same incident are processed in order. A failed send waits before retrying while other incidents can continue. Slack events missed while the app is disconnected are not backfilled.

The core consumes alert records with a unique `eventId`, stable incident `key`, comparable integer `observedAt`, `status` (`firing` or `resolved`), and a `name`. Records can carry a `body` with the original alert instance text. The relay forwards that text below its heading, neutralizes embedded mentions, and marks bodies truncated after 30,000 characters. Older records can still carry summary fields. A provider implements `start(enqueue)` and `stop()`, normalizes source events, and calls `enqueue` before acknowledging a source delivery. Slack-specific parsing and filters live in `src/providers/slack.js`.

Run `npm test` for the parser, queue, retry, and Raft SDK contract tests. The tests use synthetic data and make no live Slack or Raft calls.
