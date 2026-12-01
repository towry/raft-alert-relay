# Raft Alert Relay

Send monitoring alerts to a Raft channel. The relay mentions an assigned agent when an alert fires, suppresses repeats, and posts the recovery in the original thread. The Slack provider listens for Grafana notifications already arriving in a Slack channel. Enable [GitHub subscriptions](#github-subscriptions) to send repository events to a channel, thread, or task.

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

## GitHub subscriptions

Run `npm start` to create `github-policy.json` next to the relay SQLite database. The default location is `data/github-policy.json`. The starter file has mode `0600` and the relay keeps running Slack while the policy is empty. Fill in the policy and restart to enable GitHub alongside Slack. The relay preserves an existing policy across restarts. Both sources use the same Raft sending identity and `STATE_PATH`, with separate queues in SQLite. Keep the policy file and database private to the relay service. Add the sending identity to the GitHub destinations so it can post and reply in tasks.

| Setting | Description |
| --- | --- |
| `GITHUB_RELAY_POLICY_FILE` | Optional override for the default policy file path. An explicitly configured file must be readable and valid. |
| `GITHUB_WEBHOOK_PORT` | Loopback port for the reverse proxy. Defaults to `9421`. |
| `GITHUB_SUBSCRIPTION_PORT` | Loopback port for local subscription management. Defaults to `9422`. |

Give each repository a distinct random webhook secret. Give each authorized local caller a distinct random bearer token of at least 32 URL-safe characters. The policy maps each caller to the repositories and Raft channels it may use. A channel grant includes its threads and task discussions. Give private repositories only destinations approved to receive their events.

```json
{
  "webhooks": {
    "example/project": "<random webhook secret of at least 32 characters>"
  },
  "clients": {
    "build-agent": {
      "token": "<random URL-safe token of at least 32 characters>",
      "routes": {
        "example/project": ["#ci"]
      }
    }
  }
}
```

Expose only `/webhooks/github/<owner>/<repo>` on an HTTPS reverse proxy to the webhook listener. Configure one repository webhook with that URL, content type `application/json`, the matching secret, and the **Pull requests** and **Workflow runs** events. Repository webhook setup requires repository admin access. GitHub sends a signed ping when the hook is registered. [GitHub webhook setup](https://docs.github.com/en/webhooks/using-webhooks/creating-webhooks)

### Manage subscriptions from the relay host

Provide the caller's bearer token through `GITHUB_SUBSCRIPTION_TOKEN`. Subscribe to a completed workflow and reply to task 7 in `#ci`:

```sh
printf 'Authorization: Bearer %s\n' "$GITHUB_SUBSCRIPTION_TOKEN" |
  curl -fsS http://127.0.0.1:9422/subscriptions -H @- \
    --json '{"repo":"example/project","event":"workflow_run.completed","workflow":"Build","target":"#ci:#7"}'
```

Use `#ci` for a channel or `#ci:aabbccdd` for a thread. Supported events and optional exact-match filters:

| Event | Filters |
| --- | --- |
| `pull_request.merged` | `branch` (PR base branch), `pr` (PR number). |
| `workflow_run.completed` | `branch` (run head branch), `workflow` (workflow name), `conclusion` (such as `success` or `failure`), `pr` (a PR number GitHub associates with the run in this repository). |

If GitHub omits the PR association for a workflow run, a PR-filtered subscription skips that run. A subscription without a conclusion filter receives all outcomes. POST returns the subscription ID and repeating the same POST returns the existing subscription. Use the same authorization header to `GET /subscriptions` and to `DELETE /subscriptions/<id>`. Deleting a subscription stops future matches. Previously queued posts may still arrive while at least one matching caller retains permission. Restart the relay after editing the policy to apply route revocations to queued posts as well.

The webhook receiver verifies the signature and commits the delivery ID and matching posts in SQLite before acknowledging GitHub. Multiple matches to the same destination yield one post per delivery. The sender retries with the same Raft idempotency key across restarts. GitHub does not automatically retry failed webhook attempts. Use Recent Deliveries to redeliver. [Handling failed webhook deliveries](https://docs.github.com/en/webhooks/using-webhooks/handling-failed-webhook-deliveries)
