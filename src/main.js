import { once } from 'node:events';
import { dirname, join } from 'node:path';
import { createPublisherClient, runDeliveryLoop } from './delivery.js';
import { createGitHubServers } from './github-http.js';
import { loadPolicy } from './github-policy.js';
import { createGitHubDelivery } from './github-relay.js';
import { createGitHubStore } from './github-store.js';
import { createSlackProvider } from './providers/slack.js';
import { createRelay, raftSender } from './relay.js';
import { createAlertStore, openDatabase } from './store.js';

function required(name, pattern) {
  const value = process.env[name]?.trim();
  if (!value || (pattern && !pattern.test(value))) throw new Error(`Set a valid ${name}`);
  return value;
}

function raftConfig() {
  let serverUrl;
  try {
    const url = new URL(required('RAFT_SERVER_URL'));
    if (url.protocol !== 'https:' || url.username || url.password || url.search || url.hash ||
        url.pathname !== '/') throw new Error();
    serverUrl = url.origin;
  } catch {
    throw new Error('Set RAFT_SERVER_URL to an HTTPS origin');
  }
  return { serverUrl, credential: required('RAFT_AGENT_CREDENTIAL', /^sk_agent_/) };
}

function slackProvider(logger, sdkLogger) {
  return createSlackProvider({
    appToken: required('SLACK_APP_TOKEN', /^xapp-/),
    channelId: required('SLACK_CHANNEL_ID', /^[CG][A-Z0-9]+$/),
    botId: required('SLACK_GRAFANA_BOT_ID', /^B[A-Z0-9]+$/),
    alertName: process.env.SLACK_ALERT_NAME?.trim(),
  }, logger, sdkLogger);
}

function port(name, fallback) {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isInteger(value) || value < 1 || value > 65535) throw new Error(`Set a valid ${name}`);
  return value;
}

function githubSettings(statePath) {
  const override = process.env.GITHUB_RELAY_POLICY_FILE?.trim();
  const policy = loadPolicy(override || join(dirname(statePath), 'github-policy.json'), { initialize: !override });
  if (!policy) return undefined;
  const webhookPort = port('GITHUB_WEBHOOK_PORT', 9421);
  const subscriptionPort = port('GITHUB_SUBSCRIPTION_PORT', 9422);
  if (webhookPort === subscriptionPort) throw new Error('Use separate webhook and subscription ports');
  return { policy, webhookPort, subscriptionPort };
}

function settings() {
  const provider = process.env.ALERT_PROVIDER?.trim() || 'slack';
  const providers = new Map([['slack', slackProvider]]);
  if (!providers.has(provider)) throw new Error('ALERT_PROVIDER must be slack');
  const statePath = process.env.STATE_PATH?.trim() || 'data/relay.sqlite';
  return {
    ...raftConfig(),
    provider: providers.get(provider),
    target: required('RAFT_CHANNEL', /^#[a-zA-Z0-9][a-zA-Z0-9_-]*$/),
    onCall: {
      id: required('RAFT_ON_CALL_ID', /^[a-f0-9]{8}-[a-f0-9]{4}-[1-8][a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/i),
      name: required('RAFT_ON_CALL_HANDLE', /^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/),
    },
    statePath,
    github: githubSettings(statePath),
  };
}

export async function runRelay({ config, provider, client, signal, logger = console }) {
  const db = openDatabase(config.statePath);
  let servers;
  try {
    const alerts = createAlertStore(db);
    const deliverAlert = createRelay({ ...config, store: alerts, send: raftSender(client, logger) });
    await provider.start((events) => alerts.enqueue(events));

    let deliverGitHub;
    if (config.github) {
      const { policy, webhookPort, subscriptionPort } = config.github;
      const store = createGitHubStore(db);
      servers = createGitHubServers({ store, policy, logger });
      await once(servers.webhook.listen(webhookPort, '127.0.0.1'), 'listening');
      await once(servers.subscriptions.listen(subscriptionPort, '127.0.0.1'), 'listening');
      deliverGitHub = createGitHubDelivery({ store, client, policy, logger });
      const webhook = servers.webhook.address().port;
      const subscriptions = servers.subscriptions.address().port;
      logger.info(`GitHub relay listening on loopback ports ${webhook} and ${subscriptions}`);
    }

    logger.info('Relay started');
    const deliveries = [
      runDeliveryLoop(deliverAlert, signal, () => {
        logger.error('Alert delivery failed. The queued alert will be retried.');
      }),
    ];
    if (deliverGitHub) {
      deliveries.push(runDeliveryLoop(deliverGitHub, signal, () => {
        logger.error('GitHub event could not be delivered to Raft. The queued request will be retried.');
      }));
    }
    await Promise.all(deliveries);
  } finally {
    try {
      if (servers) {
        await Promise.all(Object.values(servers).map((server) => new Promise((resolve) => server.close(resolve))));
      }
      await provider.stop();
    } finally {
      db.close();
    }
  }
}

async function run() {
  let config;
  let provider;
  // The Slack SDK can log raw envelopes and connection details. Keep only our own fixed messages.
  const slackLogger = {
    getLevel: () => 'info',
    setLevel() {},
    setName() {},
    debug() {},
    info() {},
    warn() {},
    error() {},
  };
  try {
    config = settings();
    provider = config.provider(console, slackLogger);
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
    return;
  }

  const client = createPublisherClient(config);
  process.umask(0o077);
  const controller = new AbortController();
  process.once('SIGINT', () => controller.abort());
  process.once('SIGTERM', () => controller.abort());

  await runRelay({ config, provider, client, signal: controller.signal });
}

if (import.meta.main) {
  run().catch(() => {
    console.error('Relay could not start or shut down cleanly');
    process.exitCode = 1;
  });
}
