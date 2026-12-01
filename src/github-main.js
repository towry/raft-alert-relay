import { once } from 'node:events';
import { raftConfig, required } from './config.js';
import { createPublisherClient, runDeliveryLoop } from './delivery.js';
import { createGitHubServers } from './github-http.js';
import { loadPolicy } from './github-policy.js';
import { createGitHubDelivery } from './github-relay.js';
import { openGitHubStore } from './github-store.js';

function port(name, fallback) {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isInteger(value) || value < 1 || value > 65535) throw new Error(`Set a valid ${name}`);
  return value;
}

async function run() {
  let config;
  try {
    const webhookPort = port('GITHUB_WEBHOOK_PORT', 9421);
    const subscriptionPort = port('GITHUB_SUBSCRIPTION_PORT', 9422);
    if (webhookPort === subscriptionPort) throw new Error('Use separate webhook and subscription ports');
    config = {
      ...raftConfig(),
      policy: loadPolicy(required('GITHUB_RELAY_POLICY_FILE')),
      statePath: process.env.GITHUB_STATE_PATH?.trim() || 'data/github-relay.sqlite',
      webhookPort,
      subscriptionPort,
    };
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
    return;
  }

  process.umask(0o077);
  const client = createPublisherClient(config);
  const store = openGitHubStore(config.statePath);
  const { webhook, subscriptions } = createGitHubServers({ store, policy: config.policy });
  const deliverNext = createGitHubDelivery({ store, client, policy: config.policy });
  const controller = new AbortController();
  const { signal } = controller;
  process.once('SIGINT', () => controller.abort());
  process.once('SIGTERM', () => controller.abort());

  try {
    await once(webhook.listen(config.webhookPort, '127.0.0.1'), 'listening');
    await once(subscriptions.listen(config.subscriptionPort, '127.0.0.1'), 'listening');
    console.info('GitHub relay started');
    await runDeliveryLoop(deliverNext, signal, () => {
      console.error('GitHub event could not be delivered to Raft. The queued request will be retried.');
    });
  } catch (error) {
    if (!signal.aborted || error.name !== 'AbortError') throw error;
  } finally {
    await Promise.all([webhook, subscriptions].map((server) => new Promise((resolve) => server.close(resolve))));
    store.close();
  }
}

run().catch(() => {
  console.error('GitHub relay could not start or shut down cleanly');
  process.exitCode = 1;
});
