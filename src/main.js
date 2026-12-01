import { raftConfig, required } from './config.js';
import { createPublisherClient, runDeliveryLoop } from './delivery.js';
import { createSlackProvider } from './providers/slack.js';
import { createRelay, raftSender } from './relay.js';
import { openStore } from './store.js';

function slackProvider(logger, sdkLogger) {
  return createSlackProvider({
    appToken: required('SLACK_APP_TOKEN', /^xapp-/),
    channelId: required('SLACK_CHANNEL_ID', /^[CG][A-Z0-9]+$/),
    botId: required('SLACK_GRAFANA_BOT_ID', /^B[A-Z0-9]+$/),
    alertName: process.env.SLACK_ALERT_NAME?.trim(),
  }, logger, sdkLogger);
}

function settings() {
  const provider = process.env.ALERT_PROVIDER?.trim() || 'slack';
  const providers = new Map([['slack', slackProvider]]);
  if (!providers.has(provider)) throw new Error('ALERT_PROVIDER must be slack');
  return {
    ...raftConfig(),
    provider: providers.get(provider),
    target: required('RAFT_CHANNEL', /^#[a-zA-Z0-9][a-zA-Z0-9_-]*$/),
    onCall: {
      id: required('RAFT_ON_CALL_ID', /^[a-f0-9]{8}-[a-f0-9]{4}-[1-8][a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/i),
      name: required('RAFT_ON_CALL_HANDLE', /^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/),
    },
    statePath: process.env.STATE_PATH?.trim() || 'data/relay.sqlite',
  };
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
  const store = openStore(config.statePath);
  const deliverNext = createRelay({ ...config, store, send: raftSender(client, console) });
  const controller = new AbortController();
  const { signal } = controller;
  process.once('SIGINT', () => controller.abort());
  process.once('SIGTERM', () => controller.abort());

  try {
    await provider.start((alerts) => store.enqueue(alerts));
    console.info('Relay started');
    await runDeliveryLoop(deliverNext, signal, () => {
      console.error('Alert delivery failed. The queued alert will be retried.');
    });
  } catch (error) {
    if (!signal.aborted || error.name !== 'AbortError') throw error;
  } finally {
    try {
      await provider.stop();
    } finally {
      store.close();
    }
  }
}

run().catch(() => {
  console.error('Relay could not start or shut down cleanly');
  process.exitCode = 1;
});
