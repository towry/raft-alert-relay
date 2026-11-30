import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createRaftClient } from '@botiverse/raft-sdk';
import { createSlackProvider, readSlackAlerts } from '../src/providers/slack.js';
import { createRelay, raftSender } from '../src/relay.js';
import { openStore } from '../src/store.js';

const channelId = 'CEXAMPLE';
const botId = 'BEXAMPLE';
const onCall = { id: 'aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee', name: 'on-call' };
const target = '#test-alerts';
const root = 'abcd1234-0000-0000-0000-000000000000';
const config = { channelId, botId, alertName: 'Example alert' };
const block = (instance) => [
  'Value: A=1',
  'Labels:',
  ' - alertname = Example alert',
  ` - instance = ${instance}`,
  ' - severity = warning',
  'Annotations:',
  ' - summary = Example condition',
].join('\n');

function envelope(message, time = 1) {
  return {
    event_id: `EvEXAMPLE${time}`,
    team_id: 'TEXAMPLE',
    event: {
      type: 'message',
      subtype: 'bot_message',
      channel: channelId,
      bot_id: botId,
      ts: `1800000000.${String(time).padStart(6, '0')}`,
      attachments: [{ title: '[FIRING:1] Example', text: message }],
    },
  };
}

test('parses individual alerts in a mixed Slack notification', () => {
  const body = envelope(`**Firing**\n${block('a')}\n\n**Resolved**\n${block('b')}`);
  const [firing, resolved] = readSlackAlerts(body, body.event, config);
  assert.equal(firing.status, 'firing');
  assert.equal(resolved.status, 'resolved');
  assert.notEqual(firing.key, resolved.key);
  const next = envelope(`**Resolved**\n${block('a')}`, 2);
  assert.equal(readSlackAlerts(next, next.event, config)[0].key, firing.key);
  assert.deepEqual(readSlackAlerts(body, { ...body.event, bot_id: 'BOTHER' }, config), []);
  assert.deepEqual(readSlackAlerts(body, { ...body.event, channel: 'COTHER' }, config), []);
  assert.deepEqual(readSlackAlerts(body, body.event, { ...config, alertName: 'Other' }), []);
});

test('keeps the check, value and troubleshooting details for same-name alerts', async (t) => {
  const store = openStore(':memory:');
  t.after(() => store.close());
  const posts = [];
  const deliver = createRelay({
    store, target, onCall,
    async send(request) { posts.push(request); return root; },
  });
  const checks = ['cache_health', 'scheduler_health'];
  const instances = checks.map((check) => block(check)
    .replace('Value: A=1', 'Value: A=1, B=1')
    .replace(' - instance = ', ' - check = ')
    .concat('\n - description = Run the recovery audit.'));
  const body = envelope(['**Firing**', ...instances].join('\n\n'));
  store.enqueue(readSlackAlerts(body, body.event, config));
  while (await deliver()) {}

  assert.deepEqual(posts.map(({ content }) => content), checks.map((check) => [
    '@on-call · Firing · Example alert',
    `warning · check=${check}`,
    'Value: A=1, B=1',
    'Example condition',
    'Run the recovery audit.',
  ].join('\n')));
});

test('Slack ACK follows enqueue, and a storage failure leaves the event unacknowledged', async () => {
  const client = new EventEmitter();
  client.start = async () => {};
  let fail = false;
  const steps = [];
  const provider = createSlackProvider(config, { error: () => steps.push('error') }, {}, client);
  await provider.start(() => {
    if (fail) throw new Error('disk failure');
    steps.push('enqueue');
  });
  const [listen] = client.listeners('slack_event');
  const request = {
    type: 'events_api',
    body: envelope(`**Firing**\n${block('a')}`),
    ack: async () => steps.push('ack'),
  };
  await listen(request);
  fail = true;
  await listen(request);
  assert.deepEqual(steps, ['enqueue', 'ack', 'error']);
});

test('deduplicates repeats and stale events and uses a new thread after recovery', async () => {
  const store = openStore(':memory:');
  try {
    const posts = [];
    const deliver = createRelay({
      store, target, onCall,
      async send(request) { posts.push(request); return root; },
    });
    const add = (status, time) => {
      const body = envelope(`**${status}**\n${block('a')}`, time);
      store.enqueue(readSlackAlerts(body, body.event, config));
    };
    add('Resolved', 1);
    add('Firing', 2);
    add('Firing', 3);
    add('Resolved', 4);
    add('Firing', 3);
    add('Firing', 5);
    while (await deliver()) {}
    assert.deepEqual(posts.map(({ target }) => target), [
      '#test-alerts', '#test-alerts:abcd1234', '#test-alerts',
    ]);
    assert.deepEqual(posts[0].mentions, [{ type: 'agent', ...onCall }]);
    assert.equal(posts[1].mentions, undefined);
    assert.notEqual(posts[0].idempotencyKey, posts[2].idempotencyKey);
  } finally {
    store.close();
  }
});

test('persists a failed request and retries with the same key, target and content', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'alert-relay-test-'));
  t.after(() => rmSync(dir, { recursive: true }));
  const path = join(dir, 'relay.sqlite');
  const posts = [];
  let store = openStore(path);
  const body = envelope(`**Firing**\n${block('a')} @everyone`);
  try {
    store.enqueue(readSlackAlerts(body, body.event, config));
    const deliver = createRelay({
      store, target, onCall,
      async send(request) { posts.push(request); throw new Error('delivery unknown'); },
    });
    await assert.rejects(deliver(10), /delivery unknown/);
    assert.doesNotMatch(posts[0].content, /@everyone/);
  } finally {
    store.close();
  }
  store = openStore(path);
  try {
    const deliver = createRelay({
      store, target: '#other', onCall: { ...onCall, name: 'other' },
      async send(request) { posts.push(request); return root; },
    });
    assert.equal(await deliver(1_009), false);
    assert.equal(await deliver(1_010), true);
    assert.deepEqual(posts[1], posts[0]);
    assert.equal(await deliver(), false);
  } finally {
    store.close();
  }
});

test('Raft SDK sends the typed mention and respects the returned delivery state', async () => {
  const requests = [];
  let state = 'sent';
  const client = createRaftClient({
    serverUrl: 'https://raft.example.test',
    credential: 'sk_agent_example_testing_only',
    async fetch(url, init) {
      requests.push({ url: String(url), body: JSON.parse(init.body) });
      return Response.json({
        ok: true,
        state,
        messageId: root,
      });
    },
  });
  const request = {
    target, content: '@on-call synthetic alert', idempotencyKey: 'event-id',
    mentions: [{ type: 'agent', ...onCall }],
  };
  const send = raftSender(client, console);
  assert.equal(await send(request), root);
  assert.match(requests[0].url, /\/internal\/agent-api\/v2\/send$/);
  assert.deepEqual(requests[0].body, request);
  state = 'held';
  await assert.rejects(send(request), /not committed/);
});

test('a failed incident does not block unrelated incidents or let its own recovery overtake it', async () => {
  const store = openStore(':memory:');
  try {
    const sent = [];
    const deliver = createRelay({
      store, target, onCall,
      async send(request) {
        sent.push(request);
        if (sent.length === 1) throw new Error('blocked');
        return root;
      },
    });
    for (const [status, instance, time] of [['Firing', 'a', 1], ['Resolved', 'a', 2], ['Firing', 'b', 3]]) {
      const body = envelope(`**${status}**\n${block(instance)}`, time);
      store.enqueue(readSlackAlerts(body, body.event, config));
    }
    await assert.rejects(deliver(0), /blocked/);
    assert.equal(await deliver(500), true);
    assert.equal(await deliver(500), false);
    assert.equal(await deliver(1_000), true);
    assert.equal(await deliver(1_000), true);
    assert.deepEqual(sent[0], sent[2]);
    assert.equal(sent[3].target, '#test-alerts:abcd1234');
  } finally {
    store.close();
  }
});
