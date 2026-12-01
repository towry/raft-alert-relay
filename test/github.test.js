import assert from 'node:assert/strict';
import { createHmac, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createPublisherClient } from '../src/delivery.js';
import { createGitHubServers } from '../src/github-http.js';
import { loadPolicy, parsePolicy } from '../src/github-policy.js';
import { createGitHubDelivery } from '../src/github-relay.js';
import { createGitHubStore } from '../src/github-store.js';
import { runRelay } from '../src/main.js';
import { openDatabase } from '../src/store.js';

const repo = 'example/project';
const repository = { full_name: 'Example/Project', id: 37 };
const webhookSecret = 'example-webhook-secret-used-in-tests';
const readerToken = 'example-subscriber-token-used-in-tests';
const otherToken = 'a-different-subscriber-token-for-tests';
const policy = parsePolicy({
  webhooks: { [repo]: webhookSecret },
  clients: {
    reader: { token: readerToken, routes: { [repo]: ['#ci'] } },
    other: { token: otherToken, routes: { [repo]: ['#ci'] } },
  },
});

function openGitHubStore(path) {
  const db = openDatabase(path);
  return { ...createGitHubStore(db), close: () => db.close() };
}

async function httpFixture(t, store) {
  const servers = createGitHubServers({ policy, store });
  for (const server of Object.values(servers)) {
    await once(server.listen(0, '127.0.0.1'), 'listening');
    t.after(() => new Promise((resolve) => server.close(resolve)));
  }
  const base = (server) => `http://127.0.0.1:${server.address().port}`;

  return githubRequests(base(servers.webhook), base(servers.subscriptions));
}

function githubRequests(webhookBase, subscriptionBase) {
  return {
    manage(method, path = '/subscriptions', body, token = readerToken) {
      return fetch(subscriptionBase + path, {
        method,
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
    },
    hook(type, event, { deliveryId = randomUUID(), signed = true, original = event } = {}) {
      const signature = createHmac('sha256', webhookSecret).update(JSON.stringify(original)).digest('hex');
      return fetch(`${webhookBase}/webhooks/github/${repo}`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-GitHub-Event': type,
          'X-GitHub-Delivery': deliveryId,
          'X-Hub-Signature-256': signed ? `sha256=${signature}` : 'sha256=invalid',
        },
        body: JSON.stringify(event),
      });
    },
    webhookBase,
    subscriptionBase,
  };
}

function publisher(fetch) {
  return createPublisherClient({
    serverUrl: 'https://raft.example.test',
    credential: 'sk_agent_example_testing_only',
    fetch,
  });
}

function receipt(state = 'sent') {
  const result = { ok: true, state, messageId: 'abcd1234-0000-4000-8000-000000000000' };
  if (state === 'committed') Object.assign(result, { reconciliation: true, receiptComplete: false });
  return Response.json(result);
}

function completedRun(overrides = {}) {
  return {
    repository,
    action: 'completed',
    workflow_run: {
      id: 846,
      name: 'Build',
      head_branch: 'topic',
      conclusion: 'success',
      pull_requests: [{ number: 12, base: { repo: { id: repository.id } } }],
      ...overrides,
    },
  };
}

test('a local subscription API enforces credentials, routes and ownership', async (t) => {
  const store = openGitHubStore(':memory:');
  t.after(() => store.close());
  const { manage, webhookBase, subscriptionBase } = await httpFixture(t, store);
  const base = { repo: 'Example/Project', event: 'pull_request.merged', target: '#CI', branch: 'main' };

  assert.equal((await manage('POST', '/subscriptions', base, 'wrong')).status, 401);
  assert.equal((await manage('POST', '/subscriptions', { ...base, target: '#private:#3' })).status, 403);
  assert.equal((await manage('POST', '/subscriptions', { ...base, repo: 'another/project' })).status, 403);
  assert.equal((await manage('POST', '/subscriptions', { ...base, target: 'dm:@someone' })).status, 400);
  assert.equal((await manage('POST', '/subscriptions', { ...base, conclusion: 'success' })).status, 400);
  assert.equal((await manage('POST', '/subscriptions', { ...base, branch: 'x'.repeat(4096) })).status, 413);
  assert.equal((await fetch(`${webhookBase}/subscriptions`, {
    headers: { Authorization: `Bearer ${readerToken}` },
  })).status, 404);
  assert.equal((await fetch(`${subscriptionBase}/webhooks/github/${repo}`, {
    method: 'POST', headers: { Authorization: `Bearer ${readerToken}` },
  })).status, 404);

  const created = await manage('POST', '/subscriptions', base);
  assert.equal(created.status, 201);
  const subscription = await created.json();
  assert.deepEqual(subscription, { id: 1, repo, event: base.event, target: '#ci', branch: 'main' });
  const retry = await manage('POST', '/subscriptions', { ...base, repo, target: '#ci' });
  assert.equal(retry.status, 200);
  assert.deepEqual(await retry.json(), subscription);
  assert.deepEqual(await (await manage('GET')).json(), { subscriptions: [subscription] });
  assert.deepEqual(await (await manage('GET', '/subscriptions', undefined, otherToken)).json(), { subscriptions: [] });
  assert.equal((await manage('DELETE', '/subscriptions/1', undefined, otherToken)).status, 404);
  assert.equal((await manage('DELETE', '/subscriptions/1')).status, 204);
  assert.deepEqual(await (await manage('GET')).json(), { subscriptions: [] });
});

test('signed GitHub events reach channel, thread and task with filtering and deduplication', async (t) => {
  const store = openGitHubStore(':memory:');
  t.after(() => store.close());
  const { manage, hook } = await httpFixture(t, store);
  const requests = [];
  const deliver = createGitHubDelivery({
    store,
    policy,
    client: publisher(async (input, init) => {
      requests.push({ path: new URL(input).pathname, body: JSON.parse(init.body) });
      return receipt();
    }),
  });
  const prSubscription = { repo, event: 'pull_request.merged', target: '#ci', branch: 'main', pr: 12 };
  const ciSubscription = {
    repo, event: 'workflow_run.completed', target: '#ci:aabbccdd',
    branch: 'topic', pr: 12, workflow: 'Build', conclusion: 'success',
  };
  for (const subscription of [prSubscription, ciSubscription, { ...ciSubscription, target: '#ci:#7' }]) {
    assert.equal((await manage('POST', '/subscriptions', subscription)).status, 201);
  }
  assert.equal((await manage('POST', '/subscriptions', ciSubscription, otherToken)).status, 201);
  const merged = {
    action: 'closed', repository,
    pull_request: { number: 12, merged: true, base: { ref: 'main' }, title: 'Example @someone' },
  };
  assert.equal((await hook('ping', { repository })).status, 204);
  assert.equal((await hook('pull_request', merged, { signed: false })).status, 401);
  assert.equal((await hook('pull_request', { ...merged, action: 'opened' }, { original: merged })).status, 401);
  assert.equal((await hook('pull_request', { ...merged, repository: { full_name: 'other/repo' } })).status, 400);
  assert.equal((await hook('pull_request', { ...merged, pull_request: { ...merged.pull_request, merged: false } })).status, 204);
  for (const overrides of [
    { name: 'Deploy' }, { conclusion: 'failure' }, { head_branch: 'main' },
    { pull_requests: [{ number: 12, base: { repo: { id: 12 } } }] }, { pull_requests: [] },
  ]) {
    assert.equal((await hook('workflow_run', completedRun(overrides))).status, 202);
  }
  assert.equal(await deliver(), false);

  const deliveryId = randomUUID();
  assert.equal((await hook('pull_request', merged, { deliveryId })).status, 202);
  assert.equal((await hook('pull_request', merged, { deliveryId })).status, 202);
  assert.equal((await hook('workflow_run', completedRun())).status, 202);
  while (await deliver()) {}
  assert.equal((await hook('pull_request', merged, { deliveryId })).status, 202);
  assert.equal(await deliver(), false);
  assert.equal(requests.length, 3);
  assert.equal(new Set(requests.map(({ body }) => body.idempotencyKey)).size, 3);
  assert.deepEqual(requests.map(({ path, body }) => [path, body.target ?? `${body.channel}:#${body.task_number}`]), [
    ['/internal/agent-api/v2/send', '#ci'],
    ['/internal/agent-api/v2/send', '#ci:aabbccdd'],
    ['/internal/agent-api/tasks/reply', '#ci:#7'],
  ]);
  assert.match(requests[0].body.content, /https:\/\/github\.com\/example\/project\/pull\/12/);
  assert.doesNotMatch(requests[0].body.content, /@someone/);
  assert.match(requests[2].body.content, /Build · success · topic[\s\S]*\/actions\/runs\/846/);
});

test('delivery receipt and dispatch survive a restart and keep the same key on retry', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'github-relay-test-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const path = join(directory, 'relay.sqlite');
  const first = openGitHubStore(path);
  const event = { event: 'workflow_run.completed', prs: [], content: 'Production build completed' };
  const deliveryId = randomUUID();
  try {
    first.subscribe('reader', { repo, event: event.event, target: '#ci:#7' });
    assert.throws(() => first.receive(repo, deliveryId, event, () => { throw new Error('interrupted'); }), /interrupted/);
    first.receive(repo, deliveryId, event, policy.allows);
  } finally {
    first.close();
  }

  const store = openGitHubStore(path);
  t.after(() => store.close());
  const attempts = [];
  const deliver = createGitHubDelivery({
    store,
    policy,
    client: publisher(async (_input, init) => {
      attempts.push(JSON.parse(init.body));
      return attempts.length === 1 ? new Response(null, { status: 503 }) : receipt('committed');
    }),
  });
  assert.equal(store.subscriptions('reader').length, 1);
  await assert.rejects(deliver(0), /not committed/);
  assert.equal(await deliver(999), false);
  assert.equal(await deliver(1000), true);
  assert.deepEqual(attempts[1], attempts[0]);

  store.receive(repo, deliveryId, event, policy.allows);
  store.receive(repo, randomUUID(), event, () => false);
  assert.equal(await deliver(), false);

  store.receive(repo, randomUUID(), event, policy.allows);
  const afterRevocation = createGitHubDelivery({
    store,
    policy: { allows: () => false },
    client: publisher(() => assert.fail('Revoked routes must not contact Raft')),
  });
  assert.equal(await afterRevocation(), true);
  assert.equal(await deliver(), false);
});

test('the main relay runs Slack and GitHub together on one SQLite database', { timeout: 5000 }, async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'combined-relay-test-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const statePath = join(directory, 'relay.sqlite');
  const controller = new AbortController();
  const ready = Promise.withResolvers();
  const delivered = Promise.withResolvers();
  const requests = [];
  const errors = [];
  const config = {
    statePath,
    target: '#alerts',
    onCall: { name: 'on-call', id: 'abcd1234-0000-4000-8000-000000000000' },
    github: { policy, webhookPort: 0, subscriptionPort: 0 },
  };
  let stopped = false;
  const worker = runRelay({
    config,
    signal: controller.signal,
    provider: {
      async start(enqueue) {
        enqueue([{ eventId: 'slack:sample:0', key: 'fixture', observedAt: 1, status: 'firing', name: 'Fixture' }]);
      },
      async stop() {
        stopped = true;
      },
    },
    client: publisher(async (_input, init) => {
      requests.push(JSON.parse(init.body));
      if (requests.length === 2) delivered.resolve();
      return receipt();
    }),
    logger: {
      info(message) {
        const ports = /loopback ports (\d+) and (\d+)$/.exec(message);
        if (ports) ready.resolve(ports.slice(1).map((port) => `http://127.0.0.1:${port}`));
      },
      error: (error) => errors.push(error),
    },
  });

  try {
    const endpoints = await Promise.race([ready.promise, worker]);
    const { manage, hook } = githubRequests(...endpoints);
    const subscription = { repo, event: 'workflow_run.completed', target: '#ci:#7' };
    assert.equal((await manage('POST', '/subscriptions', subscription)).status, 201);
    assert.equal((await hook('workflow_run', completedRun())).status, 202);
    await Promise.race([delivered.promise, worker]);
  } finally {
    controller.abort();
    await worker;
  }

  assert.equal(stopped, true);
  assert.deepEqual(errors, []);
  assert.equal(requests[0].target, '#alerts');
  assert.equal(requests[1].channel, '#ci');
  assert.equal(requests[1].task_number, 7);

  const db = openDatabase(statePath);
  try {
    assert.equal(db.prepare('SELECT thread FROM incidents WHERE key = ?').get('fixture').thread, '#alerts:abcd1234');
    assert.equal(db.prepare('SELECT target FROM github_subscriptions').get().target, '#ci:#7');
    assert.equal(db.prepare('SELECT COUNT(*) AS remaining FROM github_pending').get().remaining, 0);
  } finally {
    db.close();
  }
});

test('first startup initializes a private default policy and preserves it on restart', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'relay-policy-test-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const path = join(directory, 'data', 'github-policy.json');

  assert.throws(() => loadPolicy(path), /must be readable and valid/);
  assert.equal(loadPolicy(path, { initialize: true }), undefined);
  const starter = await readFile(path, 'utf8');
  const initial = await stat(path);
  assert.equal(initial.mode & 0o777, 0o600);
  assert.deepEqual(JSON.parse(starter), { webhooks: {}, clients: {} });
  assert.equal(loadPolicy(path, { initialize: true }), undefined);
  assert.equal((await stat(path)).ino, initial.ino);

  const configured = JSON.stringify({
    webhooks: { [repo]: webhookSecret },
    clients: { reader: { token: readerToken, routes: { [repo]: ['#ci'] } } },
  });
  await writeFile(path, configured);
  assert.equal(loadPolicy(path, { initialize: true }).webhookSecret(repo), webhookSecret);
  assert.equal(await readFile(path, 'utf8'), configured);
});
