import { createHmac, timingSafeEqual } from 'node:crypto';
import { createServer } from 'node:http';
import { isRecord, normalizeRepo, parseSubscription, readGitHubEvent } from './github-events.js';

const deliveryPattern = /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/i;
const webhookPrefix = '/webhooks/github/';
const maxWebhookBytes = 25 * 1024 * 1024;
const maxSubscriptionBytes = 4 * 1024;

class RequestError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

async function readBody(request, limit) {
  if (!/^application\/json(?:\s*;|$)/i.test(request.headers['content-type'] ?? '')) {
    throw new RequestError(415, 'Expected application/json');
  }
  if (Number(request.headers['content-length']) > limit) throw new RequestError(413, 'Request body too large');
  const chunks = [];
  let size = 0;
  for await (const chunk of request.iterator({ destroyOnReturn: false })) {
    size += chunk.length;
    if (size > limit) throw new RequestError(413, 'Request body too large');
    chunks.push(chunk);
  }
  return Buffer.concat(chunks, size);
}

function parseJson(body) {
  try {
    const value = JSON.parse(body.toString('utf8'));
    if (isRecord(value)) return value;
  } catch {
    // Both endpoints require a JSON object.
  }
  throw new RequestError(400, 'Expected a JSON object');
}

function validSignature(body, secret, signature) {
  const digest = /^sha256=([a-f0-9]{64})$/i.exec(signature ?? '')?.[1];
  if (!digest) return false;
  const expected = createHmac('sha256', secret).update(body).digest();
  return timingSafeEqual(expected, Buffer.from(digest, 'hex'));
}

function respond(response, status, data) {
  if (data === undefined) {
    response.writeHead(status).end();
    return;
  }
  response.writeHead(status, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' })
    .end(JSON.stringify(data));
}

function serve(handler, logger) {
  return createServer({ requestTimeout: 10_000, headersTimeout: 10_000 }, async (request, response) => {
    try {
      await handler(request, response);
    } catch (error) {
      if (response.destroyed || response.writableEnded) return;
      if (!request.complete) response.setHeader('Connection', 'close');
      if (error instanceof RequestError) {
        respond(response, error.status, { error: error.message });
      } else {
        logger.error('GitHub relay could not process a request');
        respond(response, 503, { error: 'Request could not be processed' });
      }
    }
  });
}

export function createGitHubServers({ policy, store, logger = console }) {
  const webhook = serve(async (request, response) => {
    const repo = request.url.startsWith(webhookPrefix) && normalizeRepo(request.url.slice(webhookPrefix.length));
    const secret = policy.webhookSecret(repo);
    if (request.method !== 'POST' || !secret) return respond(response, 404);
    const raw = await readBody(request, maxWebhookBytes);
    if (!validSignature(raw, secret, request.headers['x-hub-signature-256'])) {
      return respond(response, 401, { error: 'Invalid webhook signature' });
    }

    const payload = parseJson(raw);
    const kind = request.headers['x-github-event'];
    if (kind === 'ping' && !payload.repository) return respond(response, 204);
    if (normalizeRepo(payload.repository?.full_name) !== repo) {
      return respond(response, 400, { error: 'Webhook repository does not match the URL' });
    }
    if (kind === 'ping') return respond(response, 204);
    const deliveryId = request.headers['x-github-delivery'];
    if (!deliveryPattern.test(deliveryId ?? '')) {
      return respond(response, 400, { error: 'Invalid GitHub delivery ID' });
    }

    const event = readGitHubEvent(kind, payload, repo);
    if (!event) return respond(response, 204);
    store.receive(repo, deliveryId.toLowerCase(), event, policy.allows);
    respond(response, 202);
  }, logger);

  const subscriptions = serve(async (request, response) => {
    const owner = policy.authenticate(request.headers.authorization);
    if (!owner) return respond(response, 401, { error: 'Subscription token required' });

    if (request.url === '/subscriptions' && request.method === 'GET') {
      return respond(response, 200, { subscriptions: store.subscriptions(owner) });
    }
    if (request.url === '/subscriptions' && request.method === 'POST') {
      const input = parseSubscription(parseJson(await readBody(request, maxSubscriptionBytes)));
      if (!input) return respond(response, 400, { error: 'Invalid subscription' });
      if (!policy.allows(owner, input.repo, input.target)) {
        return respond(response, 403, { error: 'Repository and destination are not permitted' });
      }
      const { created, subscription } = store.subscribe(owner, input);
      return respond(response, created ? 201 : 200, subscription);
    }
    const id = /^\/subscriptions\/([1-9][0-9]*)$/.exec(request.url)?.[1];
    if (request.method === 'DELETE' && Number.isSafeInteger(Number(id)) && store.cancel(owner, Number(id))) {
      return respond(response, 204);
    }
    respond(response, 404);
  }, logger);

  return { webhook, subscriptions };
}
