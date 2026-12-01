import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { isRecord, normalizeChannel, normalizeRepo, parseTarget } from './github-events.js';

const tokenPattern = /^[a-zA-Z0-9_-]{32,128}$/;

function requireConfig(condition) {
  if (!condition) throw new Error('Invalid GitHub relay policy');
}

function digest(token) {
  return createHash('sha256').update(token).digest('hex');
}

export function parsePolicy(config) {
  requireConfig(isRecord(config) && isRecord(config.webhooks) && isRecord(config.clients));
  const webhooks = new Map();
  const secrets = new Set();
  for (const [repo, secret] of Object.entries(config.webhooks)) {
    const name = normalizeRepo(repo);
    requireConfig(name && !webhooks.has(name) && typeof secret === 'string' && secret.length >= 32 && !secrets.has(secret));
    webhooks.set(name, secret);
    secrets.add(secret);
  }
  requireConfig(webhooks.size > 0);

  const tokens = new Map();
  const clientRoutes = new Map();
  for (const [client, entry] of Object.entries(config.clients)) {
    requireConfig(/^[a-zA-Z0-9_-]{1,80}$/.test(client) && isRecord(entry) && isRecord(entry.routes) &&
      typeof entry.token === 'string' && entry.token.trim() === entry.token &&
      tokenPattern.test(entry.token) && !secrets.has(entry.token));
    const tokenHash = digest(entry.token);
    requireConfig(!tokens.has(tokenHash));
    const routes = new Map();
    for (const [repo, channels] of Object.entries(entry.routes)) {
      const name = normalizeRepo(repo);
      requireConfig(webhooks.has(name) && !routes.has(name) && Array.isArray(channels) && channels.length > 0);
      const targets = channels.map(normalizeChannel);
      requireConfig(targets.every(Boolean));
      routes.set(name, new Set(targets));
    }
    requireConfig(routes.size > 0);
    clientRoutes.set(client, routes);
    tokens.set(tokenHash, client);
  }
  requireConfig(tokens.size > 0);

  return {
    webhookSecret: (repo) => webhooks.get(repo),
    authenticate(authorization) {
      const token = typeof authorization === 'string' && /^Bearer ([a-zA-Z0-9_-]{32,128})$/i.exec(authorization)?.[1];
      return token ? tokens.get(digest(token)) : undefined;
    },
    allows(client, repo, target) {
      return clientRoutes.get(client)?.get(repo)?.has(parseTarget(target)?.channel) === true;
    },
  };
}

export function loadPolicy(path, { optional = false } = {}) {
  try {
    return parsePolicy(JSON.parse(readFileSync(path, 'utf8')));
  } catch (error) {
    if (optional && error.code === 'ENOENT') return undefined;
    throw new Error('GitHub policy file must be readable and valid');
  }
}
