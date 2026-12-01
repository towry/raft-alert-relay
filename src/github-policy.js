import { createHash } from 'node:crypto';
import { linkSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { isRecord, normalizeChannel, normalizeRepo, parseTarget } from './github-events.js';

const tokenPattern = /^[a-zA-Z0-9_-]{32,128}$/;
const starterPolicy = { webhooks: {}, clients: {} };

function requireConfig(condition) {
  if (!condition) throw new Error('Invalid GitHub relay policy');
}

function digest(token) {
  return createHash('sha256').update(token).digest('hex');
}

export function parsePolicy(config) {
  requireConfig(isRecord(config) && isRecord(config.webhooks) && isRecord(config.clients));
  if (Object.keys(config.webhooks).length === 0 && Object.keys(config.clients).length === 0) return undefined;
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

function readPolicyFile(path, initialize) {
  try {
    return readFileSync(path, 'utf8');
  } catch (error) {
    if (!initialize || error.code !== 'ENOENT') throw error;
  }

  const parent = dirname(path);
  mkdirSync(parent, { recursive: true, mode: 0o700 });
  const temporary = mkdtempSync(join(parent, '.github-policy-'));
  try {
    const draft = join(temporary, 'policy.json');
    writeFileSync(draft, `${JSON.stringify(starterPolicy, null, 2)}\n`, { mode: 0o600 });
    // Publish a complete file without replacing one another writer created.
    try {
      linkSync(draft, path);
    } catch (error) {
      if (error.code !== 'EEXIST') throw error;
    }
  } finally {
    rmSync(temporary, { recursive: true });
  }
  return readFileSync(path, 'utf8');
}

export function loadPolicy(path, { initialize = false } = {}) {
  try {
    return parsePolicy(JSON.parse(readPolicyFile(path, initialize)));
  } catch {
    throw new Error('GitHub policy file must be readable and valid');
  }
}
