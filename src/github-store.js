import { createHash } from 'node:crypto';
import { matchesEvent } from './github-events.js';
import { createQueue, openDatabase, transaction } from './store.js';

export function openGitHubStore(path) {
  const db = openDatabase(path);
  const queue = createQueue(db);
  db.exec(`
    CREATE TABLE IF NOT EXISTS github_subscriptions (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      owner TEXT NOT NULL,
      repo TEXT NOT NULL,
      event TEXT NOT NULL,
      target TEXT NOT NULL,
      filters TEXT NOT NULL,
      UNIQUE (owner, repo, event, target, filters)
    );
    CREATE INDEX IF NOT EXISTS github_subscriptions_by_event ON github_subscriptions (repo, event);
    CREATE TABLE IF NOT EXISTS github_deliveries (
      repo TEXT NOT NULL,
      delivery_id TEXT NOT NULL,
      PRIMARY KEY (repo, delivery_id)
    ) WITHOUT ROWID;
  `);

  const add = db.prepare(`
    INSERT INTO github_subscriptions (owner, repo, event, target, filters)
    VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING RETURNING id
  `);
  const existing = db.prepare(`
    SELECT id FROM github_subscriptions WHERE owner = ? AND repo = ? AND event = ? AND target = ? AND filters = ?
  `);
  const list = db.prepare('SELECT * FROM github_subscriptions WHERE owner = ? ORDER BY id');
  const cancel = db.prepare('DELETE FROM github_subscriptions WHERE id = ? AND owner = ?');
  const candidates = db.prepare('SELECT * FROM github_subscriptions WHERE repo = ? AND event = ?');
  const received = db.prepare('INSERT INTO github_deliveries VALUES (?, ?) ON CONFLICT DO NOTHING');

  function subscription(row) {
    return { id: row.id, repo: row.repo, event: row.event, target: row.target, ...JSON.parse(row.filters) };
  }

  return {
    ...queue,
    subscribe(owner, { repo, event, target, ...filters }) {
      const values = [owner, repo, event, target, JSON.stringify(filters)];
      const inserted = add.get(...values);
      return {
        created: !!inserted,
        subscription: { id: (inserted ?? existing.get(...values)).id, repo, event, target, ...filters },
      };
    },
    subscriptions: (owner) => list.all(owner).map(subscription),
    cancel: (owner, id) => cancel.run(id, owner).changes === 1,
    receive(repo, deliveryId, event, allows) {
      transaction(db, () => {
        if (!received.run(repo, deliveryId).changes) return;
        const targets = new Map();
        for (const row of candidates.all(repo, event.event)) {
          if (!allows(row.owner, repo, row.target) || !matchesEvent(subscription(row), event)) continue;
          if (!targets.has(row.target)) targets.set(row.target, new Set());
          targets.get(row.target).add(row.owner);
        }
        for (const [target, owners] of targets) {
          const key = createHash('sha256').update(JSON.stringify(['github', repo, deliveryId, target])).digest('hex');
          const request = { target, content: event.content, idempotencyKey: key };
          queue.add(key, key, { repo, owners: [...owners], request });
        }
      });
    },
    close: () => db.close(),
  };
}
