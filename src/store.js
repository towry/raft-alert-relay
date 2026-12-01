import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { DatabaseSync } from 'node:sqlite';

export function openDatabase(path) {
  if (path !== ':memory:') mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  const db = new DatabaseSync(path);
  db.exec('PRAGMA busy_timeout = 5000; PRAGMA journal_mode = WAL;');
  return db;
}

export function transaction(db, work) {
  db.exec('BEGIN IMMEDIATE');
  try {
    const result = work();
    db.exec('COMMIT');
    return result;
  } catch (error) {
    db.exec('ROLLBACK');
    throw error;
  }
}

export function createQueue(db, table = 'pending') {
  db.exec(`
    CREATE TABLE IF NOT EXISTS ${table} (
      id INTEGER PRIMARY KEY,
      event_id TEXT NOT NULL UNIQUE,
      incident_key TEXT NOT NULL,
      alert TEXT NOT NULL,
      request TEXT,
      retry_at INTEGER NOT NULL DEFAULT 0,
      attempts INTEGER NOT NULL DEFAULT 0
    );
    CREATE INDEX IF NOT EXISTS ${table}_by_incident ON ${table} (incident_key, id);
  `);
  const add = db.prepare(`INSERT OR IGNORE INTO ${table} (event_id, incident_key, alert) VALUES (?, ?, ?)`);
  const first = db.prepare(`
    SELECT * FROM ${table} AS current
    WHERE retry_at <= ?
      AND NOT EXISTS (
        SELECT 1 FROM ${table} AS earlier
        WHERE earlier.incident_key = current.incident_key AND earlier.id < current.id
      )
    ORDER BY id LIMIT 1
  `);
  const defer = db.prepare(`UPDATE ${table} SET retry_at = ?, attempts = attempts + 1 WHERE id = ?`);
  const rememberRequest = db.prepare(`UPDATE ${table} SET request = ? WHERE id = ?`);
  const remove = db.prepare(`DELETE FROM ${table} WHERE id = ?`);

  return {
    add: (eventId, key, payload) => add.run(eventId, key, JSON.stringify(payload)),
    first(now) {
      const row = first.get(now);
      if (!row) return undefined;
      return {
        id: row.id,
        attempts: row.attempts,
        payload: JSON.parse(row.alert),
        request: row.request ? JSON.parse(row.request) : undefined,
      };
    },
    defer: (id, retryAt) => defer.run(retryAt, id),
    rememberRequest: (id, request) => rememberRequest.run(JSON.stringify(request), id),
    discard: (id) => remove.run(id),
  };
}

export function createAlertStore(db) {
  const queue = createQueue(db);
  db.exec(`
    CREATE TABLE IF NOT EXISTS incidents (
      key TEXT PRIMARY KEY,
      observed_at INTEGER NOT NULL,
      status TEXT NOT NULL,
      thread TEXT
    );
  `);
  const findIncident = db.prepare('SELECT * FROM incidents WHERE key = ?');
  const saveIncident = db.prepare(`
    INSERT INTO incidents (key, observed_at, status, thread) VALUES (?, ?, ?, ?)
    ON CONFLICT (key) DO UPDATE SET observed_at = excluded.observed_at,
      status = excluded.status, thread = excluded.thread
    WHERE excluded.observed_at > incidents.observed_at
  `);

  return {
    ...queue,
    enqueue(alerts) {
      transaction(db, () => {
        for (const alert of alerts) queue.add(alert.eventId, alert.key, alert);
      });
    },
    incident: (key) => findIncident.get(key),
    finish(id, alert, thread) {
      transaction(db, () => {
        saveIncident.run(alert.key, alert.observedAt, alert.status, thread ?? null);
        queue.discard(id);
      });
    },
  };
}

export function openStore(path) {
  const db = openDatabase(path);
  return { ...createAlertStore(db), close: () => db.close() };
}
