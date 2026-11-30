import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { DatabaseSync } from 'node:sqlite';

export function openStore(path) {
  if (path !== ':memory:') mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  const db = new DatabaseSync(path);
  db.exec(`
    PRAGMA busy_timeout = 5000;
    PRAGMA journal_mode = WAL;
    CREATE TABLE IF NOT EXISTS pending (
      id INTEGER PRIMARY KEY,
      event_id TEXT NOT NULL UNIQUE,
      incident_key TEXT NOT NULL,
      alert TEXT NOT NULL,
      request TEXT,
      retry_at INTEGER NOT NULL DEFAULT 0,
      attempts INTEGER NOT NULL DEFAULT 0
    );
    CREATE INDEX IF NOT EXISTS pending_by_incident ON pending (incident_key, id);
    CREATE TABLE IF NOT EXISTS incidents (
      key TEXT PRIMARY KEY,
      observed_at INTEGER NOT NULL,
      status TEXT NOT NULL,
      thread TEXT
    );
  `);

  const add = db.prepare('INSERT OR IGNORE INTO pending (event_id, incident_key, alert) VALUES (?, ?, ?)');
  const first = db.prepare(`
    SELECT * FROM pending AS current
    WHERE retry_at <= ?
      AND NOT EXISTS (
        SELECT 1 FROM pending AS earlier
        WHERE earlier.incident_key = current.incident_key AND earlier.id < current.id
      )
    ORDER BY id LIMIT 1
  `);
  const defer = db.prepare('UPDATE pending SET retry_at = ?, attempts = attempts + 1 WHERE id = ?');
  const findIncident = db.prepare('SELECT * FROM incidents WHERE key = ?');
  const rememberRequest = db.prepare('UPDATE pending SET request = ? WHERE id = ?');
  const saveIncident = db.prepare(`
    INSERT INTO incidents (key, observed_at, status, thread) VALUES (?, ?, ?, ?)
    ON CONFLICT (key) DO UPDATE SET observed_at = excluded.observed_at,
      status = excluded.status, thread = excluded.thread
    WHERE excluded.observed_at > incidents.observed_at
  `);
  const remove = db.prepare('DELETE FROM pending WHERE id = ?');

  function transaction(work) {
    db.exec('BEGIN IMMEDIATE');
    try {
      work();
      db.exec('COMMIT');
    } catch (error) {
      db.exec('ROLLBACK');
      throw error;
    }
  }

  return {
    enqueue(alerts) {
      transaction(() => {
        for (const alert of alerts) add.run(alert.eventId, alert.key, JSON.stringify(alert));
      });
    },
    first(now) {
      const row = first.get(now);
      if (!row) return undefined;
      return {
        id: row.id,
        attempts: row.attempts,
        alert: JSON.parse(row.alert),
        request: row.request ? JSON.parse(row.request) : undefined,
      };
    },
    defer: (id, retryAt) => defer.run(retryAt, id),
    incident: (key) => findIncident.get(key),
    rememberRequest: (id, request) => rememberRequest.run(JSON.stringify(request), id),
    discard: (id) => remove.run(id),
    finish(id, alert, thread) {
      transaction(() => {
        saveIncident.run(alert.key, alert.observedAt, alert.status, thread ?? null);
        remove.run(id);
      });
    },
    close: () => db.close(),
  };
}
