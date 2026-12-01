import { createHash } from 'node:crypto';
import { sendWithRetry } from './delivery.js';

const MAX_ALERT_BODY_LENGTH = 30_000;

// Provider text is display data. Only the configured on-call user may be mentioned.
function plainText(value = '', limit = 400) {
  return value.replace(/[\p{C}\p{Zl}\p{Zp}\s]+/gu, ' ')
    .trim().slice(0, limit).replaceAll('@', '＠').replaceAll('#', '＃')
    .replace(/[<>`[\]]/g, '');
}

function formatContent(heading, alert) {
  if (alert.body) {
    const body = alert.body.replaceAll('@', '＠');
    const text = body.length <= MAX_ALERT_BODY_LENGTH
      ? body
      : `${body.slice(0, MAX_ALERT_BODY_LENGTH).toWellFormed()}\n[Alert body truncated]`;
    return `${heading}\n\n${text}`;
  }

  // Alerts queued before raw bodies were supported may still carry a summary.
  const check = plainText(alert.check);
  const value = plainText(alert.value);
  return [
    heading,
    [
      plainText(alert.service),
      plainText(alert.severity),
      check && `check=${check}`,
    ].filter(Boolean).join(' · '),
    value && `Value: ${value}`,
    plainText(alert.summary),
    plainText(alert.description),
  ].filter(Boolean).join('\n');
}

export function createRelay({ store, send, target, onCall }) {
  return async function deliverNext(now = Date.now()) {
    const item = store.first(now);
    if (!item) return false;
    const { id, payload: alert, request } = item;
    const incident = store.incident(alert.key);

    if (incident && alert.observedAt <= incident.observed_at) {
      store.discard(id);
      return true;
    }

    if (alert.status === incident?.status || (alert.status === 'resolved' && !incident?.thread)) {
      store.finish(id, alert, incident?.thread);
      return true;
    }

    const firing = alert.status === 'firing';
    const heading = `${firing ? `@${onCall.name} · Firing` : 'Resolved'} · ${plainText(alert.name)}`;
    const message = request ?? {
      target: firing ? target : incident.thread,
      content: formatContent(heading, alert),
      idempotencyKey: createHash('sha256').update(alert.eventId).digest('hex'),
      ...(firing ? { mentions: [{ type: 'agent', id: onCall.id, name: onCall.name }] } : {}),
    };

    if (!request) store.rememberRequest(id, message);
    const messageId = await sendWithRetry(store, item, now, () => send(message));
    const thread = firing ? `${message.target}:${messageId.slice(0, 8)}` : incident.thread;
    store.finish(id, alert, thread);
    return true;
  };
}

export function raftSender(client, logger) {
  return async (request) => {
    const result = await client.messages.sendV2(request);
    if (!result.ok || result.data.state !== 'sent') {
      throw new Error(`Raft send not committed (HTTP ${result.status ?? 'unavailable'})`);
    }
    const { messageId, unresolvedMentionHandles, notStartedAgents, pendingMentionActions } = result.data;
    if (!/^[0-9a-f]{8}/i.test(messageId ?? '')) throw new Error('Raft returned no usable message ID');
    if (unresolvedMentionHandles?.length || notStartedAgents?.length || pendingMentionActions?.length) {
      logger.warn('Raft posted the message but reported a mention or wake-up issue');
    }
    return messageId;
  };
}
