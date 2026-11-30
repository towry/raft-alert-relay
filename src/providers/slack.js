import { createHash } from 'node:crypto';
import { SocketModeClient } from '@slack/socket-mode';

const heading = /^\s*\*{1,2}(Firing|Resolved)\*{1,2}\s*$/i;
const valueLine = /^\s*Value:\s*(.*)$/i;
const field = /^\s*-\s+([\w.:-]+)\s*=\s*(.*?)\s*$/;

function readSections(text) {
  const alerts = [];
  let status;
  let alert;
  let fields;
  for (const line of text.split(/\r?\n/)) {
    const section = line.match(heading);
    const value = line.match(valueLine);
    if (section) {
      status = section[1].toLowerCase();
      alert = undefined;
      fields = undefined;
    } else if (status && value) {
      alert = { status, value: value[1], labels: new Map(), annotations: new Map() };
      alerts.push(alert);
      fields = undefined;
    } else if (alert && line.trim() === 'Labels:') {
      fields = alert.labels;
    } else if (alert && line.trim() === 'Annotations:') {
      fields = alert.annotations;
    } else if (fields) {
      const pair = line.match(field);
      if (pair) fields.set(pair[1], pair[2]);
      else if (line.trim()) fields = undefined;
    }
  }
  return alerts;
}

export function readSlackAlerts(body, event, { channelId, botId, alertName }) {
  if (event.channel !== channelId || event.bot_id !== botId) return [];
  if (event.subtype && event.subtype !== 'bot_message') return [];
  if (!body.event_id || !/^\d{10}\.\d{6}$/.test(event.ts)) return [];

  const attachmentBodies = (event.attachments ?? [])
    .map(({ text }) => text)
    .filter((text) => typeof text === 'string' && text.trim());
  const texts = attachmentBodies.length ? attachmentBodies : [event.text ?? ''];
  return texts.flatMap(readSections).flatMap(({ status, value, labels, annotations }, index) => {
    const name = labels.get('alertname');
    if (!name || (alertName && name !== alertName)) return [];
    const key = createHash('sha256')
      .update(JSON.stringify(['slack', body.team_id, channelId, botId, [...labels].sort()]))
      .digest('hex');
    return [{
      eventId: `slack:${body.event_id}:${index}`,
      observedAt: Number(event.ts.replace('.', '')),
      key,
      status,
      name,
      service: labels.get('service'),
      severity: labels.get('severity'),
      check: labels.get('check'),
      value,
      summary: annotations.get('summary'),
      description: annotations.get('description'),
    }];
  });
}

export function createSlackProvider(config, logger, sdkLogger, client = new SocketModeClient({
  appToken: config.appToken,
  logger: sdkLogger,
})) {
  return {
    async start(enqueue) {
      client.on('slack_event', async ({ ack, type, body }) => {
        try {
          if (type === 'events_api' && body?.event?.type === 'message') {
            const alerts = readSlackAlerts(body, body.event, config);
            if (alerts.length) enqueue(alerts);
            else if (body.event.channel === config.channelId &&
                     body.event.bot_id === config.botId &&
                     (!body.event.subtype || body.event.subtype === 'bot_message')) {
              logger.info('No matching Grafana alert in Slack message');
            }
          }
          await ack();
        } catch {
          // Do not acknowledge events that could not be stored. Slack can retry them.
          logger.error('Slack event could not be stored or acknowledged');
        }
      });
      client.on('error', () => logger.error('Slack connection error'));
      client.on('unable_to_socket_mode_start', () => logger.error('Slack Socket Mode could not start'));
      await client.start();
    },
    stop: () => client.disconnect(),
  };
}
