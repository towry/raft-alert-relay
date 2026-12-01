import { sendWithRetry } from './delivery.js';
import { parseTarget } from './github-events.js';
import { raftSender } from './relay.js';

export function createGitHubDelivery({ store, client, policy, logger = console }) {
  const sendMessage = raftSender(client, logger);

  async function send(request) {
    const { channel, taskNumber } = parseTarget(request.target);
    if (taskNumber === undefined) return sendMessage(request);

    const { content, idempotencyKey } = request;
    const result = await client.routes.tasks.reply({
      body: { channel, task_number: taskNumber, content, idempotencyKey },
    });
    if (!result.ok || !['sent', 'committed'].includes(result.data?.state)) {
      throw new Error('Raft task reply not committed');
    }
  }

  return async function deliverNext(now = Date.now()) {
    const item = store.first(now);
    if (!item) return false;
    const { repo, owners, request } = item.payload;
    if (owners.some((owner) => policy.allows(owner, repo, request.target))) {
      await sendWithRetry(store, item, now, () => send(request));
    }
    store.discard(item.id);
    return true;
  };
}
