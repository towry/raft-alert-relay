import { setTimeout as delay } from 'node:timers/promises';
import { createRaftClient } from '@botiverse/raft-sdk';

export function createPublisherClient({ serverUrl, credential, fetch: request = globalThis.fetch }) {
  return createRaftClient({
    serverUrl,
    credential,
    fetch: (input, init) => {
      const timeout = AbortSignal.timeout(15_000);
      const signal = init?.signal ? AbortSignal.any([init.signal, timeout]) : timeout;
      return request(input, { ...init, redirect: 'error', signal });
    },
  });
}

export async function sendWithRetry(queue, { id, attempts }, now, send) {
  try {
    return await send();
  } catch (error) {
    queue.defer(id, now + Math.min(1_000 * 2 ** attempts, 60_000));
    throw error;
  }
}

export async function runDeliveryLoop(deliverNext, signal, onFailure) {
  while (!signal.aborted) {
    try {
      if (await deliverNext()) continue;
    } catch {
      onFailure();
    }
    try {
      await delay(500, undefined, { signal });
    } catch (error) {
      if (error.name !== 'AbortError') throw error;
    }
  }
}
