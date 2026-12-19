import { describe, expect, it } from 'bun:test';
import { BunRedisAdapter } from '../../lib/adapter';

const REDIS_URL = 'redis://localhost:6379';

async function waitFor(predicate: () => boolean | Promise<boolean>, label: string, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;

  while (!(await predicate())) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);

    await new Promise((resolve) => {
      setTimeout(resolve, 25);
    });
  }
}

describe('BunRedisAdapter reconnect integration', () => {
  it('delivers every message exactly once after CLIENT KILL TYPE pubsub', async () => {
    const channel = `asena:test:reconnect:${crypto.randomUUID().slice(0, 8)}`;
    const subscriber = new BunRedisAdapter(REDIS_URL);
    const publisher = new BunRedisAdapter(REDIS_URL);

    await subscriber.connect();
    await publisher.connect();

    const received: string[] = [];
    let resubscribed = false;

    subscriber.onResubscribed((ch) => {
      if (ch === channel) resubscribed = true;
    });

    try {
      await subscriber.subscribe(channel, (message) => {
        received.push(message);
      });

      // Confirm initial subscription is live on the server
      const initialNumsub = (await publisher.send('PUBSUB', ['NUMSUB', channel])) as [string, number];

      expect(Number(initialNumsub[1])).toBe(1);

      // Sever the pub/sub socket from a separate connection
      await publisher.send('CLIENT', ['KILL', 'TYPE', 'pubsub', 'SKIPME', 'yes']);

      // Wait for the adapter to confirm the subscription is restored on Redis
      await waitFor(() => resubscribed, 'onResubscribed after CLIENT KILL');

      // Assert exactly one subscriber is registered on the server
      const numsub = (await publisher.send('PUBSUB', ['NUMSUB', channel])) as [string, number];

      expect(Number(numsub[1])).toBe(1);

      const expected = ['m1', 'm2', 'm3', 'm4', 'm5'];

      for (const msg of expected) {
        await publisher.publish(channel, msg);
      }

      await waitFor(() => received.length >= expected.length, 'all published messages to arrive');

      // Give Redis a brief moment so any duplicate delivery would show up
      await new Promise((resolve) => {
        setTimeout(resolve, 150);
      });

      expect(received).toEqual(expected);
    } finally {
      await subscriber.unsubscribe(channel).catch(() => {});
      await subscriber.disconnect().catch(() => {});
      await publisher.disconnect().catch(() => {});
    }
  }, 20_000);
});
