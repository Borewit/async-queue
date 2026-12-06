// Smoke test of the compiled package, without any development dependency.
// It runs on the Node.js versions which the test runner itself no longer supports.
import assert from 'node:assert/strict';
import { AsyncQueue, QueueClosedError } from '@borewit/async-queue';

const queue = new AsyncQueue();

queue.push('buffered');
assert.equal(await queue.next(), 'buffered');

const waiting = queue.next();
queue.push('handed over');
assert.equal(await waiting, 'handed over');

const controller = new AbortController();
const abandoned = queue.next({ signal: controller.signal });
const reason = new Error('gave up');
controller.abort(reason);
await assert.rejects(abandoned, error => error === reason);

queue.push(1);
queue.push(2);
setTimeout(() => {
  queue.push(3);
  queue.close();
}, 5);
const items = [];
for await (const item of queue) {
  items.push(item);
}
assert.deepEqual(items, [1, 2, 3]);

await assert.rejects(queue.next(), QueueClosedError);
assert.throws(() => queue.push(4), QueueClosedError);

const failing = new AsyncQueue();
const pending = failing.next();
const failure = new Error('source broke');
failing.fail(failure);
await assert.rejects(pending, error => error === failure);

console.log(`Smoke test passed on Node.js ${process.version}`);
