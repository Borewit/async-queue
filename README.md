[![Node.js CI](https://github.com/Borewit/async-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/Borewit/async-queue/actions/workflows/ci.yml)
[![NPM version](https://badge.fury.io/js/@borewit%2Fasync-queue.svg)](https://npmjs.org/package/@borewit/async-queue)
[![npm downloads](https://img.shields.io/npm/dm/@borewit/async-queue.svg)](https://npmcharts.com/compare/@borewit/async-queue?start=356)

# @borewit/async-queue

`@borewit/async-queue` is a lightweight, generic, and type-safe asynchronous queue implemented in TypeScript.
It allows you to enqueue items and retrieve them one at a time using promises, making it ideal for processing events or messages in a first-in-first-out (FIFO) order.
This is especially handy when reading asynchronous items received via events.
It has no dependencies.

## Features

- **Generic & Type-Safe:** Write once and use with any type (e.g., string, number, object).
- **FIFO Order:** Processes items in the order they were received.
- **Promise-Based:** Retrieve items asynchronously using promises.
- **Async Iterable:** Consume items with `for await`, until the queue is closed.
- **Cancellable:** Stop waiting for an item with an `AbortSignal`.
- **Event Integration:** Perfect for handling asynchronous events like user actions, network messages, or other event-driven data.

## Installation

Install `@borewit/async-queue` from npm:

```bash
npm install @borewit/async-queue
```

## Usage

Below is an example of how to add and read string messages to/from the queue.
This example simulates asynchronous events (using `setTimeout`) that push string messages into the queue:

```ts
import { AsyncQueue } from '@borewit/async-queue';

// Create a new queue for string messages
const queue = new AsyncQueue<string>();

// Example: Simulate incoming messages via asynchronous events
function simulateIncomingMessages() {
  setTimeout(() => queue.push('Hello'), 1000);
  setTimeout(() => queue.push('World'), 2000);
  setTimeout(() => queue.push('From AsyncQueue!'), 3000);
  setTimeout(() => queue.close(), 4000);
}

simulateIncomingMessages();

// Process messages asynchronously, one at a time
async function processMessages() {
  for await (const message of queue) {
    console.log('Received message:', message);
    // Add additional processing logic here...
  }
  console.log('Queue closed');
}

processMessages();
```
In this example, the queue is used to collect string messages that are simulated to arrive at different times.
The `for await` loop in `processMessages` waits for each message, ensuring they are handled in FIFO order, and ends when the queue is closed.

Individual items can also be read with `next()`, optionally with an `AbortSignal` to stop waiting:

```ts
try {
  const message = await queue.next({ signal: AbortSignal.timeout(5000) });
  console.log('Received message:', message);
} catch (error) {
  // Timed out, or the queue was closed or failed
}
```

## API

```ts
new AsyncQueue<T>(options?: { maxSize?: number, overflow?: 'throw' | 'drop-oldest' | 'drop-newest' })
```
Creates a queue.
Throws a `RangeError` if `maxSize` is neither a positive integer nor `Infinity`, or if `overflow` is not one of the policies below.

- Parameters
  - `options.maxSize` - Maximum number of buffered items: a positive integer, or `Infinity` for no limit. Default: `Infinity`.
  - `options.overflow` - What `push()` does when the buffer is full. Default: `'throw'`.
    - `'throw'`: throw a `QueueFullError`, the item is not added.
    - `'drop-oldest'`: discard the oldest buffered item to make room for the new one.
    - `'drop-newest'`: discard the item being pushed.

By default the buffer is unlimited: if items are pushed faster than they are consumed, memory use keeps growing.
Items handed directly to a waiting consumer are not buffered, and do not count towards `maxSize`.

```ts
push(item: T): void
```
Adds an item to the queue.

- Parameters
  -  `item: T` - The item to add.

If there are pending consumers waiting for an item (via `next()` or `for await`),
the first one receives the new item immediately.
Throws a `QueueClosedError` if the queue has been closed or failed.
If the buffer is full, the `overflow` policy of the queue applies.

```ts
next(options?: { signal?: AbortSignal }): Promise<T>
```
Returns a promise that resolves with the next item in the queue.

- Parameters
  - `options.signal` - Optional `AbortSignal` to stop waiting.
- Returns:
  - `Promise<T>` - A promise that resolves to the next item.

If the queue already contains an item, the promise resolves immediately;
otherwise, it waits until an item is pushed.
The promise rejects:

- with the abort reason, when `options.signal` is aborted; no item is consumed in that case.
- with a `QueueClosedError`, when the queue is closed and all buffered items have been consumed.
- with the error passed to `fail()`, when the queue has failed.

```ts
close(): void
```
Ends the queue gracefully.
Items which are already buffered can still be consumed;
after that, `for await` loops end and `next()` rejects with a `QueueClosedError`.

```ts
fail(error: unknown): void
```
Ends the queue with an error.
Buffered items are discarded, and pending and future consumers reject with the given error.

Calling `close()` or `fail()` on a queue which has already ended has no effect.

```ts
[Symbol.asyncIterator](): AsyncIterableIterator<T>
```
Allows the queue to be consumed with `for await (const item of queue)`.
The loop ends when the queue is closed and drained, and throws when the queue has failed.
Leaving the loop early (`break` or `return`) does not close the queue, the remaining items can still be consumed.

```ts
tryNext(): T | undefined
```
Takes the next item without waiting.
Returns `undefined` if no item is buffered, also when the queue has been closed or failed.
Check `size` first if `undefined` is a valid item in your queue.

```ts
clear(): void
```
Discards all buffered items.
Waiting consumers keep waiting, and the queue stays open.

```ts
readonly size: number
```
The number of buffered items, which have been pushed but not yet consumed.

```ts
readonly pending: number
```
The number of consumers waiting for an item.
At most one of `size` and `pending` is non-zero.

Each item is delivered to exactly one consumer.

## When to Use This Queue

This queue is particularly useful when you need to process asynchronous events in a controlled, sequential manner.
Instead of handling events directly as they arrive, you can push them into the queue and then process them one by one.
This approach is beneficial in scenarios such as:

- Handling user input events.
- Processing network messages.
- Handing items from a callback-based producer to an `async` consumer.

## Alternatives

This is a small utility, and it is not the right tool for every job.
Consider one of these instead:

- **Iterating over the events of a Node.js `EventEmitter`:** [`events.on()`](https://nodejs.org/api/events.html#eventsonemitter-eventname-options), which is built into Node.js.
- **Backpressure, where a slow consumer slows down the producer:** [`ReadableStream`](https://developer.mozilla.org/docs/Web/API/ReadableStream), or [`@repeaterjs/repeater`](https://www.npmjs.com/package/@repeaterjs/repeater).
- **Setting up and tearing down the event source together with the iteration:** [`@repeaterjs/repeater`](https://www.npmjs.com/package/@repeaterjs/repeater).
- **A pushable source for the `it-*` family of iterable utilities:** [`it-pushable`](https://www.npmjs.com/package/it-pushable).
- **Running jobs with a concurrency limit or priorities:** a job queue, such as [`p-queue`](https://www.npmjs.com/package/p-queue).

`push()` is synchronous and never waits for the consumer.
A full buffer is handled by the `overflow` policy, which rejects or drops items; it does not slow down the producer.
This queue does not run tasks either: it only hands items from producers to consumers.

## License

This project is licensed under the MIT License. See the [LICENSE file](LICENSE.txt) for details.
