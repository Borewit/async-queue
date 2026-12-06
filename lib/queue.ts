/**
 * Options for {@link AsyncQueue.next}.
 */
export interface NextOptions {
  /**
   * Abort waiting for the next item.
   * The returned promise rejects with the abort reason, and no item is consumed.
   */
  signal?: AbortSignal;
}

/**
 * Thrown by {@link AsyncQueue.next} when the queue is closed and all buffered items have been consumed,
 * and by {@link AsyncQueue.push} when an item is pushed after the queue has ended.
 */
export class QueueClosedError extends Error {
  constructor(message = 'Queue is closed') {
    super(message);
    this.name = 'QueueClosedError';
  }
}

/**
 * Thrown by {@link AsyncQueue.push} when the buffer is full and the overflow policy is `'throw'`.
 */
export class QueueFullError extends Error {
  constructor(message = 'Queue is full') {
    super(message);
    this.name = 'QueueFullError';
  }
}

/**
 * What {@link AsyncQueue.push} does when the buffer holds {@link AsyncQueueOptions.maxSize} items:
 * - `'throw'`: throw a {@link QueueFullError}, the item is not added.
 * - `'drop-oldest'`: discard the oldest buffered item to make room for the new one.
 * - `'drop-newest'`: discard the item being pushed.
 */
export type OverflowPolicy = 'throw' | 'drop-oldest' | 'drop-newest';

/**
 * Options for the {@link AsyncQueue} constructor.
 */
export interface AsyncQueueOptions {
  /**
   * Maximum number of buffered items: a positive integer, or `Infinity` for no limit.
   * Items handed directly to a waiting consumer are not buffered and do not count.
   * Default: `Infinity`, unlimited.
   */
  maxSize?: number;
  /**
   * What `push()` does when the buffer is full.
   * Default: `'throw'`.
   */
  overflow?: OverflowPolicy;
}

const overflowPolicies: readonly string[] = ['throw', 'drop-oldest', 'drop-newest'];

interface Waiter<T> {
  resolve(result: IteratorResult<T, undefined>): void;
  reject(reason: unknown): void;
}

/**
 * First-in-first-out list with constant time removal from the front.
 * `Array.prototype.shift()` moves all remaining elements, which makes draining a large backlog quadratic.
 */
class Fifo<V> {
  private items: Array<V | undefined> = [];
  private head = 0; // Index of the first item, the slots before it have been consumed

  public get length(): number {
    return this.items.length - this.head;
  }

  public push(item: V): void {
    this.items.push(item);
  }

  /**
   * Remove and return the first item.
   * Must not be called on an empty list.
   */
  public shift(): V {
    const item = this.items[this.head] as V;
    this.items[this.head++] = undefined; // Release the reference
    if (this.head === this.items.length) {
      this.clear();
    } else if (this.head >= Fifo.compactThreshold && this.head * 2 >= this.items.length) {
      // At least half of the array is consumed: drop that part, which keeps the cost amortized constant
      this.items = this.items.slice(this.head);
      this.head = 0;
    }
    return item;
  }

  /**
   * Remove the given item, wherever it is in the list.
   */
  public remove(item: V): void {
    const index = this.items.indexOf(item, this.head);
    if (index !== -1) {
      this.items.splice(index, 1);
    }
  }

  /**
   * Remove and return all items.
   */
  public drain(): V[] {
    const items = this.items.slice(this.head) as V[];
    this.clear();
    return items;
  }

  public clear(): void {
    this.items = [];
    this.head = 0;
  }

  private static readonly compactThreshold = 1024;
}

export class AsyncQueue<T> implements AsyncIterable<T> {
  private queue = new Fifo<T>(); // Holds items that have arrived
  private waiters = new Fifo<Waiter<T>>(); // Holds pending consumers
  private state: 'open' | 'closed' | 'failed' = 'open';
  private error: unknown;
  private readonly maxSize: number;
  private readonly overflow: OverflowPolicy;

  /**
   * @throws RangeError if `options.maxSize` is neither a positive integer nor `Infinity`, or `options.overflow` is not a known policy.
   */
  constructor(options: AsyncQueueOptions = {}) {
    const { maxSize = Number.POSITIVE_INFINITY, overflow = 'throw' } = options;
    if (maxSize !== Number.POSITIVE_INFINITY && !(Number.isInteger(maxSize) && maxSize >= 1)) {
      throw new RangeError(`maxSize must be a positive integer or Infinity, got ${maxSize}`);
    }
    if (!overflowPolicies.includes(overflow)) {
      throw new RangeError(`Unknown overflow policy: ${overflow}`);
    }
    this.maxSize = maxSize;
    this.overflow = overflow;
  }

  /**
   * Number of buffered items, which have been pushed but not yet consumed.
   */
  public get size(): number {
    return this.queue.length;
  }

  /**
   * Number of consumers waiting for an item.
   */
  public get pending(): number {
    return this.waiters.length;
  }

  /**
   * Add an item to the queue.
   * If a consumer is waiting, it receives the item immediately.
   * If the buffer is full, the overflow policy of the queue applies.
   * @throws QueueClosedError if the queue has been closed or failed.
   * @throws QueueFullError if the buffer is full and the overflow policy is `'throw'`.
   */
  public push(item: T): void {
    if (this.state !== 'open') {
      throw new QueueClosedError('Cannot push: queue is closed');
    }
    if (this.waiters.length > 0) {
      this.waiters.shift().resolve({ done: false, value: item });
      return;
    }
    if (this.queue.length >= this.maxSize) {
      switch (this.overflow) {
        case 'drop-newest':
          return;
        case 'drop-oldest':
          this.queue.shift();
          break;
        default:
          throw new QueueFullError(`Cannot push: queue is full (${this.maxSize} items)`);
      }
    }
    this.queue.push(item);
  }

  /**
   * Returns a promise that resolves with the next item.
   * Rejects with {@link QueueClosedError} when the queue is closed and empty,
   * with the error passed to {@link fail}, or with the abort reason of `options.signal`.
   */
  public async next(options?: NextOptions): Promise<T> {
    const result = await this.pull(options?.signal);
    if (result.done) {
      throw new QueueClosedError();
    }
    return result.value;
  }

  /**
   * Take the next item without waiting.
   * Returns `undefined` if no item is buffered; check {@link size} first if `undefined` is a valid item.
   * Does not throw when the queue has been closed or failed.
   */
  public tryNext(): T | undefined {
    return this.queue.length > 0 ? this.queue.shift() : undefined;
  }

  /**
   * Discard all buffered items.
   * Waiting consumers keep waiting, and the queue stays open.
   */
  public clear(): void {
    this.queue.clear();
  }

  /**
   * End the queue gracefully.
   * Items already buffered can still be consumed; after that, consumers are told the queue is done.
   * Has no effect if the queue has already been closed or failed.
   */
  public close(): void {
    if (this.state !== 'open') {
      return;
    }
    this.state = 'closed';
    // Consumers only wait while the buffer is empty, so there is nothing left for them.
    for (const waiter of this.waiters.drain()) {
      waiter.resolve({ done: true, value: undefined });
    }
  }

  /**
   * End the queue with an error.
   * Buffered items are discarded, and pending and future consumers reject with `error`.
   * Has no effect if the queue has already been closed or failed.
   */
  public fail(error: unknown): void {
    if (this.state !== 'open') {
      return;
    }
    this.state = 'failed';
    this.error = error;
    this.queue.clear();
    for (const waiter of this.waiters.drain()) {
      waiter.reject(error);
    }
  }

  /**
   * Iterate over the items with `for await`.
   * The iteration ends when the queue is closed and drained, and throws when the queue has failed.
   * Leaving the loop early does not close the queue.
   */
  public [Symbol.asyncIterator](): AsyncIterableIterator<T> {
    return {
      next: () => this.pull(),
      return: async () => ({ done: true, value: undefined }),
      [Symbol.asyncIterator]() {
        return this;
      }
    };
  }

  private pull(signal?: AbortSignal): Promise<IteratorResult<T, undefined>> {
    if (signal?.aborted) {
      return Promise.reject(signal.reason);
    }
    if (this.queue.length > 0) {
      return Promise.resolve({ done: false, value: this.queue.shift() });
    }
    if (this.state === 'failed') {
      return Promise.reject(this.error);
    }
    if (this.state === 'closed') {
      return Promise.resolve({ done: true, value: undefined });
    }

    return new Promise((resolve, reject) => {
      const waiter: Waiter<T> = {
        resolve: result => {
          signal?.removeEventListener('abort', onAbort);
          resolve(result);
        },
        reject: reason => {
          signal?.removeEventListener('abort', onAbort);
          reject(reason);
        }
      };
      const onAbort = () => {
        // Withdraw this consumer, so the next pushed item is not delivered to nobody.
        this.waiters.remove(waiter);
        reject(signal?.reason);
      };
      signal?.addEventListener('abort', onAbort, { once: true });
      this.waiters.push(waiter);
    });
  }
}
