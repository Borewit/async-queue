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

interface Waiter<T> {
  resolve(result: IteratorResult<T, undefined>): void;
  reject(reason: unknown): void;
}

export class AsyncQueue<T> implements AsyncIterable<T> {

  private queue: T[] = []; // Holds items that have arrived
  private waiters: Waiter<T>[] = []; // Holds pending consumers
  private state: 'open' | 'closed' | 'failed' = 'open';
  private error: unknown;

  /**
   * Add an item to the queue.
   * If a consumer is waiting, it receives the item immediately.
   * @throws QueueClosedError if the queue has been closed or failed.
   */
  public push(item: T): void {
    if (this.state !== 'open') {
      throw new QueueClosedError('Cannot push: queue is closed');
    }
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter.resolve({done: false, value: item});
    } else {
      this.queue.push(item);
    }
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
   * End the queue gracefully.
   * Items already buffered can still be consumed; after that, consumers are told the queue is done.
   * Has no effect if the queue has already been closed or failed.
   */
  public close(): void {
    if (this.state !== 'open') return;
    this.state = 'closed';
    // Consumers only wait while the buffer is empty, so there is nothing left for them.
    for (const waiter of this.waiters.splice(0)) {
      waiter.resolve({done: true, value: undefined});
    }
  }

  /**
   * End the queue with an error.
   * Buffered items are discarded, and pending and future consumers reject with `error`.
   * Has no effect if the queue has already been closed or failed.
   */
  public fail(error: unknown): void {
    if (this.state !== 'open') return;
    this.state = 'failed';
    this.error = error;
    this.queue.length = 0;
    for (const waiter of this.waiters.splice(0)) {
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
      return: async () => ({done: true, value: undefined}),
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
      return Promise.resolve({done: false, value: this.queue.shift() as T});
    }
    if (this.state === 'failed') {
      return Promise.reject(this.error);
    }
    if (this.state === 'closed') {
      return Promise.resolve({done: true, value: undefined});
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
        const index = this.waiters.indexOf(waiter);
        if (index !== -1) {
          this.waiters.splice(index, 1);
        }
        reject(signal?.reason);
      };
      signal?.addEventListener('abort', onAbort, {once: true});
      this.waiters.push(waiter);
    });
  }
}
