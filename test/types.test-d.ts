// Type tests: this file is checked by the TypeScript compiler (`tsc -p test`), it is not executed.
import {
  AsyncQueue,
  type AsyncQueueOptions,
  type NextOptions,
  type OverflowPolicy,
  type QueueClosedError,
  type QueueFullError
} from '@borewit/async-queue';
import { expectTypeOf } from 'vitest';

const queue = new AsyncQueue<string>();

expectTypeOf(queue.push).parameters.toEqualTypeOf<[item: string]>();
expectTypeOf(queue.push).returns.toBeVoid();

expectTypeOf(queue.next()).toEqualTypeOf<Promise<string>>();
expectTypeOf(queue.next).parameter(0).toEqualTypeOf<NextOptions | undefined>();
expectTypeOf<NextOptions>().toEqualTypeOf<{ signal?: AbortSignal }>();

expectTypeOf(queue.tryNext()).toEqualTypeOf<string | undefined>();
expectTypeOf(queue.size).toBeNumber();
expectTypeOf(queue.pending).toBeNumber();
expectTypeOf(queue.clear).returns.toBeVoid();
expectTypeOf(queue.close).returns.toBeVoid();
expectTypeOf(queue.fail).parameters.toEqualTypeOf<[error: unknown]>();

// The queue is async iterable, and yields the item type
expectTypeOf(queue).toExtend<AsyncIterable<string>>();
expectTypeOf(queue[Symbol.asyncIterator]()).toEqualTypeOf<AsyncIterableIterator<string>>();

expectTypeOf<QueueClosedError>().toExtend<Error>();
expectTypeOf<QueueFullError>().toExtend<Error>();

// Constructor options
expectTypeOf(AsyncQueue<string>).constructorParameters.toEqualTypeOf<[options?: AsyncQueueOptions]>();
expectTypeOf<AsyncQueueOptions>().toEqualTypeOf<{ maxSize?: number; overflow?: OverflowPolicy }>();
expectTypeOf<OverflowPolicy>().toEqualTypeOf<'throw' | 'drop-oldest' | 'drop-newest'>();
// @ts-expect-error not an overflow policy
new AsyncQueue<string>({ overflow: 'block' });

// The item type is enforced
// @ts-expect-error a number is not a string
queue.push(1);

// Internal state is not part of the public API
// @ts-expect-error private member
queue.queue;
