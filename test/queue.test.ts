import {describe, expect, it} from 'vitest';
import {AsyncQueue, QueueClosedError, QueueFullError} from '@borewit/async-queue';

describe('AsyncQueue', () => {

    it('add item to queue, read item from', async () => {
        const queue = new AsyncQueue<string>();
        queue.push('1');

        const message = await queue.next();
        expect(message).toBe('1');
    });

    it('should return an item that was pushed before calling next()', async () => {
        const queue = new AsyncQueue<number>();
        queue.push(1);
        const result = await queue.next();
        expect(result).toBe(1);
    });

    it('should resolve a waiting next() promise when an item is pushed', async () => {
        const queue = new AsyncQueue<number>();
        const promise = queue.next();
        queue.push(2);
        const result = await promise;
        expect(result).toBe(2);
    });

    it('should process multiple queued items in FIFO order', async () => {
        const queue = new AsyncQueue<number>();
        queue.push(10);
        queue.push(20);
        queue.push(30);
        const result1 = await queue.next();
        const result2 = await queue.next();
        const result3 = await queue.next();

        expect(result1).toBe(10);
        expect(result2).toBe(20);
        expect(result3).toBe(30);
    });

    it('should resolve multiple waiting next() promises in FIFO order', async () => {
        const queue = new AsyncQueue<string>();
        const promise1 = queue.next();
        const promise2 = queue.next();
        const promise3 = queue.next();

        // Push items after promises have been requested.
        queue.push('first');
        queue.push('second');
        queue.push('third');

        const result1 = await promise1;
        const result2 = await promise2;
        const result3 = await promise3;

        expect(result1).toBe('first');
        expect(result2).toBe('second');
        expect(result3).toBe('third');
    });

    it('should mix queued items and waiting promises correctly', async () => {
        const queue = new AsyncQueue<number>();

        // Push one item so that next() resolves immediately.
        queue.push(100);
        const result1 = await queue.next();

        // Request a new item (will wait).
        const promise2 = queue.next();

        // Push another item.
        queue.push(200);
        const result2 = await promise2;

        expect(result1).toBe(100);
        expect(result2).toBe(200);
    });

    it('should not resolve next() promise until push() is called', async () => {
        const queue = new AsyncQueue<number>();
        let resolved = false;

        // Call next() without pushing anything. It should wait.
        const promise = queue.next().then(() => { resolved = true; });

        // A timer only fires after all pending promise reactions have run.
        await new Promise(resolve => setTimeout(resolve));
        expect(resolved).toBe(false);

        // Now push an item and the waiting promise should resolve.
        queue.push(500);
        await promise;
        expect(resolved).toBe(true);
    });

    async function rejection(promise: Promise<unknown>): Promise<unknown> {
        try {
            await promise;
        } catch (error) {
            return error;
        }
        throw new Error('Expected promise to reject');
    }

    describe('abort', () => {

        it('should reject next() with the abort reason', async () => {
            const queue = new AsyncQueue<number>();
            const controller = new AbortController();
            const promise = queue.next({signal: controller.signal});
            const reason = new Error('gave up');
            controller.abort(reason);
            expect(await rejection(promise)).toBe(reason);
        });

        it('should not lose an item to an aborted next()', async () => {
            const queue = new AsyncQueue<number>();
            const controller = new AbortController();
            const abandoned = queue.next({signal: controller.signal});
            controller.abort();
            await rejection(abandoned);

            queue.push(1);
            expect(await queue.next()).toBe(1);
        });

        it('should keep the order of the remaining consumers', async () => {
            const queue = new AsyncQueue<string>();
            const controller = new AbortController();
            const first = queue.next();
            const abandoned = queue.next({signal: controller.signal});
            const third = queue.next();
            controller.abort();
            await rejection(abandoned);

            queue.push('a');
            queue.push('b');
            expect(await first).toBe('a');
            expect(await third).toBe('b');
        });

        it('should reject without consuming when the signal is already aborted', async () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            const reason = new Error('already aborted');
            expect(await rejection(queue.next({signal: AbortSignal.abort(reason)}))).toBe(reason);
            expect(await queue.next()).toBe(1);
        });

        it('should ignore an abort after the item was delivered', async () => {
            const queue = new AsyncQueue<number>();
            const controller = new AbortController();
            const promise = queue.next({signal: controller.signal});
            queue.push(1);
            controller.abort();
            expect(await promise).toBe(1);

            queue.push(2);
            expect(await queue.next()).toBe(2);
        });
    });

    describe('close()', () => {

        it('should reject pending next() with QueueClosedError', async () => {
            const queue = new AsyncQueue<number>();
            const promise = queue.next();
            queue.close();
            expect(await rejection(promise)).toBeInstanceOf(QueueClosedError);
        });

        it('should deliver buffered items before reporting closed', async () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            queue.push(2);
            queue.close();
            expect(await queue.next()).toBe(1);
            expect(await queue.next()).toBe(2);
            expect(await rejection(queue.next())).toBeInstanceOf(QueueClosedError);
        });

        it('should throw on push() after close()', () => {
            const queue = new AsyncQueue<number>();
            queue.close();
            expect(() => queue.push(1)).toThrow(QueueClosedError);
        });

        it('should be idempotent', async () => {
            const queue = new AsyncQueue<number>();
            queue.close();
            queue.close();
            queue.fail(new Error('too late'));
            expect(await rejection(queue.next())).toBeInstanceOf(QueueClosedError);
        });
    });

    describe('fail()', () => {

        it('should reject pending and future next() with the error', async () => {
            const queue = new AsyncQueue<number>();
            const pending = queue.next();
            const error = new Error('source broke');
            queue.fail(error);
            expect(await rejection(pending)).toBe(error);
            expect(await rejection(queue.next())).toBe(error);
        });

        it('should discard buffered items', async () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            const error = new Error('source broke');
            queue.fail(error);
            expect(await rejection(queue.next())).toBe(error);
        });

        it('should throw on push() after fail()', () => {
            const queue = new AsyncQueue<number>();
            queue.fail(new Error('source broke'));
            expect(() => queue.push(1)).toThrow(QueueClosedError);
        });
    });

    describe('async iteration', () => {

        it('should iterate items until the queue is closed', async () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            setTimeout(() => {
                queue.push(2);
                queue.close();
            }, 5);

            const items: number[] = [];
            for await (const item of queue) {
                items.push(item);
            }
            expect(items).toEqual([1, 2]);
        });

        it('should throw from the loop when the queue fails', async () => {
            const queue = new AsyncQueue<number>();
            const error = new Error('source broke');
            setTimeout(() => queue.fail(error), 5);

            const loop = (async () => {
                for await (const _item of queue) {
                    // no items expected
                }
            })();
            expect(await rejection(loop)).toBe(error);
        });

        it('should not close the queue when leaving the loop early', async () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            queue.push(2);
            for await (const item of queue) {
                expect(item).toBe(1);
                break;
            }
            expect(await queue.next()).toBe(2);
        });

        it('should return an iterator which is iterable itself', async () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            queue.close();
            const iterator = queue[Symbol.asyncIterator]();
            expect(iterator[Symbol.asyncIterator]()).toBe(iterator);
            expect(await iterator.next()).toEqual({done: false, value: 1});
            expect(await iterator.next()).toEqual({done: true, value: undefined});
        });

        it('should yield undefined items without ending the iteration', async () => {
            const queue = new AsyncQueue<number | undefined>();
            queue.push(undefined);
            queue.push(1);
            queue.close();

            const items: Array<number | undefined> = [];
            for await (const item of queue) {
                items.push(item);
            }
            expect(items).toEqual([undefined, 1]);
        });
    });


    describe('large backlog', () => {

        it('should keep FIFO order while interleaving push() and next()', async () => {
            const queue = new AsyncQueue<number>();
            let pushed = 0;
            let expected = 0;
            for (let round = 0; round < 50; round++) {
                for (let i = 0; i < 1000; i++) {
                    queue.push(pushed++);
                }
                for (let i = 0; i < 700; i++) {
                    expect(await queue.next()).toBe(expected++);
                }
            }
            queue.close();
            for await (const item of queue) {
                expect(item).toBe(expected++);
            }
            expect(expected).toBe(pushed);
        });

        it('should serve many waiting consumers in order, with some of them aborted', async () => {
            const queue = new AsyncQueue<number>();
            const controller = new AbortController();
            const kept: Promise<number>[] = [];
            const abandoned: Promise<unknown>[] = [];
            for (let i = 0; i < 3000; i++) {
                if (i % 3 === 1) {
                    abandoned.push(rejection(queue.next({signal: controller.signal})));
                } else {
                    kept.push(queue.next());
                }
            }
            controller.abort();
            await Promise.all(abandoned);
            for (let i = 0; i < kept.length; i++) {
                queue.push(i);
            }
            expect(await Promise.all(kept)).toEqual(kept.map((_, index) => index));
        });
    });


    describe('size and pending', () => {

        it('should count buffered items', async () => {
            const queue = new AsyncQueue<number>();
            expect(queue.size).toBe(0);
            queue.push(1);
            queue.push(2);
            expect(queue.size).toBe(2);
            await queue.next();
            expect(queue.size).toBe(1);
            expect(queue.pending).toBe(0);
        });

        it('should count waiting consumers', async () => {
            const queue = new AsyncQueue<number>();
            const controller = new AbortController();
            const first = queue.next();
            const abandoned = queue.next({signal: controller.signal});
            expect(queue.pending).toBe(2);
            expect(queue.size).toBe(0);

            controller.abort();
            await rejection(abandoned);
            expect(queue.pending).toBe(1);

            queue.push(1);
            expect(queue.pending).toBe(0);
            expect(queue.size).toBe(0);
            expect(await first).toBe(1);
        });

        it('should keep counting buffered items after close()', () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            queue.close();
            expect(queue.size).toBe(1);
        });

        it('should report no items and no consumers after fail()', async () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            queue.fail(new Error('source broke'));
            expect(queue.size).toBe(0);

            const other = new AsyncQueue<number>();
            const pending = other.next();
            other.fail(new Error('source broke'));
            expect(other.pending).toBe(0);
            await rejection(pending);
        });
    });

    describe('tryNext()', () => {

        it('should return buffered items in FIFO order', () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            queue.push(2);
            expect(queue.tryNext()).toBe(1);
            expect(queue.tryNext()).toBe(2);
        });

        it('should return undefined when no item is buffered', () => {
            const queue = new AsyncQueue<number>();
            expect(queue.tryNext()).toBeUndefined();
            expect(queue.pending).toBe(0);
        });

        it('should drain a closed queue, and not throw once it is empty', () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            queue.close();
            expect(queue.tryNext()).toBe(1);
            expect(queue.tryNext()).toBeUndefined();
        });

        it('should return undefined on a failed queue', () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            queue.fail(new Error('source broke'));
            expect(queue.tryNext()).toBeUndefined();
        });
    });

    describe('clear()', () => {

        it('should discard buffered items and keep the queue usable', async () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            queue.push(2);
            queue.clear();
            expect(queue.size).toBe(0);

            queue.push(3);
            expect(await queue.next()).toBe(3);
        });

        it('should leave waiting consumers in place', async () => {
            const queue = new AsyncQueue<number>();
            const promise = queue.next();
            queue.clear();
            expect(queue.pending).toBe(1);
            queue.push(1);
            expect(await promise).toBe(1);
        });

        it('should end a closed queue without delivering the discarded items', async () => {
            const queue = new AsyncQueue<number>();
            queue.push(1);
            queue.close();
            queue.clear();
            expect(await rejection(queue.next())).toBeInstanceOf(QueueClosedError);
        });
    });


    describe('maxSize', () => {

        it('should be unlimited by default', () => {
            const queue = new AsyncQueue<number>();
            for (let i = 0; i < 10000; i++) {
                queue.push(i);
            }
            expect(queue.size).toBe(10000);
        });

        it('should throw QueueFullError by default when the buffer is full', async () => {
            const queue = new AsyncQueue<number>({maxSize: 2});
            queue.push(1);
            queue.push(2);
            expect(() => queue.push(3)).toThrow(QueueFullError);
            expect(queue.size).toBe(2);

            expect(await queue.next()).toBe(1);
            queue.push(4);
            expect(await queue.next()).toBe(2);
            expect(await queue.next()).toBe(4);
        });

        it('should discard the oldest item with overflow drop-oldest', async () => {
            const queue = new AsyncQueue<number>({maxSize: 2, overflow: 'drop-oldest'});
            queue.push(1);
            queue.push(2);
            queue.push(3);
            expect(queue.size).toBe(2);
            expect(await queue.next()).toBe(2);
            expect(await queue.next()).toBe(3);
        });

        it('should discard the pushed item with overflow drop-newest', async () => {
            const queue = new AsyncQueue<number>({maxSize: 2, overflow: 'drop-newest'});
            queue.push(1);
            queue.push(2);
            queue.push(3);
            expect(queue.size).toBe(2);
            expect(await queue.next()).toBe(1);
            expect(await queue.next()).toBe(2);
        });

        it('should not count items handed directly to waiting consumers', async () => {
            const queue = new AsyncQueue<number>({maxSize: 1});
            const first = queue.next();
            const second = queue.next();
            queue.push(1);
            queue.push(2);
            queue.push(3);
            expect(() => queue.push(4)).toThrow(QueueFullError);
            expect(await first).toBe(1);
            expect(await second).toBe(2);
            expect(await queue.next()).toBe(3);
        });

        it('should report a closed queue as closed, also when it is full', () => {
            const queue = new AsyncQueue<number>({maxSize: 1});
            queue.push(1);
            queue.close();
            expect(() => queue.push(2)).toThrow(QueueClosedError);
        });

        it('should reject an invalid maxSize', () => {
            for (const maxSize of [0, -1, 1.5, NaN]) {
                expect(() => new AsyncQueue<number>({maxSize}), `maxSize ${maxSize}`).toThrow(RangeError);
            }
            expect(() => new AsyncQueue<number>({maxSize: Infinity})).not.toThrow();
        });

        it('should reject an unknown overflow policy', () => {
            expect(() => new AsyncQueue<number>({overflow: 'block' as 'throw'})).toThrow(RangeError);
        });
    });

});