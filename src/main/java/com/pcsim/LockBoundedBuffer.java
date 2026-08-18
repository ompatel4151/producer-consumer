package com.pcsim;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Layer 3 buffer: an explicit {@link ReentrantLock} with TWO condition queues.
 *
 * This is the point of the exercise. The intrinsic-lock version has a single,
 * anonymous wait set, so a producer and a consumer that both call wait() sit in
 * the same queue — which is why it must use notifyAll() (wake everyone, let each
 * re-check) to avoid waking the wrong kind of waiter.
 *
 * Here the two waiting reasons get their own queues: producers park on
 * {@code notFull}, consumers on {@code notEmpty}. Because only producers are ever
 * on notFull and only consumers on notEmpty, we can use the targeted
 * {@code signal()} (wake exactly one of the right kind) instead of a broadcast.
 * No wrong-waiter wakeups, and no thundering herd.
 */
public final class LockBoundedBuffer<T> implements BoundedBuffer<T> {

    private final Deque<T> queue = new ArrayDeque<>();
    private final int capacity;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notFull = lock.newCondition();
    private final Condition notEmpty = lock.newCondition();

    public LockBoundedBuffer(int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be > 0");
        this.capacity = capacity;
    }

    @Override
    public void put(T item) throws InterruptedException {
        // lockInterruptibly (not lock()) so a thread blocked trying to ACQUIRE the
        // lock still responds to interruption — matters for a clean shutdown.
        lock.lockInterruptibly();
        try {
            while (queue.size() == capacity) {
                notFull.await(); // releases lock, parks on the not-full queue only
            }
            queue.addLast(item);
            notEmpty.signal(); // wake exactly one consumer; safe because only consumers wait here
        } finally {
            lock.unlock(); // finally is mandatory: an explicit lock is not auto-released
        }
    }

    @Override
    public T take() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (queue.isEmpty()) {
                notEmpty.await();
            }
            T item = queue.removeFirst();
            notFull.signal();
            return item;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public int size() {
        lock.lock();
        try {
            return queue.size();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public int capacity() {
        return capacity;
    }
}
