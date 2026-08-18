package com.pcsim;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

/**
 * Layer 3, pragmatic variant: delegate the whole problem to the JDK.
 *
 * {@link ArrayBlockingQueue} is a production-grade bounded buffer — it already
 * implements exactly the ReentrantLock + two-Condition design in
 * {@link LockBoundedBuffer}, written and tested by the JDK authors. In real code
 * this is what you should reach for. It is included here to make that point: the
 * hand-rolled versions are for *understanding* the mechanism, not for reinventing
 * it in production.
 */
public final class BlockingQueueBuffer<T> implements BoundedBuffer<T> {

    private final BlockingQueue<T> queue;
    private final int capacity;

    public BlockingQueueBuffer(int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be > 0");
        this.capacity = capacity;
        this.queue = new ArrayBlockingQueue<>(capacity);
    }

    @Override
    public void put(T item) throws InterruptedException {
        queue.put(item); // blocks while full
    }

    @Override
    public T take() throws InterruptedException {
        return queue.take(); // blocks while empty
    }

    @Override
    public int size() {
        return queue.size();
    }

    @Override
    public int capacity() {
        return capacity;
    }
}
