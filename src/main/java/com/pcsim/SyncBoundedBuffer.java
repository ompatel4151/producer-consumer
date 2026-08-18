package com.pcsim;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Bounded buffer implemented with an intrinsic lock (synchronized) and the
 * intrinsic condition queue (wait/notifyAll). This is the "Layer 1" version.
 *
 * The whole object is the monitor: put() and take() are both synchronized on
 * {@code this}, so a thread must hold the single lock to touch {@code queue}
 * or to wait/signal. That is what makes the size checks and the mutation
 * atomic with respect to each other.
 */
public final class SyncBoundedBuffer<T> implements BoundedBuffer<T> {

    private final Deque<T> queue = new ArrayDeque<>();
    private final int capacity;

    public SyncBoundedBuffer(int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be > 0");
        this.capacity = capacity;
    }

    @Override
    public synchronized void put(T item) throws InterruptedException {
        // MUST be `while`, not `if`. wait() releases the lock and re-acquires it
        // on wake-up; between the notify and the re-acquire another thread can
        // change the state (fill the slot we were promised). Re-checking the
        // predicate in a loop is the only way to be correct against both that
        // race and spurious wakeups.
        while (queue.size() == capacity) {
            wait();
        }
        queue.addLast(item);
        // notifyAll (not notify) so we never wake the "wrong kind" of waiter and
        // leave a usable slot/item stranded. Reasoning is spelled out in put/take
        // symmetry and the README; it becomes load-bearing once there are many
        // producers and consumers on this same lock.
        notifyAll();
    }

    @Override
    public synchronized T take() throws InterruptedException {
        while (queue.isEmpty()) {
            wait();
        }
        T item = queue.removeFirst();
        notifyAll();
        return item;
    }

    @Override
    public synchronized int size() {
        return queue.size();
    }

    @Override
    public int capacity() {
        return capacity;
    }
}
