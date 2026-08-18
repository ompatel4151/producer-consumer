package com.pcsim;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * DELIBERATELY BROKEN. Identical to {@link SyncBoundedBuffer} except it calls
 * {@code notify()} instead of {@code notifyAll()}. It keeps the correct
 * {@code while} guard, so this is NOT the "if instead of while" bug — it is the
 * subtler wrong-waiter bug.
 *
 * With one producer and one consumer this is actually correct. With multiple
 * producers and consumers sharing this single wait set, a signal meant for a
 * consumer can wake another producer (or vice versa), which re-checks its
 * predicate, cannot proceed, and goes back to waiting. That signal is lost, and
 * once the last useful signal is lost every thread is parked forever: deadlock.
 *
 * Layer2Demo runs this under load to make the deadlock observable. Do not use it
 * for anything real.
 */
public final class BrokenNotifyBuffer<T> implements BoundedBuffer<T> {

    private final Deque<T> queue = new ArrayDeque<>();
    private final int capacity;

    public BrokenNotifyBuffer(int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be > 0");
        this.capacity = capacity;
    }

    @Override
    public synchronized void put(T item) throws InterruptedException {
        while (queue.size() == capacity) {
            wait();
        }
        queue.addLast(item);
        notify(); // BUG: single-condition monitor needs notifyAll()
    }

    @Override
    public synchronized T take() throws InterruptedException {
        while (queue.isEmpty()) {
            wait();
        }
        T item = queue.removeFirst();
        notify(); // BUG: single-condition monitor needs notifyAll()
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
