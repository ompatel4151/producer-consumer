package com.pcsim;

/**
 * A thread-safe bounded buffer shared by producer and consumer threads.
 *
 * Both operations are blocking: {@link #put} blocks while the buffer is full,
 * {@link #take} blocks while it is empty. Neither should busy-wait.
 *
 * We define this as an interface up front because later layers add a second
 * implementation (ReentrantLock + Condition). Having both implement the same
 * contract lets the demo/tests swap them with no other changes.
 */
public interface BoundedBuffer<T> {

    /** Insert an item, blocking until space is available. */
    void put(T item) throws InterruptedException;

    /** Remove and return an item, blocking until one is available. */
    T take() throws InterruptedException;

    /** Best-effort current size, for observability/logging only. */
    int size();

    /** Fixed maximum number of items the buffer can hold. */
    int capacity();
}
