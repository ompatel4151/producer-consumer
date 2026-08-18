package com.pcsim;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runs a fixed workload of {@code items} elements through a {@link BoundedBuffer}
 * with N producers and M consumers, and reports whether it completed, how many
 * items moved, and whether it stalled (deadlocked).
 *
 * Termination without a poison pill (that comes in Layer 4) works here because
 * the total item count is known up front:
 *
 *  - Producers share an id counter and stop once every id in [0, items) has been
 *    claimed, so collectively they call put() exactly {@code items} times.
 *  - Consumers share a claim counter and stop once {@code items} takes have been
 *    claimed, so collectively they call take() exactly {@code items} times.
 *
 * Equal put and take counts guarantee no consumer can block forever. A watchdog
 * join timeout catches the case where a *broken* buffer loses a wakeup and stalls
 * anyway; on timeout we interrupt the parked threads so the JVM can exit.
 */
public final class Workload {

    public static final class Result {
        public final long produced;
        public final long consumed;
        public final boolean deadlocked;
        public final long elapsedMs;

        Result(long produced, long consumed, boolean deadlocked, long elapsedMs) {
            this.produced = produced;
            this.consumed = consumed;
            this.deadlocked = deadlocked;
            this.elapsedMs = elapsedMs;
        }

        public boolean ok(int expectedItems) {
            return !deadlocked && produced == expectedItems && consumed == expectedItems;
        }
    }

    public static Result run(BoundedBuffer<Integer> buffer,
                             int producers, int consumers, int items,
                             long timeoutMs) throws InterruptedException {

        AtomicInteger nextId = new AtomicInteger(0);   // producer id + claim
        AtomicInteger takeClaim = new AtomicInteger(0); // consumer claim
        AtomicLong producedCount = new AtomicLong();
        AtomicLong consumedCount = new AtomicLong();

        List<Thread> threads = new ArrayList<>();

        for (int p = 0; p < producers; p++) {
            threads.add(new Thread(() -> {
                try {
                    int id;
                    while ((id = nextId.getAndIncrement()) < items) {
                        buffer.put(id);
                        producedCount.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "producer-" + p));
        }

        for (int c = 0; c < consumers; c++) {
            threads.add(new Thread(() -> {
                try {
                    while (takeClaim.getAndIncrement() < items) {
                        buffer.take();
                        consumedCount.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "consumer-" + c));
        }

        long start = System.nanoTime();
        threads.forEach(Thread::start);

        long deadline = System.currentTimeMillis() + timeoutMs;
        boolean deadlocked = false;
        for (Thread t : threads) {
            long remaining = deadline - System.currentTimeMillis();
            if (remaining > 0) t.join(remaining);
            if (t.isAlive()) deadlocked = true;
        }

        if (deadlocked) {
            // Unstick parked threads so this process can terminate cleanly.
            threads.forEach(Thread::interrupt);
            for (Thread t : threads) t.join(500);
        }

        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        return new Result(producedCount.get(), consumedCount.get(), deadlocked, elapsedMs);
    }

    private Workload() {}
}
