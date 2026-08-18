package com.pcsim;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import com.pcsim.BufferFactory.Impl;

/**
 * Layer 4: clean, deadlock-free shutdown that lets every produced item finish.
 *
 * The hard part of shutdown is that consumers block in take() on an empty buffer.
 * After the last item is produced, nothing will ever wake them, so a plain
 * "join the producers and hope the consumers stop" hangs forever. Two standard
 * fixes:
 *
 *   1. POISON PILL (used here): after all producers finish, push one sentinel per
 *      consumer through the SAME buffer. A consumer that takes the sentinel stops.
 *      Because the sentinels travel the normal FIFO path, every real item queued
 *      ahead of them is guaranteed to be taken first — nothing is lost. Exactly
 *      one pill per consumer means every consumer exits and no pill is stranded.
 *
 *   2. INTERRUPT: interrupt the consumer threads. Simpler, but interrupting a
 *      consumer parked in take() aborts it immediately, so any items still sitting
 *      in the buffer are dropped. That is the right tool for an *abortive* shutdown
 *      ("stop now, discard remaining work"), the wrong tool when the requirement is
 *      "let all items finish". This demo needs the latter, so it uses poison pills.
 *      (The Lock/Queue buffers use lockInterruptibly/interruptible waits, so an
 *      abortive interrupt shutdown is still possible when that is what you want.)
 *
 * Deadlock-freedom argument for the poison-pill path:
 *   - Pills are inserted only AFTER every producer has returned, so no real item is
 *     produced after a pill — no real item can end up behind a pill and be skipped.
 *   - Pills are inserted while consumers are still running and draining, so put()
 *     of a pill cannot block permanently on a full buffer.
 *   - Each consumer consumes exactly one pill then exits; #pills == #consumers, so
 *     all consumers terminate and none blocks waiting for a pill that never comes.
 */
public final class ShutdownDemo {

    /** Sentinel that means "no more work". Reference identity, so it can never collide with a real item. */
    private static final Object POISON = new Object();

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
        public boolean ok(long expected) { return !deadlocked && produced == expected && consumed == expected; }
    }

    public static Result run(Impl impl, int capacity, int producers, int consumers,
                             int itemsPerProducer, long timeoutMs) throws InterruptedException {

        BoundedBuffer<Object> buffer = BufferFactory.create(impl, capacity);
        AtomicLong produced = new AtomicLong();
        AtomicLong consumed = new AtomicLong();

        List<Thread> producerThreads = new ArrayList<>();
        for (int p = 0; p < producers; p++) {
            final int base = p * itemsPerProducer;
            producerThreads.add(new Thread(() -> {
                try {
                    for (int i = 0; i < itemsPerProducer; i++) {
                        buffer.put(base + i);
                        produced.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "producer-" + p));
        }

        List<Thread> consumerThreads = new ArrayList<>();
        for (int c = 0; c < consumers; c++) {
            consumerThreads.add(new Thread(() -> {
                try {
                    while (true) {
                        Object o = buffer.take();
                        if (o == POISON) break; // shutdown signal: stop after draining ahead of it
                        consumed.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "consumer-" + c));
        }

        long start = System.nanoTime();
        producerThreads.forEach(Thread::start);
        consumerThreads.forEach(Thread::start);

        long deadline = System.currentTimeMillis() + timeoutMs;
        boolean deadlocked = joinAll(producerThreads, deadline);

        // Producers are done: inject exactly one pill per consumer.
        if (!deadlocked) {
            try {
                for (int c = 0; c < consumers; c++) buffer.put(POISON);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            deadlocked = joinAll(consumerThreads, deadline);
        }

        if (deadlocked) {
            producerThreads.forEach(Thread::interrupt);
            consumerThreads.forEach(Thread::interrupt);
        }

        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        return new Result(produced.get(), consumed.get(), deadlocked, elapsedMs);
    }

    /** Join every thread before {@code deadline}; returns true if any is still alive (stalled). */
    private static boolean joinAll(List<Thread> threads, long deadline) throws InterruptedException {
        boolean stalled = false;
        for (Thread t : threads) {
            long remaining = deadline - System.currentTimeMillis();
            if (remaining > 0) t.join(remaining);
            if (t.isAlive()) stalled = true;
        }
        return stalled;
    }

    public static void main(String[] args) throws InterruptedException {
        Impl impl = args.length > 0 ? BufferFactory.parse(args[0]) : Impl.LOCK;
        int capacity  = args.length > 1 ? Integer.parseInt(args[1]) : 8;
        int producers = args.length > 2 ? Integer.parseInt(args[2]) : 4;
        int consumers = args.length > 3 ? Integer.parseInt(args[3]) : 4;
        int perProd   = args.length > 4 ? Integer.parseInt(args[4]) : 25_000;

        long expected = (long) producers * perProd;
        System.out.printf("impl=%s capacity=%d producers=%d consumers=%d itemsPerProducer=%d (expected=%d)%n",
                impl, capacity, producers, consumers, perProd, expected);

        Result r = run(impl, capacity, producers, consumers, perProd, 5_000);

        System.out.println("-----------------------------------------");
        if (r.deadlocked) {
            System.out.printf("DEADLOCK during shutdown: produced=%d consumed=%d (of %d)%n",
                    r.produced, r.consumed, expected);
            System.exit(1);
        }
        System.out.printf("produced=%d consumed=%d expected=%d  (all delivered=%b)%n",
                r.produced, r.consumed, expected, r.ok(expected));
        System.out.printf("elapsed=%dms  throughput=%.0f items/s  clean shutdown, no items lost%n",
                r.elapsedMs, r.consumed / (Math.max(r.elapsedMs, 1) / 1000.0));
    }

    private ShutdownDemo() {}
}
