package com.pcsim;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Layer 1 demo: exactly ONE producer and ONE consumer sharing a
 * {@link SyncBoundedBuffer}. The producer emits {@code items} integers; the
 * consumer takes exactly that many and stops. Counters let us assert that
 * produced == consumed, which is the honesty check for the whole exercise.
 *
 * Run:  java com.pcsim.Layer1Demo [capacity] [items]
 */
public final class Layer1Demo {

    public static void main(String[] args) throws InterruptedException {
        int capacity = args.length > 0 ? Integer.parseInt(args[0]) : 4;
        int items    = args.length > 1 ? Integer.parseInt(args[1]) : 20;

        BoundedBuffer<Integer> buffer = new SyncBoundedBuffer<>(capacity);
        AtomicLong produced = new AtomicLong();
        AtomicLong consumed = new AtomicLong();

        long start = System.nanoTime();

        Thread producer = new Thread(() -> {
            try {
                for (int i = 0; i < items; i++) {
                    buffer.put(i);
                    produced.incrementAndGet();
                    System.out.printf("  produced %-4d  (buffer size ~%d)%n", i, buffer.size());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "producer");

        Thread consumer = new Thread(() -> {
            try {
                for (int i = 0; i < items; i++) {
                    int v = buffer.take();
                    consumed.incrementAndGet();
                    System.out.printf("consumed %-4d    (buffer size ~%d)%n", v, buffer.size());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "consumer");

        producer.start();
        consumer.start();
        producer.join();
        consumer.join();

        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        System.out.println("-----------------------------------------");
        System.out.printf("capacity=%d items=%d%n", capacity, items);
        System.out.printf("produced=%d consumed=%d  (match=%b)%n",
                produced.get(), consumed.get(), produced.get() == consumed.get());
        System.out.printf("elapsed=%dms  throughput=%.0f items/s%n",
                elapsedMs, consumed.get() / (Math.max(elapsedMs, 1) / 1000.0));
    }
}
